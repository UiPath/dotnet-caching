using System.Collections.Concurrent;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The durable version set of each versioned cache. The leader records the versions the nodes advertise and prunes a version that aged out with no standard key left; every node reads the set.</summary>
internal sealed class VersionRegistry
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    private readonly KeyMoveCache[] _caches;
    private readonly TimeProvider _time;
    private readonly Action<KeyMoveAlert>? _alert;
    private readonly ConcurrentDictionary<string, string[]> _read = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<(string CacheId, string Version), long> _scanned = new();

    public VersionRegistry(IEnumerable<KeyMoveCache> caches, TimeProvider time, Action<KeyMoveAlert>? alert = null)
    {
        _alert = alert;
        _caches = [.. caches.Where(c => c.Version is not null)];
        _time = time;
        Own = [.. _caches.Select(c => (c.Name, c.Version!))];
    }

    /// <summary>True when any registered cache carries a version.</summary>
    public bool Any => _caches.Length > 0;

    /// <summary>The version this node advertises for each versioned cache.</summary>
    public IReadOnlyList<(string CacheId, string Version)> Own { get; }

    /// <summary>The members of the cache's set at the last read, sorted; null before the first read. The same array is returned while the members do not change.</summary>
    public IReadOnlyList<string>? Of(string cacheId) => _read.TryGetValue(cacheId, out var versions) ? versions : null;

    /// <summary>True when a cache of <paramref name="group"/> carries a version.</summary>
    public bool Covers(string group) => _caches.Any(c => c.Group == group);

    /// <summary>Reads the set of every versioned cache of <paramref name="group"/>.</summary>
    public async Task ReadAsync(IDatabase database, MoveKeyNames names, string group, CancellationToken cancellationToken = default)
    {
        // The poll loop's read, so LINQ is fine here.
        foreach (var name in CachesOf(group).Select(c => c.Name))
        {
            var members = await database.SortedSetRangeByRankAsync(names.Versions(group, name), flags: Master).WaitAsync(cancellationToken).ConfigureAwait(false);
            var versions = members.Select(m => m.ToString()).Where(v => Valid(group, name, v)).Order(StringComparer.Ordinal).ToArray();
            if (!_read.TryGetValue(name, out var held) || !held.AsSpan().SequenceEqual(versions))
            {
                _read[name] = versions;
            }
        }
    }

    /// <summary>A starting node's step, before it serves: stamps its own version of every versioned cache of <paramref name="group"/> with the time now and seeds the previous version once, so the other nodes learn its version on their next read and its own deletes reach the previous version until it is pruned, without waiting for a leader.</summary>
    /// <param name="cancellationToken">The start's token: a Redis call that does not answer does not hold the start past it.</param>
    public async Task StampAsync(IDatabase database, MoveKeyNames names, string group, CancellationToken cancellationToken = default)
    {
        var now = _time.GetUtcNow().ToUnixTimeMilliseconds();
        foreach (var cache in CachesOf(group))
        {
            var key = names.Versions(group, cache.Name);
            await database.SortedSetAddAsync(key, cache.Version!, now, flags: Master).WaitAsync(cancellationToken).ConfigureAwait(false);
            await SeedAsync(database, key, names.VersionSeed(group, cache.Name), cache.PreviousVersion, now).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>The leader's step: stamps the own and advertised versions with the time now, seeds the previous version once, and prunes the versions older than the cache's longest entry life that no standard key holds.</summary>
    /// <param name="ownScope">The scope token of this node's adverts: a node of another scope adds no version.</param>
    /// <param name="fresh">The adverts of the live nodes.</param>
    /// <param name="hasStandardKeys">Whether any key matches the glob.</param>
    public async Task RecordAsync(IDatabase database, MoveKeyNames names, string group, string? ownScope, IReadOnlyList<NodeAdvert> fresh, Func<string, CancellationToken, Task<bool>> hasStandardKeys, CancellationToken cancellationToken)
    {
        var now = _time.GetUtcNow().ToUnixTimeMilliseconds();
        foreach (var cache in CachesOf(group))
        {
            // One cache that fails is reported and the next one is still recorded.
            try
            {
                await RecordCacheAsync(database, names, cache, ownScope, fresh, hasStandardKeys, now, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
            {
                Failed(group, cache.Name, ex);
            }
        }
    }

    // The previous version enters the set once per value: a version pruned later is not brought back by the next step or a restart.
    private static async Task SeedAsync(IDatabase database, RedisKey key, RedisKey seed, string? previous, long now)
    {
        if (previous is null)
        {
            return;
        }

        if (await database.StringGetAsync(seed, Master).ConfigureAwait(false) == previous)
        {
            return;
        }

        await database.SortedSetAddAsync(key, previous, now, SortedSetWhen.NotExists, Master).ConfigureAwait(false);
        await database.StringSetAsync(seed, previous, flags: Master).ConfigureAwait(false);
    }

    private async Task RecordCacheAsync(IDatabase database, MoveKeyNames names, KeyMoveCache cache, string? ownScope, IReadOnlyList<NodeAdvert> fresh, Func<string, CancellationToken, Task<bool>> hasStandardKeys, long now, CancellationToken cancellationToken)
    {
        var group = cache.Group;
        var key = names.Versions(group, cache.Name);
        var live = fresh.Where(a => a.Scope == ownScope).Select(a => a.VersionOf(cache.Name)).OfType<string>().Where(v => Valid(group, cache.Name, v)).Append(cache.Version!).ToHashSet(StringComparer.Ordinal);
        await database.SortedSetAddAsync(key, [.. live.Select(v => new SortedSetEntry(v, now))], Master).ConfigureAwait(false);
        await SeedAsync(database, key, names.VersionSeed(group, cache.Name), cache.PreviousVersion, now).ConfigureAwait(false);
        // Without a version in the standard keys, nothing tells whether a version still holds keys, so none is pruned.
        if (cache.MaxSourceTtl is { } life && cache.StandardPatternOf is { } pattern)
        {
            var prune = new Prune(key, group, cache.Name, pattern, cache.InPlacePatternOf, live, now, (long)life.TotalMilliseconds);
            await PruneAsync(database, prune, hasStandardKeys, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task PruneAsync(IDatabase database, Prune prune, Func<string, CancellationToken, Task<bool>> hasStandardKeys, CancellationToken cancellationToken)
    {
        var aged = await database.SortedSetRangeByScoreWithScoresAsync(prune.Key, double.NegativeInfinity, prune.Now - prune.Life, Exclude.Stop, flags: Master).ConfigureAwait(false);
        foreach (var entry in aged)
        {
            var version = entry.Element.ToString();
            // A member that breaks the part rule has no key to scan for; the read already reports it.
            if (prune.Live.Contains(version) || !StandardKeyPartValue.IsValid(version) || !ScanDue(prune, version))
            {
                continue;
            }

            // One candidate that fails is reported and the next one is still checked; its scan is due again on the next step.
            try
            {
                await PruneVersionAsync(database, prune, entry, version, hasStandardKeys, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
            {
                Failed(prune.Group, prune.CacheId, ex);
            }
        }
    }

    private async Task PruneVersionAsync(IDatabase database, Prune prune, SortedSetEntry entry, string version, Func<string, CancellationToken, Task<bool>> hasStandardKeys, CancellationToken cancellationToken)
    {
        // A key with no expiry outlives every life: the version stays while any standard key of it, or any key the router wrote for it in place, remains.
        var held = await hasStandardKeys(prune.Pattern(version), cancellationToken).ConfigureAwait(false)
            || (prune.InPlacePattern is { } inPlace && await hasStandardKeys(inPlace(version), cancellationToken).ConfigureAwait(false));
        _scanned[(prune.CacheId, version)] = prune.Now;
        if (held)
        {
            return;
        }

        // Removed only while it holds the score read above: a node that stamped it meanwhile keeps it.
        var remove = database.CreateTransaction();
        remove.AddCondition(Condition.SortedSetEqual(prune.Key, entry.Element, entry.Score));
        _ = remove.SortedSetRemoveAsync(prune.Key, entry.Element, Master);
        if (await remove.ExecuteAsync(Master).ConfigureAwait(false))
        {
            _scanned.TryRemove((prune.CacheId, version), out _);
        }
    }

    // A version whose standard keys remain is scanned again at most once per quarter of the cache's life, so a key that never expires costs one scan per period.
    private bool ScanDue(Prune prune, string version) =>
        !_scanned.TryGetValue((prune.CacheId, version), out var last) || prune.Now - last >= prune.Life / 4;

    // A member or an advert that breaks the part rule cannot stand in a key: it is skipped and reported, throttled per cache.
    private bool Valid(string group, string cacheId, string version)
    {
        if (StandardKeyPartValue.IsValid(version))
        {
            return true;
        }

        _alert?.Invoke(new KeyMoveAlert(group, "invalid_version", cacheId, () => $"{cacheId}={version}"));
        return false;
    }

    private void Failed(string group, string cacheId, Exception ex) =>
        _alert?.Invoke(new KeyMoveAlert(group, "versions_failed", cacheId, () => $"{cacheId}: {ex.Message}"));

    private IEnumerable<KeyMoveCache> CachesOf(string group) => _caches.Where(c => c.Group == group);

    private sealed record Prune(RedisKey Key, string Group, string CacheId, Func<string, string> Pattern, Func<string, string>? InPlacePattern, HashSet<string> Live, long Now, long Life);
}
