using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The durable version set and standard-key anchors of each versioned cache. The leader records and prunes versions, and every node stamps its own anchor and reads the sets and maps.</summary>
internal sealed class VersionRegistry
{
    private const CommandFlags Master = CommandFlags.DemandMaster;

    private readonly KeyMoveCache[] _caches;
    private readonly TimeProvider _time;
    private readonly Action<KeyMoveAlert>? _alert;
    private readonly Dictionary<string, ServingStamp> _stamps;
    private readonly SemaphoreSlim _readGate = new(1, 1);
    private readonly ConcurrentDictionary<string, Snapshot> _read = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<(string CacheId, string Version), long> _scanned = new();

    public VersionRegistry(IEnumerable<KeyMoveCache> caches, TimeProvider time, Action<KeyMoveAlert>? alert = null)
    {
        _alert = alert;
        _caches = [.. caches.Where(c => c.Version is not null)];
        _stamps = _caches.ToDictionary(c => c.Name, _ => new ServingStamp(), StringComparer.Ordinal);
        _time = time;
        Own = [.. _caches.Select(c => (c.Name, c.Version!))];
    }

    /// <summary>True when any registered cache carries a version.</summary>
    public bool Any => _caches.Length > 0;

    /// <summary>The version this node advertises for each versioned cache.</summary>
    public IReadOnlyList<(string CacheId, string Version)> Own { get; }

    /// <summary>The members of the cache's set at the last read, sorted; null before the first read. The same array is returned while the members do not change.</summary>
    public IReadOnlyList<string>? Of(string cacheId) => _read.TryGetValue(cacheId, out var snapshot) ? snapshot.Versions : null;

    public ServingStamp? StampOf(string cacheId) => _stamps.GetValueOrDefault(cacheId);

    public bool SharesStandardKeys(string cacheId) =>
        _read.TryGetValue(cacheId, out var snapshot) && snapshot.HasSharedStandardKeys;

    /// <summary>True for a versioned cache that is registered with compatible versions, whose live versions share a standard key, or whose version set has not been read yet.</summary>
    public bool CanShareStandardKeys(string cacheId) =>
        Array.Find(_caches, c => c.Name == cacheId) is { } cache
        && (cache.CompatibleWith is { Count: > 0 } || !_read.TryGetValue(cacheId, out var snapshot) || snapshot.HasSharedStandardKeys);

    /// <summary>A live member using the given standard-key anchor, for a reverse move when the anchor version itself is gone.</summary>
    public string? LiveMemberOf(string cacheId, string anchor) =>
        _read.TryGetValue(cacheId, out var snapshot) && snapshot.LiveByAnchor.TryGetValue(anchor, out var version) ? version : null;

    public bool HasAnchor(string cacheId, string version) =>
        _read.TryGetValue(cacheId, out var snapshot) && snapshot.Anchors.ContainsKey(version);

    /// <summary>True when a cache of <paramref name="group"/> carries a version.</summary>
    public bool Covers(string group) => _caches.Any(c => c.Group == group);

    /// <summary>Reads the version set and then the anchors of each versioned cache of <paramref name="group"/>.</summary>
    public async Task ReadAsync(IDatabase database, MoveKeyNames names, string group, CancellationToken cancellationToken = default) =>
        await ReadGroupAsync(database, names, group, cancellationToken).ConfigureAwait(false);

    /// <summary>Reads the primary version sets and anchors, then the live adverts used to confirm a scan.</summary>
    public async Task<VersionEvidence> ReadEvidenceAsync(IDatabase database, MoveKeyNames names, string group, Func<CancellationToken, Task<IReadOnlyList<NodeAdvert>>>? readAdverts, string? scope, TimeSpan advertFresh, CancellationToken cancellationToken)
    {
        var snapshots = await ReadGroupAsync(database, names, group, cancellationToken).ConfigureAwait(false);
        var fresh = readAdverts is null ? [] : (await readAdverts(cancellationToken).ConfigureAwait(false)).Where(a => a.Age <= advertFresh).ToArray();
        var caches = new Dictionary<string, VersionEvidence.Cache>(snapshots.Count, StringComparer.Ordinal);
        foreach (var cache in CachesOf(group))
        {
            var snapshot = snapshots[cache.Name];
            var advertised = Advertised(group, cache.Name, scope, fresh).Append(cache.Version!).ToHashSet(StringComparer.Ordinal);
            caches.Add(cache.Name, new VersionEvidence.Cache(snapshot.Versions, snapshot.Anchors, advertised));
        }

        return new VersionEvidence(caches);
    }

    /// <summary>Before serving through the library, a node stamps its own version and anchor together for every versioned cache of <paramref name="group"/>, then seeds the previous version once.</summary>
    public async Task StampAsync(IDatabase database, MoveKeyNames names, string group, CancellationToken cancellationToken = default)
    {
        var now = _time.GetUtcNow().ToUnixTimeMilliseconds();
        foreach (var cache in CachesOf(group))
        {
            try
            {
                await StampCacheAsync(database, names, cache, now, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
            {
                Failed(group, cache.Name, ex);
            }
        }
    }

    /// <summary>A follower retries its own stamp if it has yet to read it back.</summary>
    public async Task RetryStampAsync(IDatabase database, MoveKeyNames names, string group, CancellationToken cancellationToken)
    {
        var now = _time.GetUtcNow().ToUnixTimeMilliseconds();
        foreach (var cache in CachesOf(group))
        {
            if (_stamps[cache.Name].Ready && _read.TryGetValue(cache.Name, out var snapshot) && HasOwnStamp(cache, snapshot))
            {
                continue;
            }

            try
            {
                await StampCacheAsync(database, names, cache, now, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
            {
                Failed(group, cache.Name, ex);
            }
        }
    }

    /// <summary>The leader's step: stamps the own and advertised versions with the time now, seeds the previous version once, and prunes the versions older than the cache's longest entry life that no standard key holds.</summary>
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

    private static string CompatibleAnchor(IReadOnlyList<string> members, Dictionary<string, string> anchors, string own, HashSet<string> observed)
    {
        var first = members[0];
        // Once stamped, the own root is still authoritative if the first member has since been pruned.
        var candidate = !anchors.ContainsKey(first) && anchors.TryGetValue(own, out var previousRoot) && previousRoot != own ? previousRoot : first;
        var root = RootOf(candidate, anchors, own, observed);
        var conflict = members.FirstOrDefault(member => anchors.ContainsKey(member) && RootOf(member, anchors, own, observed) != root);
        if (conflict is not null)
        {
            throw new InvalidOperationException($"Compatible version '{conflict}' uses a different standard-key anchor from '{first}'.");
        }

        return root;
    }

    private static string RootOf(string version, Dictionary<string, string> anchors, string own, HashSet<string> observed)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal) { own };
        while (seen.Add(version))
        {
            observed.Add(version);
            if (!anchors.TryGetValue(version, out var next) || next == version)
            {
                return version;
            }

            version = next;
        }

        throw new InvalidOperationException($"Version '{version}' forms a cycle in the standard-key anchors.");
    }

    private static string RegisteredAnchor(KeyMoveCache cache) => cache.StandardBinding?.Version ?? cache.Version!;

    // The previous version enters the set once per value: a version pruned later is not brought back by the next step or a restart.
    private static async Task SeedAsync(IDatabase database, MoveKeyNames names, KeyMoveCache cache, RedisKey key, long now, string ownAnchor)
    {
        if (cache.PreviousVersion is not { } previous)
        {
            return;
        }

        var seed = names.VersionSeed(cache.Group, cache.Name);
        if (await database.StringGetAsync(seed, Master).ConfigureAwait(false) == previous)
        {
            return;
        }

        // The configured predecessor seeds a legacy namespace. An already recorded version must supply its own anchor.
        if (await database.SortedSetScoreAsync(key, previous, Master).ConfigureAwait(false) is null)
        {
            var anchor = cache.CompatibleWith?.Contains(previous, StringComparer.Ordinal) == true
                ? ownAnchor
                : cache.RegisteredStandardAnchorOf?.Invoke(previous) ?? previous;
            await database.HashSetAsync(names.VersionAnchors(cache.Group, cache.Name), previous, anchor, When.NotExists, Master).ConfigureAwait(false);
            await database.SortedSetAddAsync(key, previous, now, SortedSetWhen.NotExists, Master).ConfigureAwait(false);
        }

        await database.StringSetAsync(seed, previous, flags: Master).ConfigureAwait(false);
    }

    private static async Task<string> PrepareOwnStampAsync(IDatabase database, ITransaction stamp, RedisKey key, KeyMoveCache cache, CancellationToken cancellationToken)
    {
        var version = cache.Version!;
        var anchor = RegisteredAnchor(cache);
        var existing = await database.HashGetAsync(key, version, Master).WaitAsync(cancellationToken).ConfigureAwait(false);
        if (!existing.IsNull && existing != anchor)
        {
            throw new InvalidOperationException($"Version '{version}' already has a durable standard-key anchor different from '{anchor}'.");
        }

        stamp.AddCondition(existing.IsNull ? Condition.HashNotExists(key, version) : Condition.HashEqual(key, version, existing));
        return anchor;
    }

    private string OwnAnchor(KeyMoveCache cache) => _stamps[cache.Name].Anchor ?? RegisteredAnchor(cache);

    private bool HasOwnAnchor(KeyMoveCache cache, Snapshot snapshot) =>
        snapshot.Anchors.TryGetValue(cache.Version!, out var anchor) && anchor == OwnAnchor(cache);

    private bool HasOwnStamp(KeyMoveCache cache, Snapshot snapshot) =>
        HasOwnAnchor(cache, snapshot) && Array.BinarySearch(snapshot.Versions, cache.Version!, StringComparer.Ordinal) >= 0;

    private bool SharesStandardKeys(KeyMoveCache cache, string[] versions, Dictionary<string, string> anchors)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal) { anchors.GetValueOrDefault(cache.Version!) ?? OwnAnchor(cache) };
        foreach (var version in versions)
        {
            if (version == cache.Version)
            {
                continue;
            }

            var anchor = anchors.GetValueOrDefault(version) ?? cache.RegisteredStandardAnchorOf?.Invoke(version) ?? version;
            if (cache.StandardPatternOf is null || !seen.Add(anchor))
            {
                return true;
            }
        }

        return false;
    }

    private async Task<string> StampVersionAsync(IDatabase database, RedisKey versions, RedisKey anchors, KeyMoveCache cache, long now, CancellationToken cancellationToken)
    {
        var stamp = database.CreateTransaction();
        var anchor = cache.CompatibleWith is { } members
            ? await PrepareCompatibleStampAsync(database, stamp, anchors, cache, members, cancellationToken).ConfigureAwait(false)
            : await PrepareOwnStampAsync(database, stamp, anchors, cache, cancellationToken).ConfigureAwait(false);

        // Redis cannot roll back a command that fails in EXEC. Check the set's type before either write.
        stamp.AddCondition(Condition.SortedSetLengthGreaterThan(versions, -1));
        var version = cache.Version!;
        var wroteAnchor = stamp.HashSetAsync(anchors, version, anchor, flags: Master);
        var wroteVersion = stamp.SortedSetAddAsync(versions, version, now, flags: Master);
        if (!await stamp.ExecuteAsync(Master).WaitAsync(cancellationToken).ConfigureAwait(false))
        {
            throw new InvalidOperationException($"The durable version stamp for '{version}' could not be committed.");
        }

        await Task.WhenAll(wroteAnchor, wroteVersion).WaitAsync(cancellationToken).ConfigureAwait(false);
        cache.SetOwnStandardAnchor?.Invoke(anchor);
        _stamps[cache.Name].MarkWritten(anchor);
        return anchor;
    }

    private async Task<string> PrepareCompatibleStampAsync(IDatabase database, ITransaction stamp, RedisKey key, KeyMoveCache cache, IReadOnlyList<string> members, CancellationToken cancellationToken)
    {
        var version = cache.Version!;
        var entries = await database.HashGetAllAsync(key, Master).WaitAsync(cancellationToken).ConfigureAwait(false);
        var anchors = ReadAnchors(cache, entries);
        var observed = new HashSet<string>(members, StringComparer.Ordinal) { version };
        var root = CompatibleAnchor(members, anchors, version, observed);
        var existing = anchors.GetValueOrDefault(version) ?? _stamps[cache.Name].Anchor;
        if (existing is not null && existing != root)
        {
            throw new InvalidOperationException($"Version '{version}' already uses standard-key anchor '{existing}', but the compatible set resolves to '{root}'.");
        }

        foreach (var member in observed)
        {
            stamp.AddCondition(anchors.TryGetValue(member, out var anchor) ? Condition.HashEqual(key, member, anchor) : Condition.HashNotExists(key, member));
        }

        // Reserve a missing root so a later startup cannot assign it a different namespace after this member begins serving.
        if (!anchors.ContainsKey(root))
        {
            _ = stamp.HashSetAsync(key, root, root, flags: Master);
        }

        return root;
    }

    private async Task<Dictionary<string, Snapshot>> ReadGroupAsync(IDatabase database, MoveKeyNames names, string group, CancellationToken cancellationToken)
    {
        // A poll that started before a confirming scan cannot publish older mappings over the scan's read.
        await _readGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var snapshots = new Dictionary<string, Snapshot>(StringComparer.Ordinal);
            foreach (var cache in CachesOf(group))
            {
                snapshots.Add(cache.Name, await ReadCacheAsync(database, names, cache, cancellationToken).ConfigureAwait(false));
            }

            return snapshots;
        }
        finally
        {
            _readGate.Release();
        }
    }

    private async Task StampCacheAsync(IDatabase database, MoveKeyNames names, KeyMoveCache cache, long now, CancellationToken cancellationToken)
    {
        var key = names.Versions(cache.Group, cache.Name);
        var anchors = names.VersionAnchors(cache.Group, cache.Name);
        var anchor = await StampVersionAsync(database, key, anchors, cache, now, cancellationToken).ConfigureAwait(false);
        await SeedAsync(database, names, cache, key, now, anchor).WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task<Snapshot> ReadCacheAsync(IDatabase database, MoveKeyNames names, KeyMoveCache cache, CancellationToken cancellationToken)
    {
        var members = await database.SortedSetRangeByRankAsync(names.Versions(cache.Group, cache.Name), flags: Master).WaitAsync(cancellationToken).ConfigureAwait(false);
        var entries = await database.HashGetAllAsync(names.VersionAnchors(cache.Group, cache.Name), Master).WaitAsync(cancellationToken).ConfigureAwait(false);
        var versions = members.Select(m => m.ToString()).Where(v => Valid(cache.Group, cache.Name, v)).Order(StringComparer.Ordinal).ToArray();
        var anchors = ReadAnchors(cache, entries);
        var snapshot = Publish(cache, versions, anchors);
        var stamp = _stamps[cache.Name];
        // An older stamp of this same version can age out before this node advertises.
        if (stamp.Written && HasOwnStamp(cache, snapshot))
        {
            stamp.Confirm();
        }

        return snapshot;
    }

    private Dictionary<string, string> ReadAnchors(KeyMoveCache cache, HashEntry[] entries)
    {
        var anchors = new Dictionary<string, string>(entries.Length, StringComparer.Ordinal);
        foreach (var entry in entries)
        {
            var version = entry.Name.ToString();
            var anchor = entry.Value.ToString();
            if (Valid(cache.Group, cache.Name, version) && Valid(cache.Group, cache.Name, anchor))
            {
                anchors.Add(version, anchor);
            }
        }

        return anchors;
    }

    private Snapshot Publish(KeyMoveCache cache, string[] versions, Dictionary<string, string> anchors)
    {
        _read.TryGetValue(cache.Name, out var held);
        var sameVersions = held is not null && held.Versions.AsSpan().SequenceEqual(versions);
        var sameAnchors = held is not null && held.Anchors.Count == anchors.Count
            && anchors.All(a => held.Anchors.TryGetValue(a.Key, out var anchor) && anchor == a.Value);
        if (sameAnchors && sameVersions)
        {
            return held!;
        }

        if (!sameAnchors)
        {
            // Install the key mapping before making a newly stamped version available to deletes and scans.
            cache.UpdateStandardAnchors?.Invoke(anchors);
        }

        var liveByAnchor = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var version in versions)
        {
            if (anchors.TryGetValue(version, out var anchor) && anchor != version)
            {
                liveByAnchor.TryAdd(anchor, version);
            }
        }

        var snapshot = new Snapshot(sameVersions ? held!.Versions : versions, anchors, liveByAnchor, SharesStandardKeys(cache, versions, anchors));
        _read[cache.Name] = snapshot;
        return snapshot;
    }

    private async Task RecordCacheAsync(IDatabase database, MoveKeyNames names, KeyMoveCache cache, string? ownScope, IReadOnlyList<NodeAdvert> fresh, Func<string, CancellationToken, Task<bool>> hasStandardKeys, long now, CancellationToken cancellationToken)
    {
        var group = cache.Group;
        var key = names.Versions(group, cache.Name);
        var anchorsKey = names.VersionAnchors(group, cache.Name);
        var anchor = OwnAnchor(cache);
        var stampOwn = !_stamps[cache.Name].Ready || !_read.TryGetValue(cache.Name, out var snapshot) || !HasOwnStamp(cache, snapshot);
        if (stampOwn)
        {
            anchor = await StampVersionAsync(database, key, anchorsKey, cache, now, cancellationToken).ConfigureAwait(false);
        }

        var live = Advertised(group, cache.Name, ownScope, fresh).Append(cache.Version!).ToHashSet(StringComparer.Ordinal);
        var anchors = await ReadAndRepairAnchorsAsync(database, cache, key, anchorsKey, cancellationToken).ConfigureAwait(false);
        var entries = live.Where(v => (!stampOwn || v != cache.Version) && anchors.ContainsKey(v)).Select(v => new SortedSetEntry(v, now)).ToArray();
        if (entries.Length > 0)
        {
            await database.SortedSetAddAsync(key, entries, Master).ConfigureAwait(false);
        }

        if (cache.PreviousVersion is not { } previous || !live.Contains(previous) || anchors.ContainsKey(previous))
        {
            await SeedAsync(database, names, cache, key, now, anchor).ConfigureAwait(false);
        }

        // Without a version in the standard keys, the leader cannot tell whether a version still holds keys.
        if (cache.MaxSourceTtl is { } life && cache.StandardPatternOf is { } pattern)
        {
            var prune = new Prune(key, anchorsKey, group, cache.Name, cache.Version!, cache.StandardPatternAtAnchor, pattern, cache.InPlacePatternOf, live, anchors, now, (long)life.TotalMilliseconds);
            await PruneAsync(database, prune, hasStandardKeys, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task<Dictionary<string, string>> ReadAndRepairAnchorsAsync(IDatabase database, KeyMoveCache cache, RedisKey key, RedisKey anchorsKey, CancellationToken cancellationToken)
    {
        var members = await database.SortedSetRangeByRankWithScoresAsync(key, flags: Master).WaitAsync(cancellationToken).ConfigureAwait(false);
        var entries = await database.HashGetAllAsync(anchorsKey, Master).WaitAsync(cancellationToken).ConfigureAwait(false);
        var anchors = ReadAnchors(cache, entries);
        foreach (var member in members)
        {
            var version = member.Element.ToString();
            if (anchors.ContainsKey(version) || !Valid(cache.Group, cache.Name, version))
            {
                continue;
            }

            // A legacy member already admitted to the durable set used its own version as the standard key name.
            var repair = database.CreateTransaction();
            repair.AddCondition(Condition.SortedSetEqual(key, member.Element, member.Score));
            repair.AddCondition(Condition.HashNotExists(anchorsKey, member.Element));
            _ = repair.HashSetAsync(anchorsKey, member.Element, member.Element, flags: Master);
            if (await repair.ExecuteAsync(Master).WaitAsync(cancellationToken).ConfigureAwait(false))
            {
                anchors.Add(version, version);
            }
        }

        return anchors;
    }

    private IEnumerable<string> Advertised(string group, string cacheId, string? scope, IReadOnlyList<NodeAdvert> fresh) =>
        fresh.Where(a => a.Scope == scope).Select(a => a.VersionOf(cacheId)).OfType<string>().Where(v => Valid(group, cacheId, v));

    private async Task PruneAsync(IDatabase database, Prune prune, Func<string, CancellationToken, Task<bool>> hasStandardKeys, CancellationToken cancellationToken)
    {
        var aged = await database.SortedSetRangeByScoreWithScoresAsync(prune.Key, double.NegativeInfinity, prune.Now - prune.Life, Exclude.Stop, flags: Master).ConfigureAwait(false);
        foreach (var entry in aged)
        {
            var version = entry.Element.ToString();
            // Skip a member whose anchor could not be repaired this pass.
            if (prune.Live.Contains(version) || !prune.Anchors.ContainsKey(version) || !ScanDue(prune, version))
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
        // Standard keys a compat set shares with the own version say nothing of this version, so only its keys in place hold it then.
        var standard = prune.PatternOf(version);
        var held = (standard != prune.PatternOf(prune.Own) && await hasStandardKeys(standard, cancellationToken).ConfigureAwait(false))
            || (prune.InPlacePattern is { } inPlace && await hasStandardKeys(inPlace(version), cancellationToken).ConfigureAwait(false));
        _scanned[(prune.CacheId, version)] = prune.Now;
        if (held)
        {
            return;
        }

        // Removed only while it holds the score read above: a node that stamped it meanwhile keeps it.
        var remove = database.CreateTransaction();
        remove.AddCondition(Condition.SortedSetEqual(prune.Key, entry.Element, entry.Score));
        remove.AddCondition(Condition.HashEqual(prune.AnchorsKey, entry.Element, prune.Anchors[version]));
        _ = remove.SortedSetRemoveAsync(prune.Key, entry.Element, Master);
        _ = remove.HashDeleteAsync(prune.AnchorsKey, entry.Element, Master);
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

    /// <summary>A versioned cache can use the library once a read confirms this node's durable stamp.</summary>
    internal sealed class ServingStamp
    {
        private volatile string? _anchor;
        private volatile bool _ready;

        public string? Anchor => _anchor;

        public bool Written => _anchor is not null;

        public bool Ready => _ready;

        public void MarkWritten(string anchor) => _anchor = anchor;

        public void Confirm() => _ready = true;
    }

    private sealed record Snapshot(string[] Versions, Dictionary<string, string> Anchors, Dictionary<string, string> LiveByAnchor, bool HasSharedStandardKeys);

    private sealed record Prune(RedisKey Key, RedisKey AnchorsKey, string Group, string CacheId, string Own, Func<string, string>? PatternAtAnchor, Func<string, string> Pattern, Func<string, string>? InPlacePattern, HashSet<string> Live, Dictionary<string, string> Anchors, long Now, long Life)
    {
        public string PatternOf(string version) =>
            PatternAtAnchor is { } literal && Anchors.TryGetValue(version, out var anchor) ? literal(anchor) : Pattern(version);
    }
}
