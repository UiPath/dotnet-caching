using UiPath.Caching.Broadcast.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The streams of each instance move group, which the stream maintainers on both instances leave alone while the group's move lasts.</summary>
internal sealed class InstanceStreams(Dictionary<string, InstanceStreams.Streams> streams, string prefix)
{
    private readonly Dictionary<string, bool> _lasts = [with(StringComparer.Ordinal)];
    private readonly HashSet<string> _caches = new(streams.Values.SelectMany(held => held.Caches), StringComparer.Ordinal);
    private readonly Dictionary<string, long> _reads = [with(StringComparer.Ordinal)];
    private readonly Lock _gate = new();
    private bool _closed;

    /// <summary>What the moves hold. Empty until <see cref="Rearm"/>, which every library start makes before the node reads any state: a node whose library never starts, as in bypass with no cutover, takes no part in a move and holds nothing, so its maintainer works as it does without one.</summary>
    public StreamMoveHold Hold { get; } = new();

    /// <summary>The number of definitive reads the node has made of a group's state, taken at every <see cref="Rearm"/> as the baseline: a group's streams are let go only on rules stamped with more reads than that, so never on rules an earlier attempt's read produced.</summary>
    public Func<string, long>? ReadsOf { get; set; }

    /// <summary>Whether a registered cache claims the key as its data, as a string or a hash; set at every library start, and unset it claims none.</summary>
    public Func<string, bool>? Claims { get; set; }

    /// <summary>The start of every stream key of the stack, before any connection prefix.</summary>
    public string Prefix => prefix;

    /// <summary>The start of the stream keys the application's own broadcast writes, when the application's key namespace is not the stack's: set once a library cache definition makes the application's factory caches part of the move; null otherwise.</summary>
    public string? ApplicationPrefix { get; set; }

    /// <summary>The globs of every stream key of the move's instances, the stack's and the application's.</summary>
    public IReadOnlyList<string> StreamPatterns => ApplicationPrefix is { Length: > 0 } application && !string.Equals(application, prefix, StringComparison.Ordinal)
        ? [Glob(prefix), Glob(application)]
        : [Glob(prefix)];

    /// <summary>The caches of the moved groups, whose invalidations go through these streams.</summary>
    public IReadOnlySet<string> Caches => _caches;

    /// <summary>How many times a library start held the streams again: a start refused before it holds anything leaves it unchanged.</summary>
    public int Rearms { get; private set; }

    /// <summary>The cache topics of each group, as the stack's stream keys: each cache's own topic, and every topic of a version of it, whichever versions are live.</summary>
    public static InstanceStreams Of(IEnumerable<string> groups, IReadOnlyDictionary<string, RoutedEntry> routed, CacheOptions options)
    {
        var keys = new PrefixStrategy(RedisKeyspaces.Streams, options);
        if (!options.BroadcastEnabled)
        {
            // With broadcast off no invalidation reaches a stream, so a group holds and drains none: its caches move as plain caches.
            return new InstanceStreams([with(StringComparer.Ordinal)], keys.GetRedisKey(string.Empty).ToString());
        }

        var moved = groups.ToHashSet(StringComparer.Ordinal);
        var byGroup = routed.Where(entry => moved.Contains(entry.Value.Group))
            .GroupBy(entry => entry.Value.Group, StringComparer.Ordinal)
            .ToDictionary(
                g => g.Key,
                g => new Streams(
                    [.. g.Select(entry => keys.GetRedisKey(RouterTopics.Of(entry.Key)).ToString())],
                    [.. g.Select(entry => keys.GetRedisKey(RouterTopics.VersionsOf(entry.Key)).ToString())],
                    [.. g.Select(entry => entry.Key)]),
                StringComparer.Ordinal);
        return new InstanceStreams(byGroup, keys.GetRedisKey(string.Empty).ToString());
    }

    /// <summary>Adds the streams the application's factory caches receive on, which no routed topic names, to the groups their caches belong to, so the group holds them and the destination gate counts them as the receiving streams they are: reading such a cache before the copy can create its stream and consumer group on the destination. Adding a stream a second time changes nothing.</summary>
    public void AddApplicationStreams(IEnumerable<(string Group, string Key)> keys)
    {
        lock (_gate)
        {
            foreach (var added in keys.GroupBy(entry => entry.Group, StringComparer.Ordinal))
            {
                var names = added.Select(entry => entry.Key).ToArray();
                streams[added.Key] = streams.TryGetValue(added.Key, out var held)
                    ? held with { Keys = [.. held.Keys.Union(names, StringComparer.Ordinal)] }
                    : new Streams(names, [], []);
            }
        }
    }

    /// <summary>For <see cref="KeyMoveSetup.BeforeAck"/>: holds the group's streams from the start of its move until it is closed.</summary>
    public bool Acknowledge(string group, ActedState acting)
    {
        if (!streams.TryGetValue(group, out var held))
        {
            return true;
        }

        var lasts = StreamMoveHold.LastsAt(acting.State);
        lock (_gate)
        {
            if (_closed)
            {
                // The start was given up: a late acknowledgement of a node being stopped holds nothing.
                return false;
            }

            if (_lasts.TryGetValue(group, out var last) && last == lasts)
            {
                return true;
            }

            if (!lasts && !ReadSinceRearm(group, acting.Reads))
            {
                // A state cached from an earlier attempt: the acknowledgement waits for a read of this one.
                return false;
            }

            Hold.Update(group, lasts, held.Keys, held.Prefixes);
            _lasts[group] = lasts;
            return true;
        }
    }

    /// <summary>For <see cref="KeyMoveSetup.NoMoveRecords"/>: lets go of the group's streams, which no move needs once neither instance holds a record of one.</summary>
    public void Release(string group, long reads)
    {
        if (!streams.TryGetValue(group, out var held))
        {
            return;
        }

        lock (_gate)
        {
            if (_closed || (_lasts.TryGetValue(group, out var last) && !last) || !ReadSinceRearm(group, reads))
            {
                return;
            }

            Hold.Update(group, false, held.Keys, held.Prefixes);
            _lasts[group] = false;
        }
    }

    /// <summary>Holds every group's streams again until the next acknowledgement, as at the start: for a library start that follows an earlier attempt, which may have let some go.</summary>
    public void Rearm()
    {
        lock (_gate)
        {
            _closed = false;
            _lasts.Clear();
            Rearms++;

            // The departed nodes an earlier attempt judged may be back: every group is held again until this attempt judges the list.
            Hold.UpdateDeparted(null);
            foreach (var (group, held) in streams)
            {
                _reads[group] = ReadsOf?.Invoke(group) ?? 0;
                Hold.Update(group, true, held.Keys, held.Prefixes);
            }
        }
    }

    /// <summary>Closes the holds to further updates once the node is stopped, after a start given up or on shutdown. It lets go of nothing itself: a group's streams are released only by the evidence the normal path asks for (an acknowledgement or a release stamped with a read above this start's baseline), so a hold that evidence has not released stays, since it costs skipped cleanup of those streams and never an invalidation another node still needs. It stays until the next <see cref="Rearm"/> or a fresh read of a later start; late acknowledgements and releases are refused until then.</summary>
    public void Disarm()
    {
        lock (_gate)
        {
            _closed = true;
        }
    }

    /// <summary>The stream keys of a group's caches; empty for any other group.</summary>
    public IReadOnlyList<string> KeysOf(string group) => streams.TryGetValue(group, out var held) ? held.Keys : [];

    /// <summary>The glob of every key that starts with <paramref name="literal"/>: a namespace such as <c>app:tenant[1]</c> holds glob characters that must match themselves.</summary>
    internal static string Glob(string literal) => MasterScanner.EscapeGlob(literal) + "*";

    // The reads the rules stand on, not the count now: rules evaluated from an earlier attempt's read stay refused however many reads come after.
    private bool ReadSinceRearm(string group, long stamped) => ReadsOf is null || stamped > _reads.GetValueOrDefault(group);

    /// <summary>The stream keys of a group's caches, the key starts of their versions, and the caches.</summary>
    internal sealed record Streams(string[] Keys, string[] Prefixes, string[] Caches);
}
