using UiPath.Caching.Broadcast.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The streams of each instance move group, which the stream maintainers on both instances leave alone while the group's move lasts.</summary>
internal sealed class InstanceStreams(Dictionary<string, InstanceStreams.Streams> streams, string prefix, KeyComposer? composer = null)
{
    private readonly Dictionary<string, bool> _lasts = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, string> _soleGroups = SoleGroupsOf(streams);
    private readonly HashSet<string> _caches = new(streams.Values.SelectMany(held => held.Caches), StringComparer.Ordinal);
    private readonly Dictionary<string, long> _reads = [with(StringComparer.Ordinal)];
    private readonly Lock _gate = new();
    private bool _closed;
    private volatile bool _selected = true;

    /// <summary>What the moves hold. Empty until <see cref="Rearm"/>, which every library start makes before the node reads any state: a node whose library never starts, as in bypass with no cutover, takes no part in a move and holds nothing, so its maintainer works as it does without one.</summary>
    public StreamMoveHold Hold { get; } = new();

    /// <summary>The number of definitive reads the node has made of a group's state, taken at every <see cref="Rearm"/> as the baseline: a group's streams are let go only on rules stamped with more reads than that, so never on rules an earlier attempt's read produced.</summary>
    public Func<string, long>? ReadsOf { get; set; }

    /// <summary>Whether a registered cache claims the key as its data, as a string or a hash; set at every library start, and unset it claims none.</summary>
    public Func<string, bool>? Claims { get; set; }

    /// <summary>Told each time the node acknowledges a state of a group that is not Copied.</summary>
    public Action<string>? LeftCopied { get; set; }

    /// <summary>The start of every stream key of the stack, before any connection prefix.</summary>
    public string Prefix => prefix;

    /// <summary>The composer of the stream keys, as their strategy reports it; null when none is known and <see cref="Prefix"/> is read as a leading prefix.</summary>
    public KeyComposer? Composer => composer;

    /// <summary>The caches of the moved groups, whose invalidations go through a topic, whatever the transport: the subscription readiness and the drain need follow them. Only the ownership of stream keys (<see cref="KeysOf"/>) ends when no stack writes Redis Streams.</summary>
    public IReadOnlySet<string> Caches => _caches;

    /// <summary>Whether the start attempt that last <see cref="Select"/>ed has a stack that writes Redis Streams, whose stream names are then the library's own.</summary>
    public bool StreamsWritten => _selected;

    /// <summary>How many times a library start held the streams again: a start refused before it holds anything leaves it unchanged.</summary>
    public int Rearms { get; private set; }

    /// <summary>The cache topics of each group, as the stack's stream keys: each cache's own topic, and every topic of a version of it, whichever versions are live.</summary>
    public static InstanceStreams Of(IEnumerable<string> groups, IReadOnlyDictionary<string, RoutedEntry> routed, CacheOptions options)
    {
        var keys = new PrefixStrategy(RedisKeyspaces.Streams, options);
        var layout = keys.Layout;
        var composer = KeyComposer.From(layout);
        if (!options.BroadcastEnabled)
        {
            // With broadcast off no invalidation reaches a stream, so a group holds and drains none: its caches move as plain caches.
            return new InstanceStreams([with(StringComparer.Ordinal)], layout.Affix, composer);
        }

        var moved = groups.ToHashSet(StringComparer.Ordinal);
        var byGroup = routed.Where(entry => moved.Contains(entry.Value.Group))
            .GroupBy(entry => entry.Value.Group, StringComparer.Ordinal)
            .ToDictionary(
                g => g.Key,
                g => new Streams(
                    [.. g.Select(entry => keys.GetRedisKey(RouterTopics.Of(entry.Key)).ToString())],
                    // An instance move refuses versioned caches, so only the topic stream of each moved cache is held: a prefix would also hold unrelated streams that share it.
                    [],
                    [.. g.Select(entry => entry.Key)]),
                StringComparer.Ordinal);
        return new InstanceStreams(byGroup, layout.Affix, composer);
    }

    /// <summary>For <see cref="KeyMoveSetup.BeforeAck"/>: holds the group's streams from the start of its move until it is closed.</summary>
    public bool Acknowledge(string group, ActedState acting)
    {
        if (!streams.TryGetValue(group, out var held))
        {
            return true;
        }

        if (acting.State != KeyMoveStates.Copied)
        {
            LeftCopied?.Invoke(group);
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

            if (!lasts || _selected)
            {
                // A stack that writes no stream starts no hold; one an earlier attempt took is let go only by the state-confirmed path.
                Hold.Update(group, lasts, held.Keys, held.Prefixes);
            }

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
                if (_selected)
                {
                    Hold.Update(group, true, held.Keys, held.Prefixes);
                }
            }
        }
    }

    /// <summary>Whether the start attempt that begins has a stack that publishes over Redis Streams. With none, no move can write a stream, so no new hold starts, whatever a move's state says; a hold an earlier attempt took is let go only by the state-confirmed path. Set before <see cref="Rearm"/>, and by each attempt.</summary>
    public void Select(bool streamsSelected)
    {
        lock (_gate)
        {
            _selected = streamsSelected;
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

    /// <summary>The stream keys of a group's caches; empty for any other group, and for every group when no stack of the attempt writes Redis Streams, where a stream of the name is another writer's and is neither exempted, drained nor retired.</summary>
    public IReadOnlyList<string> KeysOf(string group) => _selected && streams.TryGetValue(group, out var held) ? held.Keys : [];

    /// <summary>The streams of <see cref="KeysOf"/> that no cache of another group uses too.</summary>
    public IReadOnlyList<string> OwnKeysOf(string group) => [.. KeysOf(group).Where(key => GroupOf(key) == group)];

    /// <summary>The group whose caches alone use the stream; null for a stream of no group and for one that caches of two groups share.</summary>
    public string? GroupOf(string stream) => _selected ? _soleGroups.GetValueOrDefault(stream) : null;

    private static Dictionary<string, string> SoleGroupsOf(Dictionary<string, Streams> streams) =>
        streams.SelectMany(held => held.Value.Keys.Distinct(StringComparer.Ordinal), (held, key) => (Key: key, Group: held.Key))
            .GroupBy(use => use.Key, use => use.Group, StringComparer.Ordinal)
            .Where(uses => uses.Count() == 1)
            .ToDictionary(uses => uses.Key, uses => uses.Single(), StringComparer.Ordinal);

    // The reads the rules stand on, not the count now: rules evaluated from an earlier attempt's read stay refused however many reads come after.
    private bool ReadSinceRearm(string group, long stamped) => ReadsOf is null || stamped > _reads.GetValueOrDefault(group);

    /// <summary>The stream keys of a group's caches, the key starts of their versions, and the caches.</summary>
    internal sealed record Streams(string[] Keys, string[] Prefixes, string[] Caches);
}
