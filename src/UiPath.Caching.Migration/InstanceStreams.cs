using UiPath.Caching.Broadcast.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration;

/// <summary>The streams of each instance move group, which the stream maintainers on both instances leave alone while the group's move lasts.</summary>
internal sealed class InstanceStreams(Dictionary<string, InstanceStreams.Streams> streams, string prefix)
{
    private readonly Dictionary<string, bool> _lasts = new(StringComparer.Ordinal);
    private readonly HashSet<string> _caches = new(streams.Values.SelectMany(held => held.Caches), StringComparer.Ordinal);
    private readonly Lock _gate = new();

    public StreamMoveHold Hold { get; } = new();

    /// <summary>The start of every stream key of the stack, before any connection prefix.</summary>
    public string Prefix => prefix;

    /// <summary>The caches of the moved groups, whose invalidations go through these streams.</summary>
    public IReadOnlySet<string> Caches => _caches;

    /// <summary>The cache topics of each group, as the stack's stream keys: each cache's own topic, and every topic of a version of it, whichever versions are live.</summary>
    public static InstanceStreams Of(IEnumerable<string> groups, IReadOnlyDictionary<string, RoutedEntry> routed, CacheOptions options)
    {
        var keys = new PrefixStrategy(RedisKeyspaces.Streams, options);
        if (!options.BroadcastEnabled)
        {
            // With broadcast off no invalidation reaches a stream, so a group holds and drains none: its caches move as plain caches.
            return new InstanceStreams(new Dictionary<string, Streams>(StringComparer.Ordinal), keys.GetRedisKey(string.Empty).ToString());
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

    /// <summary>For <see cref="KeyMoveSetup.BeforeAck"/>: holds the group's streams from the start of its move until it is closed.</summary>
    public void Acknowledge(string group, ActedState acting)
    {
        if (!streams.TryGetValue(group, out var held))
        {
            return;
        }

        var lasts = StreamMoveHold.LastsAt(acting.State);
        lock (_gate)
        {
            if (_lasts.TryGetValue(group, out var last) && last == lasts)
            {
                return;
            }

            Hold.Update(group, lasts, held.Keys, held.Prefixes);
            _lasts[group] = lasts;
        }
    }

    /// <summary>The stream keys of a group's caches; empty for any other group.</summary>
    public IReadOnlyList<string> KeysOf(string group) => streams.TryGetValue(group, out var held) ? held.Keys : [];

    /// <summary>The stream keys of a group's caches, the key starts of their versions, and the caches.</summary>
    internal sealed record Streams(string[] Keys, string[] Prefixes, string[] Caches);
}
