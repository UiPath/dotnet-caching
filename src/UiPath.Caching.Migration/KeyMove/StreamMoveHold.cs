using UiPath.Caching.Broadcast.Redis;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Keeps every group and stream of the moves in progress, on either side, while each move lasts.</summary>
internal sealed class StreamMoveHold : IStreamGroupHold
{
    private readonly Dictionary<string, HashSet<string>> _byGroup = [with(StringComparer.Ordinal)];
    private readonly Lock _gate = new();
    private readonly Dictionary<string, string[]> _prefixesByGroup = [with(StringComparer.Ordinal)];
    private volatile HashSet<string> _all = [];
    private volatile string[] _prefixes = [];
    private volatile HashSet<string>? _departed;

    /// <summary>Whether a move in the state still needs its streams: from its start until it is closed.</summary>
    public static bool Lasts(StateRecord? state) => state is not null && LastsAt(state.State);

    /// <summary>Whether a move at this stage still needs its streams.</summary>
    public static bool LastsAt(string stage) => stage != KeyMoveStates.Off && stage != KeyMoveStates.Done;

    /// <summary>Replaces the streams held for one group, as the maintainer sees their keys; the other groups keep theirs.</summary>
    public void Update(string group, StateRecord? state, IEnumerable<string> streams) => Update(group, Lasts(state), streams, []);

    /// <summary>Holds the group's streams, and every stream whose key starts with one of <paramref name="streamPrefixes"/>, while <paramref name="lasts"/>.</summary>
    public void Update(string group, bool lasts, IEnumerable<string> streams, IEnumerable<string> streamPrefixes)
    {
        HashSet<string>? held = lasts ? [.. streams] : null;
        string[]? prefixes = lasts ? [.. streamPrefixes] : null;
        lock (_gate)
        {
            if (held is not null)
            {
                _byGroup[group] = held;
                _prefixesByGroup[group] = prefixes!;
            }
            else
            {
                _byGroup.Remove(group);
                _prefixesByGroup.Remove(group);
            }

            _all = [.. _byGroup.Values.SelectMany(s => s)];
            _prefixes = [.. _prefixesByGroup.Values.SelectMany(p => p)];
        }
    }

    /// <summary>Sets the nodes whose entry left or went stale; their groups no longer hold a stream. Null, the list being unjudged, holds every group again.</summary>
    public void UpdateDeparted(IEnumerable<string>? departed) => _departed = departed is null ? null : [.. departed];

    public bool Holds(string stream, string group) => HoldsStream(stream) && !(_departed?.Contains(group) ?? false);

    public bool HoldsStream(string stream) => _all.Contains(stream) || HoldsByPrefix(stream);

    private bool HoldsByPrefix(string stream)
    {
        var prefixes = _prefixes;
        for (var index = 0; index < prefixes.Length; index++)
        {
            if (stream.StartsWith(prefixes[index], StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }
}
