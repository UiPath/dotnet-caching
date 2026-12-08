using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Broadcast.Redis;

/// <summary>Keeps every group and stream of the moves in progress, on either side, while each move lasts.</summary>
internal sealed class StreamMoveHold : IStreamGroupHold
{
    private readonly Dictionary<string, HashSet<string>> _byGroup = new(StringComparer.Ordinal);
    private readonly Lock _gate = new();
    private volatile HashSet<string> _all = [];
    private volatile HashSet<string>? _departed;

    /// <summary>Whether a move in the state still needs its streams: from its start until it is closed.</summary>
    public static bool Lasts(StateRecord? state) => state is not null && state.State != KeyMoveStates.Off && state.State != KeyMoveStates.Done;

    /// <summary>Replaces the streams held for one group, as the maintainer sees their keys; the other groups keep theirs.</summary>
    public void Update(string group, StateRecord? state, IEnumerable<string> streams)
    {
        HashSet<string>? held = Lasts(state) ? [.. streams] : null;
        lock (_gate)
        {
            if (held is not null)
            {
                _byGroup[group] = held;
            }
            else
            {
                _byGroup.Remove(group);
            }

            _all = [.. _byGroup.Values.SelectMany(s => s)];
        }
    }

    /// <summary>Sets the nodes whose entry left or went stale; their groups no longer hold a stream. Null, the list being unjudged, holds every group again.</summary>
    public void UpdateDeparted(IEnumerable<string>? departed) => _departed = departed is null ? null : [.. departed];

    public bool Holds(string stream, string group) => HoldsStream(stream) && !(_departed?.Contains(group) ?? false);

    public bool HoldsStream(string stream) => _all.Contains(stream);
}
