using System.Collections.Concurrent;

namespace UiPath.Caching.Migration;

/// <summary>How long the writes of a group wait behind the exit fence of a state, counted from when this node first met it. All of them share the time, so a fence that stays up does not hold each new write.</summary>
internal sealed class InstanceFenceClock(TimeProvider clock, TimeSpan limit)
{
    private readonly ConcurrentDictionary<string, (string Id, long Met)> _met = new(StringComparer.Ordinal);

    /// <summary>The longest one write waits for a stage change.</summary>
    public TimeSpan Limit => limit;

    /// <summary>How long a write of the group may still wait for the fence over the state with this id, zero or less when the time is over; the first call for another id starts it again.</summary>
    public TimeSpan Left(string group, string id)
    {
        var (_, met) = _met.AddOrUpdate(group, static (_, now) => now, static (_, held, now) => held.Id == now.Id ? held : now, (Id: id, Met: clock.GetTimestamp()));
        return limit - clock.GetElapsedTime(met);
    }
}
