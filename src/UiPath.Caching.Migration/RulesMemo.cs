using System.Collections.Concurrent;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Keeps the rules of a group for a moment, so a hot path asks the snapshot monitor (which builds a view each time) a few times a second, not per call.</summary>
internal sealed class RulesMemo(TimeProvider clock, TimeSpan life)
{
    private readonly ConcurrentDictionary<string, Held> _held = new(StringComparer.Ordinal);
    private readonly Dictionary<string, long> _generations = [with(StringComparer.Ordinal)];
    private readonly Lock _gate = new();
    private readonly long _lifeTicks = (long)(life.TotalSeconds * clock.TimestampFrequency);

    public GroupRules Get(string group, Func<string, GroupRules> read)
    {
        var now = clock.GetTimestamp();
        if (_held.TryGetValue(group, out var held) && now - held.At < _lifeTicks)
        {
            return held.Rules;
        }

        long generation;
        lock (_gate)
        {
            generation = _generations.GetValueOrDefault(group);
        }

        var rules = read(group);
        lock (_gate)
        {
            // A Forget during the read means the rules may predate what it was told, so they are returned but not kept.
            if (_generations.GetValueOrDefault(group) == generation)
            {
                _held[group] = new Held(rules, now);
            }
        }

        return rules;
    }

    public void Forget(string group)
    {
        lock (_gate)
        {
            _generations[group] = _generations.GetValueOrDefault(group) + 1;
            _held.TryRemove(group, out _);
        }
    }

    private sealed record Held(GroupRules Rules, long At);
}
