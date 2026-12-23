using System.Collections.Concurrent;
using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Which consumer groups of a stream belong to a node with no entry in the node list, and since when the ones with undelivered entries have stood still.</summary>
internal sealed class AbsentStreamGroups(TimeProvider time, Func<string, long>? leaderTerm = null)
{
    private readonly ConcurrentDictionary<(string Group, string Stream, string ConsumerGroup), Standing> _standing = new();

    /// <summary>Whether a group at <paramref name="delivered"/> has not been given the entry <paramref name="last"/>; false with no entry.</summary>
    public static bool Before(string delivered, string last) => last.Length > 0 && Parse(delivered).CompareTo(Parse(last)) < 0;

    /// <summary>The groups judged departed now; <paramref name="idleTimes"/> gives null or nothing for a group with no consumer, and is null where an idle time does not count empty reads.</summary>
    public async Task<List<StreamGroupEvidence>> JudgeAsync(string group, string stream, string move, DrainNodeList? nodes, string last, IReadOnlyList<(string Name, string Delivered, long Pending)> groups, Func<string, Task<IReadOnlyList<TimeSpan>?>>? idleTimes)
    {
        var judged = new List<StreamGroupEvidence>();
        if (nodes?.Listed is not { } listed)
        {
            _standing.Clear();
            return judged;
        }

        var term = leaderTerm?.Invoke(group) ?? 0;
        var waiting = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (name, delivered, pending) in groups)
        {
            // A group with nothing pending and nothing left to read does not hold the stream, so it has no reason to go.
            var undelivered = Before(delivered, last);
            if (listed.Contains(name) || (pending == 0 && !undelivered))
            {
                continue;
            }

            if (undelivered)
            {
                waiting.Add(name);
            }

            if (idleTimes is not null && await idleTimes(name).ConfigureAwait(false) is { Count: > 0 } idle && idle.All(time => time > nodes.Gone))
            {
                judged.Add(new StreamGroupEvidence(name, delivered, nodes.Gone));
            }
            else if (undelivered && StoodStill((group, stream, name), move, term, delivered, nodes))
            {
                judged.Add(new StreamGroupEvidence(name, delivered));
            }
        }

        ForgetNotWaiting(group, stream, waiting);

        return judged;
    }

    /// <summary>Starts the wait of one group again, after it did not match its evidence.</summary>
    public void Restart(string group, string stream, string consumerGroup) => _standing.TryRemove((group, stream, consumerGroup), out _);

    public void Forget(string group)
    {
        foreach (var key in _standing.Keys.Where(k => k.Group == group))
        {
            _standing.TryRemove(key, out _);
        }
    }

    private static (ulong Ms, ulong Sequence) Parse(string id)
    {
        var dash = id.IndexOf('-', StringComparison.Ordinal);
        return dash < 0
            ? (ulong.Parse(id, CultureInfo.InvariantCulture), 0)
            : (ulong.Parse(id.AsSpan(0, dash), CultureInfo.InvariantCulture), ulong.Parse(id.AsSpan(dash + 1), CultureInfo.InvariantCulture));
    }

    private void ForgetNotWaiting(string group, string stream, HashSet<string> waiting)
    {
        foreach (var key in _standing.Keys.Where(k => k.Group == group && k.Stream == stream && !waiting.Contains(k.ConsumerGroup)))
        {
            _standing.TryRemove(key, out _);
        }
    }

    // Looks further apart than the fresh window are a break: what happened in between was not seen.
    private bool StoodStill((string, string, string) key, string move, long term, string delivered, DrainNodeList nodes)
    {
        var now = time.GetTimestamp();
        if (!_standing.TryGetValue(key, out var standing) || standing.Move != move || standing.Term != term || standing.Delivered != delivered || time.GetElapsedTime(standing.Seen, now) > nodes.Fresh)
        {
            standing = new Standing(move, term, delivered, now, now);
        }

        _standing[key] = standing with { Seen = now };
        return time.GetElapsedTime(standing.Since, now) >= nodes.Gone;
    }

    private sealed record Standing(string Move, long Term, string Delivered, long Since, long Seen);
}
