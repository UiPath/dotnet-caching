using System.Globalization;

namespace UiPath.Caching.Migration;

/// <summary>For a server that resets a consumer's idle time only when it delivers an entry (before Redis 7.2), where a node that reads a quiet stream looks as idle as one that is gone: tells a group that may still be reading from one that has left an entry unread for the window.</summary>
internal sealed class UndeliveredWait(TimeProvider clock, TimeSpan window)
{
    private readonly Dictionary<(RedisKey Stream, string Group), (string Delivered, long Since)> _behind = [];

    /// <summary>False only when the stream has held an entry past the group's last delivery, and that delivery has not moved, for the window. A group with nothing left to read, as on a stream that holds no entry (<paramref name="lastEntryId"/> is null), cannot be told from a live one, so it may read.</summary>
    public bool MayRead(RedisKey stream, string group, string? lastDeliveredId, string? lastEntryId)
    {
        var key = (stream, group);
        if (lastDeliveredId is null || !IsBehind(lastDeliveredId, lastEntryId))
        {
            _behind.Remove(key);
            return true;
        }

        var now = clock.GetTimestamp();
        if (!_behind.TryGetValue(key, out var seen) || seen.Delivered != lastDeliveredId)
        {
            _behind[key] = (lastDeliveredId, now);
            return true;
        }

        return clock.GetElapsedTime(seen.Since, now) < window;
    }

    /// <summary>Forgets the groups the stream no longer has.</summary>
    public void Keep(RedisKey stream, IReadOnlyCollection<string> groups)
    {
        if (_behind.Count == 0)
        {
            return;
        }

        foreach (var key in _behind.Keys.Where(key => key.Stream == stream && !groups.Contains(key.Group)).ToList())
        {
            _behind.Remove(key);
        }
    }

    // An id that does not parse is not known to be behind.
    private static bool IsBehind(string delivered, string? lastEntry) =>
        TryParse(delivered, out var read) && TryParse(lastEntry, out var last) && read.CompareTo(last) < 0;

    private static bool TryParse(string? entryId, out (ulong Milliseconds, ulong Sequence) id)
    {
        id = default;
        var span = entryId.AsSpan();
        var separator = span.IndexOf('-');
        return separator > 0
            && ulong.TryParse(span[..separator], NumberStyles.None, CultureInfo.InvariantCulture, out id.Milliseconds)
            && ulong.TryParse(span[(separator + 1)..], NumberStyles.None, CultureInfo.InvariantCulture, out id.Sequence);
    }
}
