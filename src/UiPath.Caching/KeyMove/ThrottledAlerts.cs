using System.Collections.Concurrent;

namespace UiPath.Caching.KeyMove;

/// <summary>Throttles alerts by group, code and scope or detail.</summary>
internal sealed class ThrottledAlerts(Action<KeyMoveAlert>? inner, TimeProvider time, TimeSpan period)
{
    private const int PruneAbove = 10_000;

    private readonly ConcurrentDictionary<string, long> _sent = new(StringComparer.Ordinal);

    public void Raise(KeyMoveAlert alert)
    {
        if (inner is null)
        {
            return;
        }

        var now = time.GetTimestamp();
        var key = $"{alert.Group}|{alert.Code}|{alert.Scope ?? alert.Detail}";
        if (!TryReserve(key, now))
        {
            return;
        }

        if (_sent.Count > PruneAbove)
        {
            foreach (var old in _sent.Where(e => time.GetElapsedTime(e.Value, now) >= period).ToArray())
            {
                _sent.TryRemove(old);
            }
        }

        inner(alert);
    }

    private bool TryReserve(string key, long now)
    {
        while (_sent.TryGetValue(key, out var previous))
        {
            if (time.GetElapsedTime(previous, now) < period)
            {
                return false;
            }

            if (_sent.TryUpdate(key, now, previous))
            {
                return true;
            }
        }

        return _sent.TryAdd(key, now);
    }
}
