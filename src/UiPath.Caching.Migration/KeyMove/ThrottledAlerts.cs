using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Throttles alerts by group, code and detail, or by group, code and scope for alerts that repeat per key, which then carry the count of the keys left out.</summary>
internal sealed class ThrottledAlerts(Action<KeyMoveAlert>? inner, TimeProvider time, TimeSpan period)
{
    private const int PruneAbove = 10_000;

    private readonly ConcurrentDictionary<(string Group, string Code, string Detail), long> _sent = new();
    private readonly ConcurrentDictionary<(string Group, string Code, string Detail), byte> _delivering = new();
    private readonly ConcurrentDictionary<(string Group, string Code, string Detail), long> _suppressed = new();

    public void Raise(KeyMoveAlert alert)
    {
        if (inner is null)
        {
            return;
        }

        var key = (alert.Group, alert.Code, alert.Scope ?? alert.Detail);
        if (!_delivering.TryAdd(key, 0))
        {
            Suppress(alert, key);
            return;
        }

        try
        {
            if (_sent.TryGetValue(key, out var sent) && time.GetElapsedTime(sent) < period)
            {
                Suppress(alert, key);
                return;
            }

            inner(WithCount(alert, key));
            var now = time.GetTimestamp();
            _sent[key] = now;
            Prune(now);
        }
        finally
        {
            _delivering.TryRemove(key, out _);
        }
    }

    /// <summary>Delivers the alert at once, with no throttle, for one whose caller already decides when it is raised.</summary>
    public void RaiseNow(KeyMoveAlert alert) => inner?.Invoke(alert);

    private void Suppress(KeyMoveAlert alert, (string Group, string Code, string Detail) key)
    {
        if (alert.Scope is not null)
        {
            _suppressed.AddOrUpdate(key, 1, static (_, n) => n + 1);
        }
    }

    private KeyMoveAlert WithCount(KeyMoveAlert alert, (string Group, string Code, string Detail) key) =>
        alert.Scope is not null && _suppressed.TryRemove(key, out var left)
            ? new KeyMoveAlert(alert.Group, alert.Code, $"{alert.Detail} {left} more since the last alert.")
            : alert;

    private void Prune(long now)
    {
        if (_sent.Count > PruneAbove)
        {
            foreach (var old in _sent.Where(e => time.GetElapsedTime(e.Value, now) >= period).ToArray())
            {
                _sent.TryRemove(old);
                _suppressed.TryRemove(old.Key, out _);
            }
        }
    }
}
