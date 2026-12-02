namespace UiPath.Caching.KeyMove;

/// <summary>Defers provisional version alerts until the scan result is accepted.</summary>
internal sealed class VersionBlockerAlerts
{
    // The alert sink throttles these by group, code and cache. Keep one example per cache.
    private Dictionary<string, KeyMoveAlert>? _deferred;

    public void Record(Action<KeyMoveAlert>? alert, KeyBlocker blocker, string group, string key)
    {
        if (alert is null)
        {
            return;
        }

        if (blocker.Code == RegisteredKeySpace.UnconfirmedVersion)
        {
            var deferred = _deferred ??= new Dictionary<string, KeyMoveAlert>(StringComparer.Ordinal);
            if (!deferred.ContainsKey(blocker.Cache))
            {
                deferred.Add(blocker.Cache, blocker.ToAlert(group, key));
            }
        }
        else
        {
            alert(blocker.ToAlert(group, key));
        }
    }

    public void Merge(VersionBlockerAlerts other)
    {
        if (other._deferred is { } alerts)
        {
            _deferred ??= new(StringComparer.Ordinal);
            foreach (var (cache, alert) in alerts)
            {
                _deferred.TryAdd(cache, alert);
            }
        }
    }

    public void Emit(Action<KeyMoveAlert>? alert)
    {
        if (alert is not null && _deferred is { } alerts)
        {
            foreach (var value in alerts.Values)
            {
                alert(value);
            }
        }
    }
}
