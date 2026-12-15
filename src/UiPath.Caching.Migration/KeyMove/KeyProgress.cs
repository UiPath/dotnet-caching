namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The keys the passes of one mover runner found and did not move, per cache, for the keys-left gauge.</summary>
internal sealed class KeyProgress(string group, string runner)
{
    private readonly Dictionary<string, long> _found = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, long> _moved = [with(StringComparer.Ordinal)];
    private readonly HashSet<string> _reported = [with(StringComparer.Ordinal)];
    private bool _full;

    /// <summary>Starts counting a pass; only a pass that scans from the start gives the gauge a value.</summary>
    public void Begin(bool full)
    {
        _found.Clear();
        _moved.Clear();
        _full = full;
    }

    public void Found(string cache, bool moved)
    {
        _found[cache] = _found.GetValueOrDefault(cache) + 1;
        if (moved)
        {
            _moved[cache] = _moved.GetValueOrDefault(cache) + 1;
        }
    }

    /// <summary>Publishes a full pass that ended; a cache reported before and not found now reads zero.</summary>
    public void End()
    {
        if (!_full)
        {
            return;
        }

        _full = false;
        _reported.UnionWith(_found.Keys);
        KeyMoveTelemetry.RecordKeysLeft(group, runner, _reported.ToDictionary(cache => cache, cache => _found.GetValueOrDefault(cache) - _moved.GetValueOrDefault(cache), StringComparer.Ordinal));
    }

    public void Stop() => KeyMoveTelemetry.ForgetKeysLeft(group, runner);
}
