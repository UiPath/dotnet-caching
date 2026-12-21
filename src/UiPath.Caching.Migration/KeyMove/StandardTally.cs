namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The distinct owned standard keys of one walk, as many as <see cref="KeyMoveLeftoverSettings.TrackLimit"/>, each with whether any observation of it found no TTL. SCAN can return a key twice, so a key counts once, and one observation without a TTL is enough.</summary>
internal sealed class StandardTally(int limit = KeyMoveLeftoverSettings.TrackLimit)
{
    private const int NameCount = 20;

    private readonly Dictionary<string, bool> _keys = [with(StringComparer.Ordinal)];
    private long _untracked;

    /// <summary>Notes an observation of <paramref name="key"/>; false when the tally is full and the key is not one it holds, so its TTL is not worth reading, since the count is past any cap.</summary>
    public bool Add(string key)
    {
        if (_keys.ContainsKey(key))
        {
            return true;
        }

        if (_keys.Count < limit)
        {
            _keys[key] = false;
            return true;
        }

        _untracked++;
        return false;
    }

    /// <summary>Merges what a TTL read found for <paramref name="key"/>: a key with no TTL in any observation stays without one.</summary>
    public void Observe(string key, bool noTtl)
    {
        if (noTtl && _keys.ContainsKey(key))
        {
            _keys[key] = true;
        }
    }

    public StandardInspection Result(bool blocked, bool stopped) =>
        new(_keys.Count + _untracked, blocked, stopped, _keys.Count(k => k.Value), [.. _keys.Keys.Order(StringComparer.Ordinal).Take(NameCount)]);
}
