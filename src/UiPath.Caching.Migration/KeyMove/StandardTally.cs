namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The distinct owned standard keys of one walk, as many as <see cref="KeyMoveLeftoverSettings.TrackLimit"/>, each with whether any observation of it found no TTL. SCAN can return a key twice, so a key counts once, and one observation without a TTL is enough.</summary>
internal sealed class StandardTally(int limit = KeyMoveLeftoverSettings.TrackLimit)
{
    private const int NameCount = 20;

    private readonly Dictionary<string, bool> _keys = [with(StringComparer.Ordinal)];
    private bool _exceeded;

    /// <summary>Notes an observation of <paramref name="key"/>; false when the tally is full and the key is not one it holds, so its TTL is not worth reading: the walk is past any cap and the start refuses it.</summary>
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

        _exceeded = true;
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

    /// <summary>The distinct keys held; once a key did not fit, the walk met more than the limit, and the counts are those of the keys held, not exact ones.</summary>
    public StandardInspection Result(bool blocked, bool stopped) =>
        new(_keys.Count, blocked, stopped, _keys.Count(k => k.Value), [.. _keys.Keys.Order(StringComparer.Ordinal).Take(NameCount)], _exceeded);
}
