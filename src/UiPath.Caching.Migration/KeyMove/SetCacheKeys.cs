namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Which keys the registered set caches take. A set is no part of the key space the mover reads, so the drain of a group and the gates that leave out another group's sets ask here, by the same patterns and the same ownership rule.</summary>
internal sealed class SetCacheKeys(IReadOnlyList<KeyMoveCache> caches)
{
    private readonly (KeyMoveCache[] Sets, string[] InPlace, string[] Standard)[] _groups =
        [.. caches.Where(cache => cache.Kind == KeyMoveKind.Set).GroupBy(cache => cache.Group, StringComparer.Ordinal).Select(group => (group.ToArray(), Patterns(group, MoveSide.InPlace), Patterns(group, MoveSide.Standard)))];

    /// <summary>What a scan for the sets of a group reads on one side: the patterns of all its set caches, each of which is then asked about each key found.</summary>
    public static string[] Patterns(IEnumerable<KeyMoveCache> sets, MoveSide side) =>
        [.. sets.Select(cache => cache.PatternOf(side)).Distinct(StringComparer.Ordinal)];

    /// <summary>Whether the set cache takes the key as its own on one side; a key map or predicate that throws throws here too.</summary>
    public static bool Owns(KeyMoveCache cache, MoveSide side, string key) =>
        cache.Parse(side, key) is not null && (side == MoveSide.Standard ? cache.OwnsStandard : cache.OwnsInPlace)?.Invoke(key) != false;

    /// <summary>Whether a drain of any group, of either side, would take the key for a set of its own, or may: a key map that fails on a key of its own pattern counts.</summary>
    public bool Claims(string key) => ClaimantsOf(key).Any();

    /// <summary>The group of the set cache that owns the key on the destination of an instance move, or null when no set cache does, or when another cache of any type or group claims the name too or may. The set client writes the router's key on both servers, so the in-place map tells whose it is.</summary>
    public string? DestinationGroupOf(IGroupKeySpace space, string key) =>
        ClaimantsOf(key).Take(2).ToArray() is [var only] && GlobPatterns.Matches(only.InPlacePattern, key) && OwnsOr(only, MoveSide.InPlace, key, whenItFails: false) && space.ClaimantsOf(key).Count == 0 ? only.Group : null;

    private static bool OwnsOr(KeyMoveCache cache, MoveSide side, string key, bool whenItFails)
    {
        try
        {
            return Owns(cache, side, key);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return whenItFails;
        }
    }

    // A key map that fails on a key of its own pattern leaves the question open, and an open question is a claim. Outside its pattern it is only asked because another set of the group matches there.
    private IEnumerable<KeyMoveCache> ClaimantsOf(string key) =>
        _groups.SelectMany(group =>
        {
            var inPlace = Array.Exists(group.InPlace, pattern => GlobPatterns.Matches(pattern, key));
            var standard = Array.Exists(group.Standard, pattern => GlobPatterns.Matches(pattern, key));
            return group.Sets.Where(cache => (inPlace && OwnsOr(cache, MoveSide.InPlace, key, whenItFails: GlobPatterns.Matches(cache.InPlacePattern, key))) || (standard && OwnsOr(cache, MoveSide.Standard, key, whenItFails: GlobPatterns.Matches(cache.StandardPattern, key))));
        });
}
