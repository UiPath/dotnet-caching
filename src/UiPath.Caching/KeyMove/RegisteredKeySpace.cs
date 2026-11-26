using System.Collections.Concurrent;

namespace UiPath.Caching.KeyMove;

/// <summary>The key space of the registered caches: scan patterns, the per-cache ownership predicate and the round-trip guard of the key map.</summary>
/// <remarks>Ownership is judged across every registration, whatever the group, so a key two caches accept is reported as such and never resolved; keys of the move itself are never owned.</remarks>
/// <param name="libraryPrefix">The application's namespace in native keys, and the prefix of every key of the move.</param>
/// <param name="excluded">Glob patterns of the keyspaces of caches the app uses directly; a key that matches one is nobody's, whatever a delegate says.</param>
/// <param name="alert">Told once for each cache whose mapping lands outside its own namespace, until the mapping is valid again.</param>
/// <param name="groupMinTtl">The minimum remaining life the mover moves, by group; a group not named takes <see cref="IGroupKeySpace.DefaultMoveMinTtl"/>.</param>
internal sealed class RegisteredKeySpace(IReadOnlyList<KeyMoveCache> caches, string libraryPrefix, Action<KeyMoveAlert>? alert = null, IReadOnlyList<string>? excluded = null, IReadOnlyDictionary<string, TimeSpan>? groupMinTtl = null) : IGroupKeySpace
{
    private readonly ConcurrentDictionary<string, byte> _alerted = new(StringComparer.Ordinal);

    public IReadOnlyList<string> Patterns(string group, MoveSide side) =>
        [.. caches.Where(c => c.Group == group).Select(c => c.PatternOf(side)).Distinct(StringComparer.Ordinal)];

    public IReadOnlyList<string> PatternsOf(string group, string cacheId, MoveSide side) =>
        [.. caches.Where(c => c.Group == group && c.Name == cacheId).Select(c => c.PatternOf(side)).Distinct(StringComparer.Ordinal)];

    public IReadOnlyList<string> OwnersOf(string group, MoveSide side, string key, KeyMoveKind? kind = null) =>
        Names(InspectCaches(group, side, key, kind).Owners);

    public (IReadOnlyList<string> Owners, IReadOnlyList<string> Blockers) Inspect(string group, MoveSide side, string key, KeyMoveKind? kind = null)
    {
        var (owners, blockers) = InspectCaches(group, side, key, kind);
        return (Names(owners), Names(blockers));
    }

    public bool IsMovable(string group, MoveSide side, string cacheId, string key, TimeSpan? timeToLive) =>
        InspectCaches(group, side, key, KindOf(group, cacheId)).Owners is [{ } only] && only.Name == cacheId && RoundTrips(only, side, key) && !IsShort(group, only, side, timeToLive) && DestinationIsOwned(group, only, side, key);

    public bool HasValidDestination(string group, MoveSide side, string cacheId, string key) =>
        InspectCaches(group, side, key, KindOf(group, cacheId)).Owners is not [{ } only] || only.Name != cacheId || MappingIsValid(group, only, side, key);

    public bool HoldsHashes(string group, MoveSide side, string pattern) =>
        caches.Any(c => c.Group == group && c.PatternOf(side) == pattern && c.Kind == KeyMoveKind.Hash);

    public bool HoldsStrings(string group, MoveSide side, string pattern) =>
        !caches.Any(c => c.Group == group && c.PatternOf(side) == pattern) || caches.Any(c => c.Group == group && c.PatternOf(side) == pattern && c.Kind != KeyMoveKind.Hash);

    public string? CallerKeyOf(string group, MoveSide side, string cacheId, string key)
    {
        try
        {
            var cache = caches.FirstOrDefault(c => c.Group == group && c.Name == cacheId);
            return side == MoveSide.Legacy ? cache?.ParseInPlace(key) : cache?.ParseNative(key);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return null;
        }
    }

    public TimeSpan? MaxSourceTtl(string group, string cacheId) => caches.FirstOrDefault(c => c.Group == group && c.Name == cacheId)?.MaxSourceTtl;

    public TimeSpan MoveMinTtl(string group, string cacheId) =>
        caches.FirstOrDefault(c => c.Group == group && c.Name == cacheId)?.MoveMinTtl
        ?? (groupMinTtl is not null && groupMinTtl.TryGetValue(group, out var own) ? own : IGroupKeySpace.DefaultMoveMinTtl);

    public KeyMoveKind KindOf(string group, string cacheId) => caches.FirstOrDefault(c => c.Group == group && c.Name == cacheId)?.Kind ?? KeyMoveKind.String;

    private static string[] Names(IEnumerable<KeyMoveCache> matches) => [.. matches.Select(c => c.Name).Order(StringComparer.Ordinal)];

    private static (bool Owned, bool Foreign, bool Failed) TryMatch(KeyMoveCache cache, MoveSide side, string key, bool underLibrary)
    {
        try
        {
            var (owned, foreign) = Match(cache, side, key, underLibrary);
            return (owned, foreign, false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return (false, false, GlobPatterns.Matches(cache.PatternOf(side), key));
        }
    }

    private static (bool Owned, bool Foreign) Match(KeyMoveCache cache, MoveSide side, string key, bool underLibrary)
    {
        if (side != MoveSide.Native || cache.ReadNative is not { } read)
        {
            return ((!underLibrary || cache.OwnsInPlace is not null) && cache.Owns(side, key)
                && (side != MoveSide.Legacy || !cache.HasNativeParts || cache.RoundTrips(side, key)), false);
        }

        return MatchNative(cache, key, read(key));
    }

    private static (bool Owned, bool Foreign) MatchNative(KeyMoveCache cache, string key, (string? Caller, bool Foreign) parsed)
    {
        var (caller, foreign) = parsed;
        if (foreign)
        {
            // Evaluate the cache's predicate with its current parts to distinguish disjoint caller keys.
            return (false, caller is not null && GlobPatterns.Matches(cache.NativePattern, key)
                && (cache.OwnsNative is null || cache.OwnsNative(cache.FormatNative(caller))));
        }

        var owns = cache.OwnsNative?.Invoke(key) ?? caller is not null;
        return (owns && (!cache.HasNativeParts || caller is not null), false);
    }

    private static bool RoundTrips(KeyMoveCache cache, MoveSide side, string key)
    {
        try
        {
            return cache.RoundTrips(side, key);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return false;
        }
    }

    private bool MappingIsValid(string group, KeyMoveCache cache, MoveSide side, string key) =>
        cache.HasNativeParts
            ? RoundTrips(cache, side, key) && DestinationIsOwned(group, cache, side, key)
            : DestinationIsOwned(group, cache, side, key, allowMissingCaller: true);

    // A short-lived key can wait for read-through only if the cache has an origin.
    private bool IsShort(string group, KeyMoveCache cache, MoveSide side, TimeSpan? timeToLive) =>
        side == MoveSide.Legacy && !cache.NoOrigin && timeToLive is { } life && life < MoveMinTtl(group, cache.Name);

    // The key the move would write, checked as it is made: a function cannot be proved for every key at build time. It must be a key of the same cache, in its own namespace, that reads back as the same caller key.
    private bool DestinationIsOwned(string group, KeyMoveCache cache, MoveSide side, string key, bool allowMissingCaller = false)
    {
        var owned = false;
        try
        {
            var caller = side == MoveSide.Legacy ? cache.ParseInPlace(key) : cache.ParseNative(key);
            if (caller is null)
            {
                return allowMissingCaller;
            }

            var destination = side == MoveSide.Legacy ? cache.FormatNative(caller) : cache.FormatInPlace(caller);
            var other = side == MoveSide.Legacy ? MoveSide.Native : MoveSide.Legacy;
            owned = destination is not null
                && !ReservedKeys.IsReserved(libraryPrefix, destination)
                && InspectCaches(group, other, destination).Owners is [{ } landing]
                && landing.Name == cache.Name
                && (other == MoveSide.Native ? cache.ParseNative(destination) : cache.ParseInPlace(destination)) == caller;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            owned = false;
        }

        if (owned)
        {
            _alerted.TryRemove(cache.Name, out _);
        }
        else if (_alerted.TryAdd(cache.Name, 0))
        {
            alert?.Invoke(new KeyMoveAlert(group, "unmovable_destination", $"{cache.Name}: {key} maps outside its own namespace, onto a reserved key, or onto a key that does not read back"));
        }

        return owned;
    }

    private bool IsExcluded(string key) => excluded is { Count: > 0 } && excluded.Any(pattern => GlobPatterns.Matches(pattern, key));

    private bool IsInKeySpace(MoveSide side, string key) =>
        !ReservedKeys.IsReserved(libraryPrefix, key) && !IsExcluded(key)
        && (side != MoveSide.Native || key.StartsWith(libraryPrefix, StringComparison.Ordinal));

    private (List<KeyMoveCache> Owners, List<KeyMoveCache> Blockers) InspectCaches(string group, MoveSide side, string key, KeyMoveKind? kind = null)
    {
        if (!IsInKeySpace(side, key))
        {
            return ([], []);
        }

        var owners = new List<KeyMoveCache>();
        var blockers = new List<KeyMoveCache>();
        var ownershipBlocked = false;
        var underLibrary = side == MoveSide.Legacy && key.StartsWith(libraryPrefix, StringComparison.Ordinal);
        var candidates = kind is null ? caches : caches.Where(c => c.Kind == kind);
        foreach (var cache in candidates)
        {
            var (owned, foreign, failed) = TryMatch(cache, side, key, underLibrary);
            ownershipBlocked |= foreign || failed;
            if (owned)
            {
                owners.Add(cache);
            }
            else if ((foreign || failed) && cache.Group == group)
            {
                blockers.Add(cache);
            }
        }

        if (ownershipBlocked)
        {
            // Overlapping formats can both parse the same raw key, so a foreign match vetoes a competing claim.
            blockers.AddRange(owners.Where(c => c.Group == group));
            owners.Clear();
        }

        if (side == MoveSide.Legacy && owners.Count == 0)
        {
            blockers.AddRange(candidates.Where(c => c.Group == group && c.HasNativeParts && GlobPatterns.Matches(c.InPlacePattern, key) && !blockers.Contains(c)));
        }

        return (owners, blockers);
    }
}
