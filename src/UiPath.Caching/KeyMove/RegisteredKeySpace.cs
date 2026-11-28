using System.Collections.Concurrent;

namespace UiPath.Caching.KeyMove;

/// <summary>The registered scan patterns, ownership predicates and caller key mappings.</summary>
/// <remarks>Ownership is judged across all registrations. A key claimed by two caches is ambiguous and never moved.</remarks>
internal sealed class RegisteredKeySpace(IReadOnlyList<KeyMoveCache> caches, string libraryPrefix, Action<KeyMoveAlert>? alert = null, IReadOnlyList<string>? excluded = null, IReadOnlyDictionary<string, TimeSpan>? groupMinTtl = null) : IGroupKeySpace
{
    internal const string UnownedKey = "unowned_source_key";
    internal const string UnparseableNativeKey = "unparseable_native_key";
    internal const string UnversionedNativeKey = "unversioned_native_key";

    private readonly ConcurrentDictionary<string, byte> _alerted = new(StringComparer.Ordinal);
    private readonly IGrouping<object?, KeyMoveCache>[] _formats = [.. caches.GroupBy(c => c.NativeBinding?.Identity)];

    public IReadOnlyList<string> Patterns(string group, MoveSide side) =>
        [.. caches.Where(c => c.Group == group).Select(c => c.PatternOf(side)).Distinct(StringComparer.Ordinal)];

    public IReadOnlyList<string> CacheIds(string group) => [.. caches.Where(c => c.Group == group).Select(c => c.Name)];

    public IReadOnlyList<string> PatternsOf(string group, string cacheId, MoveSide side) =>
        [.. caches.Where(c => c.Group == group && c.Name == cacheId).Select(c => c.PatternOf(side)).Distinct(StringComparer.Ordinal)];

    public IReadOnlyList<string> AdditionalBlockerPatterns(string group, MoveSide source, IReadOnlyList<string> cacheIds, MoveSide scanSide)
    {
        var versioned = caches.Where(c => c.HasNativeParts && c.Group == group && cacheIds.Contains(c.Name));
        return source == scanSide
            ? [.. versioned.Select(c => c.NativeBinding?.UnversionedPrefix).OfType<string>().Select(p => MasterScanner.EscapeGlob(p) + "*").Distinct(StringComparer.Ordinal)]
            : [.. versioned.Select(c => c.PatternOf(scanSide)).Distinct(StringComparer.Ordinal)];
    }

    public IReadOnlyList<string> OwnersOf(string group, MoveSide side, string key, KeyMoveKind? kind = null) =>
        Names(FindMatches(group, side, key, kind).Owners);

    public KeyInspection Inspect(string group, MoveSide side, string key, KeyMoveKind? kind = null, bool includeUnversionedNative = false)
    {
        var matches = FindMatches(group, side, key, kind, includeUnversionedNative);
        return new KeyInspection(Names(matches.Owners), matches.Blockers, matches.Owners is [var owner] ? ttl => Map(group, side, key, owner, ttl) : null);
    }

    public bool IsMovable(string group, MoveSide side, string cacheId, string key, TimeSpan? timeToLive)
    {
        var inspection = Inspect(group, side, key, KindOf(group, cacheId));
        return inspection.Owners is [var owner] && owner == cacheId && inspection.Map(timeToLive).Movable;
    }

    public bool HasValidDestination(string group, MoveSide side, string cacheId, string key)
    {
        var inspection = Inspect(group, side, key, KindOf(group, cacheId));
        return inspection.Owners is not [var owner] || owner != cacheId || inspection.Map().Valid;
    }

    public bool HoldsHashes(string group, MoveSide side, string pattern) =>
        caches.Any(c => c.Group == group && c.PatternOf(side) == pattern && c.Kind == KeyMoveKind.Hash);

    public bool HoldsStrings(string group, MoveSide side, string pattern) =>
        !caches.Any(c => c.Group == group && c.PatternOf(side) == pattern) || caches.Any(c => c.Group == group && c.PatternOf(side) == pattern && c.Kind != KeyMoveKind.Hash);

    public TimeSpan? MaxSourceTtl(string group, string cacheId) => caches.FirstOrDefault(c => c.Group == group && c.Name == cacheId)?.MaxSourceTtl;

    public TimeSpan MoveMinTtl(string group, string cacheId) =>
        caches.FirstOrDefault(c => c.Group == group && c.Name == cacheId)?.MoveMinTtl
        ?? (groupMinTtl is not null && groupMinTtl.TryGetValue(group, out var own) ? own : IGroupKeySpace.DefaultMoveMinTtl);

    public KeyMoveKind KindOf(string group, string cacheId) => caches.FirstOrDefault(c => c.Group == group && c.Name == cacheId)?.Kind ?? KeyMoveKind.String;

    private static string[] Names(List<Claim> matches) => [.. matches.Select(c => c.Cache.Name).Order(StringComparer.Ordinal)];

    private static (string? Caller, object? Parts) Read(NativeKeyBinding? binding, string key)
    {
        try
        {
            return binding?.Parse(key) ?? default;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return default;
        }
    }

    private static Match TryMatch(KeyMoveCache cache, MoveSide side, string key, (string? Caller, object? Parts) parsed, bool underLibrary, bool includeUnversionedNative)
    {
        try
        {
            return side == MoveSide.Native && cache.NativeBinding is { } binding
                ? MatchNative(cache, binding, key, parsed, includeUnversionedNative)
                : MatchUnbound(cache, side, key, underLibrary);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return GlobPatterns.Matches(cache.PatternOf(side), key) ? new Match(Blocker: UnownedKey) : default;
        }
    }

    private static Match MatchNative(KeyMoveCache cache, NativeKeyBinding binding, string key, (string? Caller, object? Parts) parsed, bool includeUnversionedNative)
    {
        if (parsed is not ({ } caller, { } parts))
        {
            return UnreadableNative(binding, key, includeUnversionedNative);
        }

        if (Equals(binding.Parts, parts))
        {
            if (cache.OwnsNative?.Invoke(key) != false)
            {
                return new Match(new Claim(cache, caller, Parsed: true));
            }

            return new Match(Blocker: cache.HasNativeParts ? UnownedKey : null);
        }

        // Only another version of this very layout vetoes other claims: a key that differs in any other part belongs to a sibling cache, and the cache's predicate must accept the caller in its own layout.
        var foreignVersion = binding.IsOtherVersion(parts)
            && (cache.OwnsNative is null || cache.OwnsNative(cache.FormatNative(caller)));
        return new Match(Blocker: UnownedKey, ForeignVersion: foreignVersion);
    }

    private static Match UnreadableNative(NativeKeyBinding binding, string key, bool includeUnversionedNative)
    {
        if (binding.IsInKeyspace(key))
        {
            return new Match(Blocker: UnparseableNativeKey);
        }

        return includeUnversionedNative && binding.UnversionedPrefix is { } prefix && key.StartsWith(prefix, StringComparison.Ordinal)
            ? new Match(Blocker: UnversionedNativeKey)
            : default;
    }

    private static Match MatchUnbound(KeyMoveCache cache, MoveSide side, string key, bool underLibrary)
    {
        var owns = side == MoveSide.Native ? cache.OwnsNative : cache.OwnsInPlace;
        if (underLibrary && owns is null)
        {
            return UnownedLegacy(cache, side, key);
        }

        if (owns is not null && !owns(key))
        {
            return UnownedLegacy(cache, side, key);
        }

        if (!cache.HasNativeParts && owns is not null)
        {
            return new Match(new Claim(cache, null, Parsed: false));
        }

        var caller = cache.Parse(side, key);
        if (caller is null || (cache.HasNativeParts && cache.Format(side, caller) != key))
        {
            return UnownedLegacy(cache, side, key);
        }

        return new Match(new Claim(cache, caller, Parsed: true));
    }

    private static Match UnownedLegacy(KeyMoveCache cache, MoveSide side, string key) =>
        side == MoveSide.Legacy && cache.HasNativeParts && GlobPatterns.Matches(cache.InPlacePattern, key)
            ? new Match(Blocker: UnownedKey)
            : default;

    private static void CollectMatches(Matches matches, string group, MoveSide side, string key, KeyMoveKind? kind, bool underLibrary, bool includeUnversionedNative, IGrouping<object?, KeyMoveCache> format)
    {
        var parsed = side == MoveSide.Native ? Read(format.First().NativeBinding, key) : default;
        foreach (var cache in format)
        {
            var sameKind = kind is null || cache.Kind == kind;
            if (sameKind || parsed.Parts is not null)
            {
                var match = TryMatch(cache, side, key, parsed, underLibrary, includeUnversionedNative);
                matches.Add(group, cache, match, sameKind);
            }
        }
    }

    private static bool RoundTrips(KeyMoveCache cache, MoveSide side, string key, string? caller)
    {
        try
        {
            return caller is not null && cache.Format(side, caller) == key;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return false;
        }
    }

    private Matches FindMatches(string group, MoveSide side, string key, KeyMoveKind? kind, bool includeUnversionedNative = false)
    {
        var matches = new Matches();
        if (!IsInKeySpace(side, key))
        {
            return matches;
        }

        var underLibrary = side == MoveSide.Legacy && key.StartsWith(libraryPrefix, StringComparison.Ordinal);
        foreach (var format in _formats)
        {
            CollectMatches(matches, group, side, key, kind, underLibrary, includeUnversionedNative, format);
        }

        matches.Resolve(group);
        return matches;
    }

    private KeyMapping Map(string group, MoveSide side, string key, Claim owner, TimeSpan? timeToLive)
    {
        var cache = owner.Cache;
        try
        {
            var caller = owner.CallerFor(side, key);
            var roundTrips = (side == MoveSide.Legacy && cache.HasNativeParts) || RoundTrips(cache, side, key, caller);
            var valid = (!cache.HasNativeParts || roundTrips) && DestinationIsOwned(group, side, key, cache, caller);
            var shortLived = side == MoveSide.Legacy && !cache.NoOrigin && timeToLive is { } life && life < MoveMinTtl(group, cache.Name);
            return new KeyMapping(caller, valid, roundTrips && valid && !shortLived);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return default;
        }
    }

    private bool DestinationIsOwned(string group, MoveSide side, string key, KeyMoveCache cache, string? caller)
    {
        if (caller is null)
        {
            return !cache.HasNativeParts;
        }

        var other = side == MoveSide.Legacy ? MoveSide.Native : MoveSide.Legacy;
        var owned = false;
        try
        {
            var destination = cache.Format(other, caller);
            owned = destination is not null
                && FindMatches(group, other, destination, null).Owners is [var landing]
                && landing.Cache.Name == cache.Name
                && landing.CallerFor(other, destination) is { } landed
                && cache.Format(other, landed) == destination;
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

    private readonly record struct Match(Claim? Owner = null, string? Blocker = null, bool ForeignVersion = false);

    private readonly record struct Claim(KeyMoveCache Cache, string? Caller, bool Parsed)
    {
        public string? CallerFor(MoveSide side, string key) => Parsed ? Caller : Cache.Parse(side, key);
    }

    private sealed class Matches
    {
        private bool _foreignVersion;

        public List<Claim> Owners { get; } = [];

        public List<KeyBlocker> Blockers { get; } = [];

        public void Add(string group, KeyMoveCache cache, Match match, bool sameKind)
        {
            _foreignVersion |= match.ForeignVersion;
            if (!sameKind)
            {
                return;
            }

            if (match.Owner is { } owner)
            {
                Owners.Add(owner);
            }
            else if (match.Blocker is { } code && cache.Group == group)
            {
                Blockers.Add(new KeyBlocker(cache.Name, code));
            }
        }

        public void Resolve(string group)
        {
            if (_foreignVersion)
            {
                Blockers.AddRange(Owners.Where(owner => owner.Cache.Group == group).Select(owner => new KeyBlocker(owner.Cache.Name, UnownedKey)));
                Owners.Clear();
            }
            else if (Owners.Count != 0)
            {
                Blockers.Clear();
            }
        }
    }
}
