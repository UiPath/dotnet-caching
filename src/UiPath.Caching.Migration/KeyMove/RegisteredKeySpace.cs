using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The registered scan patterns, ownership predicates and caller key mappings.</summary>
internal sealed class RegisteredKeySpace(IReadOnlyList<KeyMoveCache> caches, string libraryPrefix, Action<KeyMoveAlert>? alert = null, IReadOnlyList<string>? excluded = null, IReadOnlyDictionary<string, TimeSpan>? groupMinTtl = null, KeyComposer? composer = null, IReadOnlyList<string>? guardedPatterns = null, IReadOnlyDictionary<string, KeyComposer>? kindComposers = null, IReadOnlyList<KeyMoveCache>? sets = null) : IGroupKeySpace
{
    internal const string UnownedKey = "unowned_source_key";
    internal const string UnparseableStandardKey = "unparseable_standard_key";
    internal const string UnversionedStandardKey = "unversioned_standard_key";
    internal const string UnconfirmedVersion = "version_unconfirmed";
    internal const string MissingVersionAnchor = "version_anchor_missing";

    private readonly ConcurrentDictionary<string, byte> _alerted = new(StringComparer.Ordinal);
    private readonly IGrouping<object?, KeyMoveCache>[] _formats = [.. caches.GroupBy(c => c.StandardBinding?.Identity)];
    private volatile Func<string, IReadOnlyList<string>?>? _versionsOf;
    private volatile Func<string, string, string?>? _memberOf;
    private volatile Func<string, string, bool>? _hasAnchor;
    private volatile Func<string, CancellationToken, Task<VersionEvidence?>>? _readEvidence;
    private VersionEvidence? _evidence;
    private bool _confirmedDead;

    private enum Liveness
    {
        Unknown,
        Live,
        Dead,
        MissingAnchor,
    }

    /// <summary>Takes each cache's durable version set as the node last read it, so another live version's keys are owned and a dead version's keys are set apart; before it, or before a set is read, they block as an unowned key.</summary>
    public void UseVersions(Func<string, IReadOnlyList<string>?> versionsOf, Func<string, string, string?>? memberOf = null, Func<string, string, bool>? hasAnchor = null, Func<string, CancellationToken, Task<VersionEvidence?>>? readEvidence = null)
    {
        _memberOf = memberOf;
        _hasAnchor = hasAnchor;
        _readEvidence = readEvidence;
        _versionsOf = versionsOf;
    }

    public bool ChecksVersions(string group) => _readEvidence is not null && caches.Any(cache => cache.Group == group && cache.Version is not null);

    public Task<VersionEvidence?> ReadVersionEvidenceAsync(string group, CancellationToken cancellationToken) =>
        _readEvidence?.Invoke(group, cancellationToken) ?? Task.FromResult<VersionEvidence?>(null);

    public IGroupKeySpace WithVersionEvidence(VersionEvidence evidence, bool confirmDead = false)
    {
        var space = (RegisteredKeySpace)MemberwiseClone();
        space._evidence = evidence;
        space._confirmedDead = confirmDead;
        return space;
    }

    public bool HasMissingAnchor(string cacheId) => _evidence?.Of(cacheId)?.MissingAnchor == true;

    public IReadOnlyList<string> Patterns(string group, MoveSide side) =>
        [.. caches.Where(c => c.Group == group).Select(c => c.PatternOf(side)).Distinct(StringComparer.Ordinal)];

    public IReadOnlyList<string> CacheIds(string group) => [.. caches.Where(c => c.Group == group).Select(c => c.Name)];

    public IReadOnlyList<string> PatternsOf(string group, string cacheId, MoveSide side) =>
        [.. caches.Where(c => c.Group == group && c.Name == cacheId).Select(c => c.PatternOf(side)).Distinct(StringComparer.Ordinal)];

    public IReadOnlyList<string> AdditionalBlockerPatterns(string group, MoveSide source, IReadOnlyList<string> cacheIds, MoveSide scanSide)
    {
        var versioned = caches.Where(c => c.HasStandardParts && c.Group == group && cacheIds.Contains(c.Name));
        return source == scanSide
            ? [.. versioned.Select(c => c.StandardBinding?.UnversionedPrefix).OfType<string>().Select(p => KeyComposer.EscapeGlob(p) + "*").Distinct(StringComparer.Ordinal)]
            : [.. versioned.Select(c => c.PatternOf(scanSide)).Distinct(StringComparer.Ordinal)];
    }

    public IReadOnlyList<string> OwnersOf(string group, MoveSide side, string key, KeyMoveKind? kind = null) =>
        Names(FindMatches(group, side, key, kind).Owners);

    public IReadOnlyList<string> ClaimantsOf(string standardKey)
    {
        if (!IsInKeySpace(MoveSide.Standard, standardKey))
        {
            return [];
        }

        var claimants = new List<string>();
        foreach (var format in _formats)
        {
            // A format that fails says nothing about the key, so each cache whose scan covers the key may own it.
            var parsed = Read(format.First().StandardBinding, standardKey, out var failed);
            claimants.AddRange(format.Where(cache => (failed && GlobPatterns.Matches(cache.StandardPattern, standardKey))
                || TryMatch(cache, MoveSide.Standard, standardKey, parsed, underLibrary: false, includeUnversionedStandard: true).MayOwn).Select(cache => cache.Name));
        }

        return claimants;
    }

    public KeyInspection Inspect(string group, MoveSide side, string key, KeyMoveKind? kind = null, bool includeUnversionedStandard = false)
    {
        var matches = FindMatches(group, side, key, kind, includeUnversionedStandard);
        if (matches.Owners is not [var owner])
        {
            return new KeyInspection(Names(matches.Owners), matches.Blockers, DeadVersionOf: matches.DeadOf, ObsoleteStandardOf: matches.ObsoleteOf);
        }

        Func<CancellationToken, ValueTask<long?>>? readPayloadBytes = null;
        if (side == MoveSide.InPlace && owner.Cache.ReadSourcePayloadBytes is { } read)
        {
            readPayloadBytes = token => owner.CallerFor(side, key) is { } caller ? read(caller, token) : ValueTask.FromResult<long?>(null);
        }

        return new KeyInspection(Names(matches.Owners), matches.Blockers, ttl => Map(group, side, key, owner, ttl), owner.Version)
        {
            ReadPayloadBytes = readPayloadBytes,
        };
    }

    public KeyInspection InspectForSweep(string group, string key)
    {
        if (!IsInKeySpace(MoveSide.InPlace, key))
        {
            return new KeyInspection([], []);
        }

        var underLibrary = UnderLibrary(key);
        var owners = caches.Select(cache => SweepOwner(cache, key, underLibrary)).OfType<Claim>().ToArray();
        if (owners is not [var owner] || owner.Cache.Group != group)
        {
            return new KeyInspection(owners.Length > 1 ? [.. owners.Select(o => o.Cache.Name)] : [], []);
        }

        // A source predicate can overlap a standard key, including a different cache's standard key.
        if (RoundTrips(owner.Cache, MoveSide.Standard, key, owner.Caller, owner.Version) || IsStandardKey(key))
        {
            return new KeyInspection([], []);
        }

        return new KeyInspection([owner.Cache.Name], [], _ =>
        {
            var maps = RoundTrips(owner.Cache, MoveSide.InPlace, key, owner.Caller, owner.Version);
            return new KeyMapping(owner.Caller, maps, maps);
        });
    }

    public IReadOnlyList<string> InPlaceOwnersOf(string key, IReadOnlyList<string> standardOwners)
    {
        // A set is no part of this key space, so its registration is asked directly, on either side, and a map that throws counts as a claim.
        var claimants = (sets ?? []).Where(set => InstanceKeyRegistration.ClaimedBySet([set], key)).Select(set => set.Name).ToList();
        if (IsInKeySpace(MoveSide.InPlace, key))
        {
            var underLibrary = UnderLibrary(key);
            // Every cache claims a key its router reads and writes in place, whatever its predicate says and wherever the key sits, the cache that owns the standard key too: its in-place keys can sit inside a standard pattern, its own or another's.
            // A cache that does not own the standard key claims it by its predicate or its parser as well.
            claimants.AddRange(caches
                .Where(c => WritesInPlace(c, key) || (!standardOwners.Contains(c.Name, StringComparer.Ordinal) && SweepOwner(c, key, underLibrary) is not null))
                .Select(c => c.Name));
        }

        return [.. claimants.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal)];
    }

    public bool IsMovable(string group, MoveSide side, string cacheId, string key, TimeSpan? timeToLive)
    {
        var inspection = Inspect(group, side, key, KindOf(group, cacheId, side));
        return inspection.Owners is [var owner] && owner == cacheId && inspection.Map(timeToLive).Movable;
    }

    public bool HasValidDestination(string group, MoveSide side, string cacheId, string key)
    {
        var inspection = Inspect(group, side, key, KindOf(group, cacheId, side));
        return inspection.Owners is not [var owner] || owner != cacheId || inspection.Map().Valid;
    }

    public bool HoldsHashes(string group, MoveSide side, string pattern) =>
        caches.Any(c => c.Group == group && c.PatternOf(side) == pattern && c.KindOf(side) == KeyMoveKind.Hash);

    public bool HoldsStrings(string group, MoveSide side, string pattern) =>
        !caches.Any(c => c.Group == group && c.PatternOf(side) == pattern) || caches.Any(c => c.Group == group && c.PatternOf(side) == pattern && c.KindOf(side) != KeyMoveKind.Hash);

    public TimeSpan? MaxSourceTtl(string group, string cacheId) => caches.FirstOrDefault(c => c.Group == group && c.Name == cacheId)?.MaxSourceTtl;

    public TimeSpan MoveMinTtl(string group, string cacheId) =>
        caches.FirstOrDefault(c => c.Group == group && c.Name == cacheId)?.MoveMinTtl
        ?? (groupMinTtl is not null && groupMinTtl.TryGetValue(group, out var own) ? own : IGroupKeySpace.DefaultMoveMinTtl);

    public KeyMoveKind KindOf(string group, string cacheId) => caches.FirstOrDefault(c => c.Group == group && c.Name == cacheId)?.Kind ?? KeyMoveKind.String;

    public KeyMoveKind KindOf(string group, string cacheId, MoveSide side) =>
        caches.FirstOrDefault(c => c.Group == group && c.Name == cacheId)?.KindOf(side) ?? KeyMoveKind.String;

    private static string[] Names(List<Claim> matches) => [.. matches.Select(c => c.Cache.Name).Order(StringComparer.Ordinal)];

    private static (string? Caller, object? Parts) Read(StandardKeyBinding? binding, string key) => Read(binding, key, out _);

    private static (string? Caller, object? Parts) Read(StandardKeyBinding? binding, string key, out bool failed)
    {
        failed = false;
        try
        {
            return binding?.Parse(key) ?? default;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            failed = true;
            return default;
        }
    }

    private static Match UnreadableStandard(StandardKeyBinding binding, string key, bool includeUnversionedStandard)
    {
        if (binding.IsInKeyspace(key))
        {
            return new Match(Blocker: UnparseableStandardKey);
        }

        return includeUnversionedStandard && binding.UnversionedPrefix is { } prefix && key.StartsWith(prefix, StringComparison.Ordinal)
            ? new Match(Blocker: UnversionedStandardKey)
            : default;
    }

    private static Match UnownedInPlace(KeyMoveCache cache, MoveSide side, string key) =>
        side == MoveSide.InPlace && cache.HasStandardParts && GlobPatterns.Matches(cache.InPlacePattern, key)
            ? new Match(Blocker: UnownedKey)
            : default;

    private static bool RoundTrips(KeyMoveCache cache, MoveSide side, string key, string? caller, string? version)
    {
        try
        {
            return caller is not null && cache.Format(side, caller, version) == key;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return false;
        }
    }

    // The key is one the cache's router reads and writes in place: it is inside the cache's in-place pattern, the cache's parser reads it, and its formatter gives the very same key back,
    // for the version this node writes or for the version the key carries, so a key another live version wrote is found as well. The ownership predicate and the library prefix are not asked.
    // A map that fails on a key inside the cache's own in-place pattern leaves the question open, and an open question is a claim.
    private static bool WritesInPlace(KeyMoveCache cache, string key)
    {
        if (!GlobPatterns.Matches(cache.InPlacePattern, key))
        {
            return false;
        }

        try
        {
            return cache.ParseInPlace(key) is { } caller
                && (cache.Format(MoveSide.InPlace, caller) == key || (cache.InPlaceVersionOf?.Invoke(key) is { } version && cache.Format(MoveSide.InPlace, caller, version) == key));
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return true;
        }
    }

    private static Claim? SweepOwner(KeyMoveCache cache, string key, bool underLibrary)
    {
        try
        {
            if (cache.OwnsInPlace is { } owns)
            {
                return owns(key) ? new Claim(cache, ReadInPlace(cache, key), Parsed: true) : null;
            }

            var caller = underLibrary ? null : ReadInPlace(cache, key);
            return caller is null ? null : new Claim(cache, caller, Parsed: true);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return null;
        }
    }

    private static string? ReadInPlace(KeyMoveCache cache, string key)
    {
        try
        {
            return cache.ParseInPlace(key);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return null;
        }
    }

    private Match TryMatch(KeyMoveCache cache, MoveSide side, string key, (string? Caller, object? Parts) parsed, bool underLibrary, bool includeUnversionedStandard)
    {
        try
        {
            if (side == MoveSide.Standard && !OwnedByItsOwnLayout(cache, key))
            {
                return default;
            }

            return side == MoveSide.Standard && cache.StandardBinding is { } binding
                ? MatchStandard(cache, binding, key, parsed, includeUnversionedStandard)
                : MatchUnbound(cache, side, key, underLibrary);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return GlobPatterns.Matches(cache.PatternOf(side), key) ? new Match(Blocker: UnownedKey, Failed: true) : default;
        }
    }

    private Match MatchStandard(KeyMoveCache cache, StandardKeyBinding binding, string key, (string? Caller, object? Parts) parsed, bool includeUnversionedStandard)
    {
        if (parsed is not ({ } caller, { } parts))
        {
            return UnreadableStandard(binding, key, includeUnversionedStandard);
        }

        if (Equals(binding.CurrentParts?.Invoke() ?? binding.Parts, parts))
        {
            if (cache.OwnsStandard?.Invoke(key) != false)
            {
                return new Match(new Claim(cache, caller, Parsed: true));
            }

            return new Match(Blocker: cache.HasStandardParts ? UnownedKey : null);
        }

        // Only another version of this very layout vetoes other claims: a key that differs in any other part belongs to a sibling cache, and the cache's predicate must accept the caller in its own layout.
        var version = binding.OtherVersion(parts);
        var foreignVersion = version is not null
            && (cache.OwnsStandard is null || cache.OwnsStandard(cache.FormatStandard(caller)));
        var unowned = new Match(Blocker: UnownedKey, ForeignVersion: foreignVersion);
        return foreignVersion ? OtherStandardVersion(cache, key, caller, version!, unowned) : unowned;
    }

    private Match OtherStandardVersion(KeyMoveCache cache, string key, string caller, string version, Match unknown)
    {
        var match = OtherVersion(cache, MoveSide.Standard, key, caller, version, unknown);
        // A shared key remains live if a member still uses it after its anchor version leaves the set.
        if (!match.Dead && !match.Obsolete && match.Blocker != UnconfirmedVersion)
        {
            return match;
        }

        var member = _evidence?.Of(cache.Name) is { } evidence ? evidence.LiveMemberOf(version) : _memberOf?.Invoke(cache.Name, version);
        return member is null ? match : OtherVersion(cache, MoveSide.Standard, key, caller, member, unknown);
    }

    private Match MatchUnbound(KeyMoveCache cache, MoveSide side, string key, bool underLibrary)
    {
        var owns = side == MoveSide.Standard ? cache.OwnsStandard : cache.OwnsInPlace;
        if (underLibrary && owns is null)
        {
            return UnownedInPlace(cache, side, key);
        }

        if (owns is not null && !owns(key))
        {
            return UnownedInPlace(cache, side, key);
        }

        if (!cache.HasStandardParts && owns is not null)
        {
            return new Match(new Claim(cache, null, Parsed: false));
        }

        var caller = cache.Parse(side, key);
        if (caller is null)
        {
            return UnownedInPlace(cache, side, key);
        }

        if (cache.HasStandardParts && cache.Format(side, caller) != key)
        {
            return side == MoveSide.InPlace && cache.InPlaceVersionOf?.Invoke(key) is { } version && version != cache.Version
                ? OtherVersion(cache, side, key, caller, version, UnownedInPlace(cache, side, key))
                : UnownedInPlace(cache, side, key);
        }

        return new Match(new Claim(cache, caller, Parsed: true));
    }

    // A key of another version is owned with its version while that version lives and the key is the one its own map gives, set apart as dead otherwise, and stays unowned while the version set is unknown.
    private Match OtherVersion(KeyMoveCache cache, MoveSide side, string key, string caller, string version, Match unknown)
    {
        var liveness = LivenessOf(cache, version);
        if (liveness == Liveness.Unknown)
        {
            return unknown;
        }

        if (liveness == Liveness.MissingAnchor)
        {
            return new Match(Blocker: MissingVersionAnchor, ForeignVersion: true);
        }

        if (liveness == Liveness.Live && cache.Format(side, caller, version) == key)
        {
            return new Match(new Claim(cache, caller, Parsed: true, version));
        }

        // A cached read can only nominate a key for another look, including obsolete names of an anchored version.
        return _confirmedDead
            ? new Match(Dead: liveness == Liveness.Dead, Obsolete: liveness == Liveness.Live, ForeignVersion: true)
            : new Match(Blocker: UnconfirmedVersion, ForeignVersion: true);
    }

    // A version is live while the node's last read of the durable set holds it; a cache with no version set, or a set not read yet, leaves it unknown.
    private Liveness LivenessOf(KeyMoveCache cache, string version)
    {
        if (cache.Version is null)
        {
            return Liveness.Unknown;
        }

        if (version == cache.Version)
        {
            return Liveness.Live;
        }

        if (_evidence?.Of(cache.Name) is { } evidence)
        {
            if (!evidence.IsLive(version))
            {
                return Liveness.Dead;
            }

            return evidence.Anchors.ContainsKey(version) ? Liveness.Live : Liveness.MissingAnchor;
        }

        if (_versionsOf?.Invoke(cache.Name) is not { } live)
        {
            return Liveness.Unknown;
        }

        for (var i = 0; i < live.Count; i++)
        {
            if (live[i] == version)
            {
                return _hasAnchor?.Invoke(cache.Name, version) == false ? Liveness.MissingAnchor : Liveness.Live;
            }
        }

        return Liveness.Dead;
    }

    private void CollectMatches(Matches matches, string group, MoveSide side, string key, KeyMoveKind? kind, bool underLibrary, bool includeUnversionedStandard, IGrouping<object?, KeyMoveCache> format)
    {
        var parsed = side == MoveSide.Standard ? Read(format.First().StandardBinding, key) : default;
        foreach (var cache in format)
        {
            var sameKind = kind is null || cache.KindOf(side) == kind;
            if (sameKind || parsed.Parts is not null)
            {
                var match = TryMatch(cache, side, key, parsed, underLibrary, includeUnversionedStandard);
                matches.Add(group, cache, match, sameKind);
            }
        }
    }

    private Matches FindMatches(string group, MoveSide side, string key, KeyMoveKind? kind, bool includeUnversionedStandard = false)
    {
        var matches = new Matches();
        if (!IsInKeySpace(side, key))
        {
            return matches;
        }

        var underLibrary = side == MoveSide.InPlace && UnderLibrary(key);
        foreach (var format in _formats)
        {
            CollectMatches(matches, group, side, key, kind, underLibrary, includeUnversionedStandard, format);
        }

        matches.Resolve(group);
        return matches;
    }

    private bool IsStandardKey(string key)
    {
        foreach (var format in _formats)
        {
            var parsed = Read(format.First().StandardBinding, key);
            if (format.Any(cache => TryMatch(cache, MoveSide.Standard, key, parsed, underLibrary: false, includeUnversionedStandard: false)
                is { Owner: not null } or { ForeignVersion: true }))
            {
                return true;
            }
        }

        return false;
    }

    private KeyMapping Map(string group, MoveSide side, string key, Claim owner, TimeSpan? timeToLive)
    {
        var cache = owner.Cache;
        try
        {
            var caller = owner.CallerFor(side, key);
            var roundTrips = (side == MoveSide.InPlace && cache.HasStandardParts) || RoundTrips(cache, side, key, caller, owner.Version);
            var valid = (!cache.HasStandardParts || roundTrips) && DestinationIsOwned(group, side, key, cache, caller, owner.Version);
            var shortLived = side == MoveSide.InPlace && !cache.NoOrigin && timeToLive is { } life && life < MoveMinTtl(group, cache.Name);
            return new KeyMapping(caller, valid, roundTrips && valid && !shortLived);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return default;
        }
    }

    private bool DestinationIsOwned(string group, MoveSide side, string key, KeyMoveCache cache, string? caller, string? version)
    {
        if (caller is null)
        {
            return !cache.HasStandardParts;
        }

        var other = side == MoveSide.InPlace ? MoveSide.Standard : MoveSide.InPlace;
        bool owned;
        try
        {
            var destination = cache.Format(other, caller, version);
            owned = destination is not null
                && FindMatches(group, other, destination, null).Owners is [var landing]
                && landing.Cache.Name == cache.Name
                && landing.CallerFor(other, destination) is { } landed
                && cache.Format(other, landed, landing.Version) == destination;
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
        && (side != MoveSide.Standard || OwnedByALayout(key));

    // Each kind of cache keeps the affix its own strategy reports, so a standard key is in the key space when any of those layouts owns it.
    private bool OwnedByALayout(string key) =>
        kindComposers is { Count: > 0 }
            ? kindComposers.Values.Any(layout => layout.OwnsKey(key, layout.DataAffix(libraryPrefix)))
            : composer.OwnsKey(key, composer.DataAffix(libraryPrefix));

    // A cache claims a standard key only inside the affix of its own kind: a formatter that emits another kind's affix lands in that kind's keys, which this cache does not own.
    private bool OwnedByItsOwnLayout(KeyMoveCache cache, string key) =>
        kindComposers is not { Count: > 0 } || !kindComposers.TryGetValue(cache.Name, out var layout) || layout.OwnsKey(key, layout.DataAffix(libraryPrefix));

    // A source key needs a predicate of its own only where it can be one of the library's: under the library prefix, or, when the data keys end with an affix, inside a standard keyspace
    // of a cache the move does not move (a set), whose keys no scan may claim. Every such data key ends with the affix, so the affix alone says nothing.
    private bool UnderLibrary(string key) =>
        composer is { Placement: KeyPlacement.Suffix }
            ? key.StartsWith(libraryPrefix, StringComparison.Ordinal) || caches.Any(cache => GlobPatterns.Matches(cache.PatternOf(MoveSide.Standard), key)) || guardedPatterns?.Any(pattern => GlobPatterns.Matches(pattern, key)) == true
            : composer.OwnsKey(key, libraryPrefix);

    private readonly record struct Match(Claim? Owner = null, string? Blocker = null, bool ForeignVersion = false, bool Dead = false, bool Obsolete = false, bool Failed = false)
    {
        // A key of a sibling in a shared layout blocks as unowned as well, but that says whose it is not.
        public bool MayOwn => Owner is not null || Failed || ForeignVersion || Blocker is UnparseableStandardKey or UnversionedStandardKey;
    }

    private readonly record struct Claim(KeyMoveCache Cache, string? Caller, bool Parsed, string? Version = null)
    {
        public string? CallerFor(MoveSide side, string key) => Parsed ? Caller : Cache.Parse(side, key);
    }

    private sealed class Matches
    {
        private bool _foreignVersion;

        public List<Claim> Owners { get; } = [];

        public List<KeyBlocker> Blockers { get; } = [];

        /// <summary>The cache of the group whose dead version wrote the key, when no cache owns it and nothing blocks.</summary>
        public string? DeadOf { get; private set; }

        public string? ObsoleteOf { get; private set; }

        public void Add(string group, KeyMoveCache cache, Match match, bool sameKind)
        {
            _foreignVersion |= match.ForeignVersion;
            if (!sameKind)
            {
                return;
            }

            if (match.Dead && cache.Group == group)
            {
                DeadOf ??= cache.Name;
            }

            if (match.Obsolete && cache.Group == group)
            {
                ObsoleteOf ??= cache.Name;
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

            if (Blockers.Count != 0)
            {
                DeadOf = null;
                ObsoleteOf = null;
            }
        }
    }
}
