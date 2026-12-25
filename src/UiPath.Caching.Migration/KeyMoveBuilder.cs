using System.Buffers;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Registers the groups and caches of a key move with <c>RouterBuilder.UseKeyMove</c>; every rule is checked when the router is built.</summary>
public sealed class KeyMoveBuilder
{
    private const string VersionPart = "version";

    private static readonly SearchValues<char> GlobCharacters = SearchValues.Create("*?[]\\");
    private static readonly string[] ProbeVersions = ["1", "10", "999999", "v1", "a-b", "x"];

    private readonly List<(string Name, bool Listed)> _groups = [];
    private readonly List<KeyMoveCacheRegistration> _caches = [];
    private readonly List<CacheDefinition> _factoryCaches = [];
    private readonly List<string> _excluded = [];
    private readonly Dictionary<string, TimeSpan> _moveMinTtl = [with(StringComparer.Ordinal)];
    private string? _libraryPrefix;
    private KeyComposer? _composer;
    private Action<KeyMoveAlert>? _alert;

    internal KeyMoveBuilder()
    {
    }

    internal bool SharedSourceFenceAttested { get; private set; }

    /// <summary>A group that is meant to move; <paramref name="listed"/> puts it in this node's <c>KeyMoveGroups</c>, so it has been Init-ed.</summary>
    public KeyMoveBuilder AddGroup(string name, bool listed = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        _groups.Add((name, listed));
        return this;
    }

    /// <summary>A cache of a group, with its traits and key map.</summary>
    public KeyMoveBuilder AddCache(KeyMoveCacheRegistration cache)
    {
        _caches.Add(cache ?? throw new ArgumentNullException(nameof(cache)));
        return this;
    }

    /// <summary>Leaves the keys of a cache the factory builds from <paramref name="definition"/> alone on both sides of an instance move: none is copied, deleted or counted.</summary>
    /// <remarks>The keys start with the application's Redis prefix and the definition's key strategy prefix, plain or hash-tagged. Only an instance move takes it.</remarks>
    public KeyMoveBuilder AddFactoryCache<T>(CacheDefinition<T> definition) => AddFactory(definition);

    /// <inheritdoc cref="AddFactoryCache{T}(CacheDefinition{T})"/>
    public KeyMoveBuilder AddFactoryCache<TKey, TValue>(CacheDefinition<TKey, TValue> definition) => AddFactory(definition);

    /// <summary>The key prefix that starts every state, lease and control key of the move, so two deployments on one server never share them.</summary>
    public KeyMoveBuilder UseLibraryKeyPrefix(string prefix)
    {
        ArgumentException.ThrowIfNullOrEmpty(prefix);
        RefuseGlob(prefix);
        _libraryPrefix = prefix;
        return this;
    }

    /// <summary>A glob over the keys of caches the app uses directly, outside the router, which the key move never purges, counts or moves; no moving cache may have a pattern that can overlap it.</summary>

    public KeyMoveBuilder ExcludeKeyspace(string pattern)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pattern);
        _excluded.Add(pattern);
        return this;
    }

    /// <summary>Sets the minimum remaining life of a key the mover moves in <paramref name="group"/>: a key with less life left is not moved and is counted as <c>short_ttl</c>, since a read promotes it when it is used and it expires on its own when it is not. A key with no expiry is never short.</summary>
    /// <remarks>The default is 10 minutes. A cache can override it with <see cref="KeyMoveCacheRegistration.MoveMinTtl"/>, and a <see cref="KeyMoveCacheRegistration.NoOrigin"/> cache ignores it. A read-through promotion ignores it too.</remarks>
    /// <param name="group">The group, which must be added with <see cref="AddGroup"/>.</param>
    /// <param name="minTtl">The minimum remaining life; <see cref="TimeSpan.Zero"/> moves every key.</param>
    public KeyMoveBuilder UseMoveMinTtl(string group, TimeSpan minTtl)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(group);
        ArgumentOutOfRangeException.ThrowIfLessThan(minTtl, TimeSpan.Zero);
        _moveMinTtl[group] = minTtl;
        return this;
    }

    /// <summary>Attests that every writer of each moved cache's in-place source, older and unadvertised nodes included, takes the source's shared clear fence; without it a source Clear of a moved cache throws.</summary>
    /// <remarks>The library sees only the nodes that advertise, so it cannot check this itself.</remarks>
    public KeyMoveBuilder AttestSharedSourceFence()
    {
        SharedSourceFenceAttested = true;
        return this;
    }

    /// <summary>Told of every alert of the node and the leader.</summary>
    public KeyMoveBuilder OnAlert(Action<KeyMoveAlert> alert)
    {
        ArgumentNullException.ThrowIfNull(alert);

        // A handler that throws must not end a loop of the node or abort a scan.
        _alert = a =>
        {
            try
            {
                alert(a);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                System.Diagnostics.Trace.TraceError($"A key move alert handler threw on '{a.Code}': {ex.Message}");
            }
        };
        return this;
    }


    // The keys of every version of a versioned routed cache, the previous one included, are what the cache's clear sweeps, so no allowed key may match them.
    internal static string[] RoutedPatternsOf(IReadOnlyDictionary<string, RoutedEntry> routed) =>
        [.. routed.Where(entry => entry.Value is { Version: not null, Format: not null })
            .Select(entry => VersionedRedisKeys.Create(entry.Value.Format!, entry.Value.Parts, entry.Value.Version!, entry.Value.InPlaceKey, entry.Key, nameof(routed)).SweepPattern)
            .Distinct(StringComparer.Ordinal)];

    /// <summary>Tells the move how the library prefix sits against a key name, from the layout the cache key strategy reports; without it the prefix leads.</summary>
    /// <exception cref="InvalidOperationException">The strategy reports an opaque layout, so the move cannot tell which keys are the library's.</exception>
    internal KeyMoveBuilder UseKeyStrategy(IKeyLayoutSource strategy)
    {
        _composer = KeyOwnership.ComposerOf(strategy);
        return this;
    }
    internal KeyMoveSetup Build(IMigrationStageSource stages, IReadOnlyDictionary<string, RoutedEntry> routed, Func<Func<string>, string?> readVersion, IReadOnlySet<string>? hashNames = null, IReadOnlySet<string>? setNames = null, IReadOnlySet<string>? instanceGroups = null, IReadOnlyDictionary<string, int>? hashMaxFields = null, KeyComposer? composer = null, bool deferPlacement = false, IReadOnlyDictionary<string, KeyComposer>? composers = null)
    {
        composer ??= _composer;
        var prefix = _libraryPrefix ?? throw new InvalidOperationException("Key move needs UseLibraryKeyPrefix.");
        RefuseGlob(prefix);
        _ = new MoveKeyNames(string.Empty, prefix, false);
        if (_groups.Count == 0)
        {
            throw new InvalidOperationException("Key move has no group: add one with AddGroup.");
        }

        var groups = ValidateGroups();
        RefuseMixedMoves(groups, instanceGroups);
        if (_factoryCaches.Count > 0 && instanceGroups is null)
        {
            throw new InvalidOperationException("AddFactoryCache needs an instance move: only an instance move leaves the keys of a factory cache alone.");
        }

        var caches = new List<KeyMoveCache>();
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var cache in _caches)
        {
            MoveKeyNames.ValidateName(cache.Name, nameof(cache));
            if (!names.Add(cache.Name))
            {
                throw new InvalidOperationException($"The key move cache '{cache.Name}' is added twice; a cache belongs to one group and is registered once.");
            }

            caches.Add(Convert(cache, groups, routed, readVersion, prefix, hashNames, setNames, hashMaxFields, composers?.GetValueOrDefault(cache.Name) ?? composer, deferPlacement));
        }

        ValidateRelationships(groups, caches, names, routed);
        RefuseExcludedOverlap(caches);
        RefuseSharedPatterns(caches);
        var registrations = _groups.Select(g => new GroupRegistration(g.Name, true, g.Listed, [.. caches.Where(c => c.Group == g.Name).Select(c => c.Name)], InstanceMove: instanceGroups is not null)).ToArray();
        // A cache of an instance group attaches through the instance client in any state, so only a cache that waits for Done and swept counts.
        var sourceless = routed.Where(r => r.Value.Sourceless && names.Contains(r.Key) && !AttachesInAnyState(r.Value.Group, instanceGroups))
            .GroupBy(r => r.Value.Group, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => (IReadOnlyList<string>)[.. g.Select(r => r.Key).Order(StringComparer.Ordinal)], StringComparer.Ordinal);
        var facts = new RegisteredGroupFacts(caches, claimWired: true, sourceless, [.. registrations.Where(r => r.InstanceMove).Select(r => r.Name)]);
        // A set is never copied, so the scans, sweeps, purges and inventories of the key space never see its keys.
        var keySpace = new RegisteredKeySpace([.. caches.Where(c => c.Kind != KeyMoveKind.Set)], prefix, _alert, [.. _excluded], new Dictionary<string, TimeSpan>(_moveMinTtl), composer, [.. caches.Where(c => c.Kind == KeyMoveKind.Set).Select(c => c.PatternOf(MoveSide.Standard))], composers is { Count: > 0 } ? composers : null, [.. caches.Where(c => c.Kind == KeyMoveKind.Set)]);
        return new KeyMoveSetup(registrations, stages, facts, keySpace, Claim: null, prefix)
        {
            Composer = composer,
            KindComposers = composers is { Count: > 0 } ? [.. composers.Values] : [],
            Alert = _alert,
            Caches = caches,
            FactoryCaches = [.. _factoryCaches],
            RoutedScanPatterns = RoutedPatternsOf(routed),
            Values = new KeyMoveValueClasses(),
        };
    }

    // The prefix heads every scan pattern, so a character that a pattern reads as a wildcard would make the scan miss the keys it names.
    private static void RefuseGlob(string prefix)
    {
        if (prefix.AsSpan().IndexOfAny(GlobCharacters) >= 0)
        {
            throw new ArgumentException($"The library key prefix '{prefix}' holds a glob character (* ? [ ] \\), which a scan pattern would read as a wildcard.", nameof(prefix));
        }
    }

    // One cap per hash cache, the registration's or the default, so the mover, the gates, the sweeper, the dry run and the client all read the same one.
    private static int HashCapOf(string name, IReadOnlyDictionary<string, int>? hashMaxFields) =>
        hashMaxFields is not null && hashMaxFields.TryGetValue(name, out var cap) ? cap : InstancePromotionOptions.DefaultMaxHashFields;

    private static KeyMoveCache Convert(KeyMoveCacheRegistration cache, HashSet<string> groups, IReadOnlyDictionary<string, RoutedEntry> routed, Func<Func<string>, string?> readVersion, string prefix, IReadOnlySet<string>? hashNames, IReadOnlySet<string>? setNames, IReadOnlyDictionary<string, int>? hashMaxFields, KeyComposer? composer, bool deferPlacement)
    {
        var kind = KindOf(cache, hashNames, setNames);

        var router = RequireRoutedCache(cache, groups, routed);
        RefuseOtherParts(cache, router);
        var parts = CurrentParts(cache, router.Version, router.InPlaceKey, readVersion);
        var format = cache.StandardKeyFormat;
        var pattern = format.Pattern(StandardKeyParts.None);
        ValidateKeyspace(cache, prefix, pattern, composer, deferPlacement);
        var nameOf = CompatibleVersions.NameOf(cache, parts.TryGet(VersionPart, out var own) ? own : null);
        var keys = new StandardKeys(format, parts, own, nameOf);
        ValidateStandardFormat(cache, keys.OwnParts, prefix, pattern, composer, deferPlacement);
        var inPlace = InPlaceKeysOf(cache, router);

        return new KeyMoveCache(cache.Name, cache.Group, cache.NoOrigin || cache.AtMostOnce, cache.AtMostOnce, cache.AcceptRefill, cache.MaxSourceTtl, cache.InPlacePattern, router.InPlaceKey, cache.ParseInPlaceKey, pattern, keys.Format, keys.Parse, InPlaceOwnership(cache.OwnsInPlaceKey, router.SourceOwnership), cache.OwnsStandardKey, cache.MoveMinTtl, Kind: kind)
        {
            Durable = cache.Durable,
            HardExpiry = cache.HardExpiry,
            MaxHashFields = kind == KeyMoveKind.Hash ? HashCapOf(cache.Name, hashMaxFields) : null,
            InPlaceKind = router.SourceKeyKind,
            SourceLayoutValidation = router.SourceLayoutValidation,
            ReadSourcePayloadBytes = router.ReadSourcePayloadBytes,
            StandardBinding = BindFormat(format, keys),
            HasStandardParts = format.Parts.Count != 0,
            // Only a versioned router cache has a version set: a version in the standard parts alone names its keys and nothing more.
            Version = router.Version,
            PreviousVersion = router.PreviousVersion,
            StandardPatternOf = own is null ? null : keys.PatternOf,
            StandardPatternAtAnchor = own is null ? null : keys.PatternAtAnchor,
            InPlacePatternOf = inPlace is null ? null : inPlace.PatternOf,
            InPlaceKeyOf = inPlace is null ? null : inPlace.KeyOf,
            InPlaceVersionOf = inPlace is null ? null : inPlace.VersionOf,
            FormatStandardOf = own is null ? null : keys.FormatOf,
            UpdateStandardAnchors = own is null ? null : keys.Update,
            CompatibleWith = cache.CompatibleWith?.ToArray(),
            SetOwnStandardAnchor = own is null ? null : keys.SetOwnAnchor,
            RegisteredStandardAnchorOf = nameOf,
        };
    }

    private static Func<string, bool>? InPlaceOwnership(Func<string, bool>? registered, Func<string, bool>? source) =>
        source is null ? registered : key => source(key) && registered?.Invoke(key) != false;

    private static RoutedEntry RequireRoutedCache(KeyMoveCacheRegistration cache, HashSet<string> groups, IReadOnlyDictionary<string, RoutedEntry> routed)
    {
        MoveKeyNames.ValidateName(cache.Name, nameof(cache));
        if (cache.ParseInPlaceKey is null || cache.StandardKeyFormat is null)
        {
            throw new InvalidOperationException($"The key move cache '{cache.Name}' needs ParseInPlaceKey and StandardKeyFormat.");
        }

        if (cache.MoveMinTtl is { } minTtl && minTtl < TimeSpan.Zero)
        {
            throw new InvalidOperationException($"The key move cache '{cache.Name}' has a MoveMinTtl that is negative.");
        }

        if (!groups.Contains(cache.Group))
        {
            throw new InvalidOperationException($"The key move cache '{cache.Name}' names the group '{cache.Group}', which was not added.");
        }

        if (!routed.TryGetValue(cache.Name, out var router) || router.Group != cache.Group)
        {
            throw new InvalidOperationException($"The key move cache '{cache.Name}' is not registered with the router in the group '{cache.Group}'.");
        }

        return router;
    }

    // The router's keys of each version: the mover moves another live version's keys through them, and a version that still holds keys in place is not pruned.
    private static VersionedRedisKeys? InPlaceKeysOf(KeyMoveCacheRegistration cache, RoutedEntry router) =>
        router is { Version: { } version, Format: { } format } ? VersionedRedisKeys.Create(format, router.Parts, version, router.InPlaceKey, cache.Name, nameof(cache)) : null;

    private static StandardKeyBinding BindFormat(IStandardKeyFormat format, StandardKeys keys)
    {
        var parts = keys.OwnParts;
        var version = VersionOf(parts);
        var redis = format as RedisStandardKeyFormat;
        object identity = redis is null ? format : redis.Identity;
        return new StandardKeyBinding(identity, parts, version, Parse, found => OtherVersion((StandardKeyParts)found), format.IsInKeyspace, version is null ? null : redis?.UnversionedPrefix)
        {
            CurrentParts = version is null ? null : () => keys.BoundParts,
        };

        (string? Caller, object? Parts) Parse(string key) =>
            format.TryParse(key, out var caller, out var found) && found.IsFor(format.Parts) ? (caller, found) : default;

        // The version of a key of this very layout with another version, or null.
        string? OtherVersion(StandardKeyParts found)
        {
            var other = VersionOf(found);
            if (version is null || other is null)
            {
                return null;
            }

            for (var i = 0; i < format.Parts.Count; i++)
            {
                if (format.Parts[i] != VersionPart && found[i] != parts[i])
                {
                    return null;
                }
            }

            return other;
        }

        static string? VersionOf(StandardKeyParts values) => values.TryGet(VersionPart, out var found) ? found : null;
    }

    // One version concept: a versioned router cache and its key move registration declare the same parts with the same values, and the version is checked against the router's after.
    private static void RefuseOtherParts(KeyMoveCacheRegistration cache, RoutedEntry router)
    {
        if (router.Format is not { } format)
        {
            return;
        }

        var names = format.Parts;
        var moved = cache.StandardKeyFormat.Parts;
        if (names.Count != moved.Count || names.Except(moved, StringComparer.Ordinal).Any())
        {
            throw new InvalidOperationException($"The standard key format of '{cache.Name}' must declare the same parts as its router format ({string.Join(", ", names)}).");
        }

        RefusePartsOutOfOrder(cache, moved);

        foreach (var name in names.Where(n => n != VersionPart))
        {
            var routerValue = router.Parts == StandardKeyParts.None ? null : router.Parts[name];
            var movedValue = cache.Parts == StandardKeyParts.None ? null : cache.Parts[name];
            if (routerValue != movedValue)
            {
                throw new InvalidOperationException($"The part '{name}' of '{cache.Name}' is '{movedValue}' for the key move and '{routerValue}' for the router.");
            }
        }
    }

    // Before any part is read by name: parts declared for other names would throw a lookup error instead of naming the registration.
    private static void RefusePartsOutOfOrder(KeyMoveCacheRegistration cache, IReadOnlyList<string> names)
    {
        if (cache.Parts != StandardKeyParts.None && !cache.Parts.IsFor(names))
        {
            throw new InvalidOperationException($"The standard parts of '{cache.Name}' must follow the format's declared order.");
        }
    }

    private static StandardKeyParts CurrentParts(KeyMoveCacheRegistration cache, string? routerVersion, Func<string, string> inPlaceKey, Func<Func<string>, string?> readVersion)
    {
        var names = cache.StandardKeyFormat.Parts.ToArray();
        RefusePartsOutOfOrder(cache, names);

        var values = names.Select((_, i) => cache.Parts[i]).ToArray();
        var versionIndex = Array.IndexOf(names, VersionPart);
        SetVersion(cache, routerVersion, inPlaceKey, readVersion, values, versionIndex);
        return new StandardKeyParts(names, values);
    }

    private static void SetVersion(KeyMoveCacheRegistration cache, string? routerVersion, Func<string, string> inPlaceKey, Func<Func<string>, string?> readVersion, string?[] values, int index)
    {
        var provider = cache.Version;
        if (index >= 0 && values[index] is not null)
        {
            throw new InvalidOperationException($"Set the version of '{cache.Name}' only through Version.");
        }

        if (provider is null)
        {
            if (values.Length != 0)
            {
                throw new InvalidOperationException($"The standard key format of '{cache.Name}' declares parts and requires a key move Version.");
            }

            return;
        }

        if (index < 0)
        {
            throw new InvalidOperationException($"The standard key format of '{cache.Name}' needs a 'version' part.");
        }

        var version = readVersion(provider);
        if (!StandardKeyParts.IsValidValue(version))
        {
            throw new InvalidOperationException($"The version of '{cache.Name}' must have 1–64 characters from [A-Za-z0-9._-].");
        }

        if (routerVersion is not null && version != routerVersion)
        {
            throw new InvalidOperationException($"The key move version '{version}' of '{cache.Name}' differs from its router version '{routerVersion}'.");
        }

        if (cache.InPlacePattern is { Length: > 0 } inPlacePattern)
        {
            CheckInPlacePattern(cache, inPlacePattern, version!, inPlaceKey);
        }

        values[index] = version;
    }

    private static void CheckInPlacePattern(KeyMoveCacheRegistration cache, string pattern, string version, Func<string, string> inPlaceKey)
    {
        if (cache.InPlaceKeysHaveNoVersion)
        {
            if (SampleInPlaceKey(inPlaceKey) is { } sample && !GlobPatterns.Matches(pattern, sample))
            {
                throw new InvalidOperationException($"The InPlacePattern of '{cache.Name}' does not match the key its router writes.");
            }
        }
        else if (NarrowsVersion(pattern, version, inPlaceKey))
        {
            throw new InvalidOperationException($"The InPlacePattern of '{cache.Name}' must cover every version of the cache.");
        }
    }

    // The router does not say where it writes the version, so the pattern must match the sample key whatever value stands at any place that holds the version; a key without the version cannot be checked and is refused.
    private static bool NarrowsVersion(string pattern, string version, Func<string, string> inPlaceKey)
    {
        var sample = SampleInPlaceKey(inPlaceKey);
        var places = sample is null ? [] : VersionPlaces(sample, version);
        if (sample is null || places.Count == 0)
        {
            return true;
        }

        return places.Any(at => ProbeVersions.Any(probe => !GlobPatterns.Matches(pattern, string.Concat(sample.AsSpan(0, at), probe, sample.AsSpan(at + version.Length)))));
    }

    private static string? SampleInPlaceKey(Func<string, string> inPlaceKey)
    {
        try
        {
            return inPlaceKey("k");
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return null;
        }
    }

    private static List<int> VersionPlaces(string sample, string version)
    {
        var places = new List<int>();
        for (var at = sample.IndexOf(version, StringComparison.Ordinal); at >= 0; at = sample.IndexOf(version, at + 1, StringComparison.Ordinal))
        {
            var end = at + version.Length;
            if ((at == 0 || !char.IsAsciiLetterOrDigit(sample[at - 1])) && (end == sample.Length || !char.IsAsciiLetterOrDigit(sample[end])))
            {
                places.Add(at);
            }
        }

        return places;
    }

    // The router registration decides what a cache stores: a hash cache is the one added with AddHash. A registration that names another kind is a mistake.
    private static KeyMoveKind KindOf(KeyMoveCacheRegistration cache, IReadOnlySet<string>? hashNames, IReadOnlySet<string>? setNames)
    {
        if (hashNames is null && setNames is null)
        {
            return cache.Kind;
        }

        var kind = KindOf(cache.Name, hashNames, setNames);
        if (cache.Kind != KeyMoveKind.String && cache.Kind != kind)
        {
            throw new InvalidOperationException($"The key move cache '{cache.Name}' is registered with the router as {KindName(kind)}, which its kind disagrees with.");
        }

        return kind;
    }

    private static KeyMoveKind KindOf(string name, IReadOnlySet<string>? hashNames, IReadOnlySet<string>? setNames)
    {
        if (hashNames?.Contains(name) == true)
        {
            return KeyMoveKind.Hash;
        }

        return setNames?.Contains(name) == true ? KeyMoveKind.Set : KeyMoveKind.String;
    }

    private static string KindName(KeyMoveKind kind) => kind switch
    {
        KeyMoveKind.Hash => "a hash cache",
        KeyMoveKind.Set => "a set cache",
        _ => "a string cache",
    };

    // Where the library prefix sits against a key name is the composer's to say, so the checks that read a pattern or a key against it wait (deferPlacement) until the application's layout is known.
    private static void ValidateKeyspace(KeyMoveCacheRegistration cache, string prefix, string pattern, KeyComposer? composer, bool deferPlacement)
    {
        if (string.IsNullOrWhiteSpace(cache.InPlacePattern) || string.IsNullOrWhiteSpace(pattern))
        {
            throw new InvalidOperationException($"The key move cache '{cache.Name}' needs a scan pattern for each side.");
        }

        if (!deferPlacement)
        {
            CheckPlacement(cache, composer.DataAffix(prefix), pattern, composer);
        }

        var claimSpace = $"{prefix}{MoveKeyNames.ClaimKeyspace}:*";
        if (GlobPatterns.MayOverlap(cache.InPlacePattern, claimSpace) || GlobPatterns.MayOverlap(pattern, claimSpace))
        {
            throw new InvalidOperationException($"A scan pattern of the key move cache '{cache.Name}' can overlap the Redis move claim keyspace '{claimSpace}'.");
        }

        if (cache.MaxSourceTtl is { } ttl && ttl <= TimeSpan.Zero)
        {
            throw new InvalidOperationException($"The key move cache '{cache.Name}' has a MaxSourceTtl that is not positive.");
        }
    }

    private static void CheckPlacement(KeyMoveCacheRegistration cache, string prefix, string pattern, KeyComposer? composer)
    {
        // The source keys keep the boundary they always had: a pattern may not start with a wildcard, unless the layout puts the application's text at the end and the pattern ends with it.
        // Only the standard keys are held to the layout's affix.
        if (cache.InPlacePattern.AsSpan().IndexOfAny("*?[\\") == 0 && !(composer is { Placement: KeyPlacement.Suffix } && composer.GlobStaysInside(cache.InPlacePattern, prefix)))
        {
            throw new InvalidOperationException($"The in-place pattern '{cache.InPlacePattern}' of the key move cache '{cache.Name}' starts with a wildcard, so it would cover the whole keyspace; it must start with the application's own key text.");
        }

        if (!composer.GlobStaysInside(pattern, prefix))
        {
            throw new InvalidOperationException($"The standard pattern '{pattern}' of the key move cache '{cache.Name}' is outside the application's namespace '{prefix}'.");
        }
    }

    // A formatted key is checked on probes, since a function cannot be proved for every key; the key space checks every key it meets again.
    private static void ValidateStandardFormat(KeyMoveCacheRegistration cache, StandardKeyParts parts, string prefix, string pattern, KeyComposer? composer, bool deferPlacement)
    {
        var format = cache.StandardKeyFormat;
        var sample = cache.SampleKey;
        foreach (var probe in sample is null ? new[] { "k", "key:1", "0" } : [sample])
        {
            string made;
            try
            {
                made = format.Format(probe, parts);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                if (sample is not null)
                {
                    throw new InvalidOperationException($"The standard key format of '{cache.Name}' does not accept its sample key.", ex);
                }

                continue;
            }

            CheckProbeKey(cache, format, parts, prefix, pattern, made, composer, deferPlacement);
        }
    }

    private static void CheckProbeKey(KeyMoveCacheRegistration cache, IStandardKeyFormat format, StandardKeyParts parts, string prefix, string pattern, string made, KeyComposer? composer, bool deferPlacement)
    {
        if (made is null || (!deferPlacement && !composer.OwnsKey(made, composer.DataAffix(prefix))))
        {
            throw new InvalidOperationException($"StandardKeyFormat of the key move cache '{cache.Name}' makes a key outside the application's namespace '{prefix}'.");
        }

        if (!GlobPatterns.Matches(pattern, made))
        {
            throw new InvalidOperationException($"The standard scan pattern of '{cache.Name}' does not cover the keys the format makes.");
        }

        if (!format.TryParse(made, out var parsed, out var found) || found != parts || format.Format(parsed, found) != made)
        {
            throw new InvalidOperationException($"The standard key format of '{cache.Name}' must round-trip caller keys and their parts.");
        }
    }

    // Two caches of a group that scan the same pattern can tell their keys apart only by a predicate of their own.
    private static void RefuseSharedPatterns(List<KeyMoveCache> caches)
    {
        foreach (var side in new[] { MoveSide.InPlace, MoveSide.Standard })
        {
            var shared = caches.GroupBy(c => c.PatternOf(side)).FirstOrDefault(g => g.Any(a => g.Any(b => a != b && NeedsOwnershipPredicate(side, a, b))));
            if (shared is not null)
            {
                throw new InvalidOperationException($"The key move caches {string.Join(", ", shared.Select(c => $"'{c.Name}'"))} scan the same {(side == MoveSide.Standard ? "standard" : "in-place")} pattern '{shared.Key}'; each needs an ownership predicate that separates its keys from the others'.");
            }
        }
    }

    private static bool NeedsOwnershipPredicate(MoveSide side, KeyMoveCache first, KeyMoveCache second)
    {
        if (side == MoveSide.InPlace)
        {
            return first.OwnsInPlace is null || second.OwnsInPlace is null;
        }

        return (first.OwnsStandard is null || second.OwnsStandard is null)
            && !(first.StandardBinding is { } a && second.StandardBinding is { } b && Equals(a.Identity, b.Identity) && a.Version == b.Version && !Equals(a.Parts, b.Parts));
    }

    private static void ValidateClaimGroupName(string name)
    {
        if (!ClaimGrammar.ValidGroup(name))
        {
            throw new ArgumentException($"The key move group '{name}' is outside the claim name grammar.", nameof(name));
        }
    }

    // The state, lease and claim of an instance move live on the destination, and those of a key move on the application's own Redis.
    private static void RefuseMixedMoves(HashSet<string> groups, IReadOnlySet<string>? instanceGroups)
    {
        if (instanceGroups is null)
        {
            return;
        }

        if (groups.FirstOrDefault(group => !instanceGroups.Contains(group)) is { } keyMove)
        {
            throw new InvalidOperationException($"Group '{keyMove}' is not in the instance move; a router runs either key moves or an instance move.");
        }

        if (instanceGroups.FirstOrDefault(group => !groups.Contains(group)) is { } missing)
        {
            throw new InvalidOperationException($"The instance move group '{missing}' has no AddGroup.");
        }
    }

    // A cache of an instance move group, string or hash, attaches its instance client in every state, so a restarted node serves it without a source.
    private static bool AttachesInAnyState(string group, IReadOnlySet<string>? instanceGroups) => instanceGroups?.Contains(group) == true;

    private KeyMoveBuilder AddFactory(CacheDefinition definition)
    {
        ArgumentNullException.ThrowIfNull(definition);
        _ = FactoryCacheKeyspace.PrefixOf(definition);
        _factoryCaches.Add(definition);
        return this;
    }

    // A moving cache must keep clear of the keyspaces of the caches the app uses directly, by its scan patterns.
    private void RefuseExcludedOverlap(List<KeyMoveCache> caches)
    {
        foreach (var cache in caches)
        {
            foreach (var (side, pattern) in new[] { ("in-place", cache.InPlacePattern), ("standard", cache.StandardPattern) })
            {
                if (_excluded.FirstOrDefault(excluded => GlobPatterns.MayOverlap(excluded, pattern)) is { } clash)
                {
                    throw new InvalidOperationException($"The {side} pattern '{pattern}' of the key move cache '{cache.Name}' can overlap the excluded keyspace '{clash}' of a cache the app uses directly.");
                }
            }
        }
    }

    private HashSet<string> ValidateGroups()
    {
        var groups = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (name, _) in _groups)
        {
            MoveKeyNames.ValidateName(name, "group");
            ValidateClaimGroupName(name);
            if (!groups.Add(name))
            {
                throw new InvalidOperationException($"The key move group '{name}' is added twice.");
            }
        }

        return groups;
    }

    private void ValidateRelationships(HashSet<string> groups, List<KeyMoveCache> caches, HashSet<string> names, IReadOnlyDictionary<string, RoutedEntry> routed)
    {
        var named = _moveMinTtl.Keys.FirstOrDefault(g => !groups.Contains(g));
        if (named is not null)
        {
            throw new InvalidOperationException($"UseMoveMinTtl names the group '{named}', which was not added.");
        }

        var orphan = routed.Where(r => groups.Contains(r.Value.Group) && !names.Contains(r.Key)).Select(r => r.Key).FirstOrDefault();
        if (orphan is not null)
        {
            throw new InvalidOperationException($"The router cache '{orphan}' belongs to the key move group '{routed[orphan].Group}' but is not registered with AddCache, so it would sit outside the key map and the managed set.");
        }

        var name = groups.FirstOrDefault(g => caches.All(c => c.Group != g));
        if (name is not null)
        {
            throw new InvalidOperationException($"The key move group '{name}' has no cache.");
        }
    }

    // Build the learned parts off the serving path. The own key formats with one volatile read.
    private sealed class StandardKeys
    {
        private readonly IStandardKeyFormat _format;
        private readonly StandardKeyParts _parts;
        private readonly string? _own;
        private readonly string[] _names;
        private readonly int _index;
        private readonly Func<string, StandardKeyParts> _makeDefault;
        private System.Collections.Concurrent.ConcurrentDictionary<string, StandardKeyParts> _learned = new(StringComparer.Ordinal);
        private volatile object _ownParts;

        public StandardKeys(IStandardKeyFormat format, StandardKeyParts parts, string? own, Func<string, string> nameOf)
        {
            _format = format;
            _parts = parts;
            _own = own;
            _names = [.. format.Parts];
            _index = Array.IndexOf(_names, VersionPart);
            _makeDefault = version => Make(nameOf(version));
            _ownParts = own is null ? parts : _makeDefault(own);
        }

        public StandardKeyParts OwnParts => (StandardKeyParts)_ownParts;

        public object BoundParts => _ownParts;

        public string Format(string key) => _format.Format(key, OwnParts);

        public string? Parse(string key) => _format.TryParse(key, out var caller, out var found) && found == OwnParts ? caller : null;

        public string FormatOf(string key, string version) => _format.Format(key, PartsOf(version));

        public string PatternOf(string version) => _format.Pattern(PartsOf(version));

        public string PatternAtAnchor(string anchor) => _format.Pattern(Make(anchor));

        public void SetOwnAnchor(string anchor)
        {
            if (OwnParts[_index] != anchor)
            {
                _ownParts = Make(anchor);
            }
        }

        public void Update(IReadOnlyDictionary<string, string> anchors)
        {
            var next = new System.Collections.Concurrent.ConcurrentDictionary<string, StandardKeyParts>(StringComparer.Ordinal);
            foreach (var (version, anchor) in anchors)
            {
                if (version != _own)
                {
                    next[version] = Make(anchor);
                }
            }

            Volatile.Write(ref _learned, next);
        }

        private StandardKeyParts PartsOf(string version) => version == _own ? OwnParts : Volatile.Read(ref _learned).GetOrAdd(version, _makeDefault);

        private StandardKeyParts Make(string anchor) =>
            new(_names, [.. _names.Select((_, i) => i == _index ? anchor : _parts[i])]);
    }
}
