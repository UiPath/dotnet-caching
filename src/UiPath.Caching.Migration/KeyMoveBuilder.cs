using System.Buffers;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Registers the groups, caches and attestations of a key move move with <c>RouterBuilder.UseKeyMove</c>; every rule is checked when the router is built.</summary>
public sealed class KeyMoveBuilder
{
    private const string VersionPart = "version";

    // An evidence id is written into a comma- and colon-separated record, so neither may appear in it, nor whitespace.
    private static readonly SearchValues<char> EvidenceIdSeparators = SearchValues.Create(",: \t\r\n");
    private static readonly SearchValues<char> GlobCharacters = SearchValues.Create("*?[]\\");
    private static readonly string[] ProbeVersions = ["1", "10", "999999", "v1", "a-b", "x"];

    private readonly List<(string Name, bool Listed)> _groups = [];
    private readonly List<KeyMoveCacheRegistration> _caches = [];
    private readonly Dictionary<string, string> _formatSettled = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _inPlaceReadersDeployed = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _nodeListComplete = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _memoryFits = new(StringComparer.Ordinal);
    private readonly List<string> _excluded = [];
    private readonly Dictionary<string, TimeSpan> _moveMinTtl = new(StringComparer.Ordinal);
    private string? _libraryPrefix;
    private bool _floorAttested;
    private Action<KeyMoveAlert>? _alert;

    internal KeyMoveBuilder()
    {
    }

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

    /// <summary>States in configuration that no build below the first key move binary is deployed.</summary>
    public KeyMoveBuilder AttestReleaseFloor()
    {
        _floorAttested = true;
        return this;
    }

    /// <summary>States that no format switch is under way for <paramref name="group"/>, with the id of the evidence for it.</summary>
    /// <remarks>An id is good for one move, including its reverse: the first Start records it in the group's state, and no later Start, on any node or after a restart, accepts it again. A second move needs a new evidence id in the configuration, deployed to every node.</remarks>
    /// <param name="group">The group the evidence covers.</param>
    /// <param name="evidenceId">A label for the evidence, without comma, colon or whitespace; it is logged and stored with the move.</param>
    public KeyMoveBuilder AttestFormatSettled(string group, string evidenceId)
    {
        Attest(_formatSettled, group, evidenceId);
        return this;
    }

    /// <summary>States that the code that reads and writes the in-place keys of <paramref name="group"/> is still deployed, with the id of the evidence for it.</summary>
    /// <remarks>Close, the point of no return, waits for it, with no override: while that code is deployed, a step back past Close stays possible for a release. Keep it deployed for one release after the group closes.</remarks>
    /// <param name="group">The group the evidence covers.</param>
    /// <param name="evidenceId">A label for the application's evidence record, without comma, colon or whitespace.</param>
    public KeyMoveBuilder AttestInPlaceReadersDeployed(string group, string evidenceId)
    {
        Attest(_inPlaceReadersDeployed, group, evidenceId);
        return this;
    }

    /// <summary>States that the node list of <paramref name="group"/> is complete, with the id of the evidence for it.</summary>
    /// <remarks>An id is good for one move, including its reverse: the first Start records it in the group's state, and no later Start, on any node or after a restart, accepts it again. A second move needs a new evidence id in the configuration, deployed to every node.</remarks>
    /// <param name="group">The group the evidence covers.</param>
    /// <param name="evidenceId">A label for the evidence, without comma, colon or whitespace; it is logged and stored with the move.</param>
    public KeyMoveBuilder AttestNodeListComplete(string group, string evidenceId)
    {
        Attest(_nodeListComplete, group, evidenceId);
        return this;
    }

    /// <summary>States that the growth of the move of <paramref name="group"/> fits the memory plan, for one dry-run report only; a newer report needs a new attestation.</summary>
    /// <param name="group">The group the dry run covered.</param>
    /// <param name="dryRunReportId">The id of the accepted dry-run report: the Unix time in milliseconds, as decimal text, at which the dry run was stored in the <c>dry</c> field of the group's state. The operator takes it from that report; a new dry run has a new id.</param>
    public KeyMoveBuilder AttestMemoryFits(string group, string dryRunReportId)
    {
        Attest(_memoryFits, group, dryRunReportId);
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

    internal KeyMoveSetup Build(IMigrationStageSource stages, IReadOnlyDictionary<string, RoutedEntry> routed, Func<Func<string>, string?> readVersion, IReadOnlySet<string>? hashNames = null)
    {
        var prefix = _libraryPrefix ?? throw new InvalidOperationException("Key move needs UseLibraryKeyPrefix.");
        RefuseGlob(prefix);
        _ = new MoveKeyNames(string.Empty, prefix, false);
        if (_groups.Count == 0)
        {
            throw new InvalidOperationException("Key move has no group: add one with AddGroup.");
        }

        var groups = ValidateGroups();
        var caches = new List<KeyMoveCache>();
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var cache in _caches)
        {
            MoveKeyNames.ValidateName(cache.Name, nameof(cache));
            if (!names.Add(cache.Name))
            {
                throw new InvalidOperationException($"The key move cache '{cache.Name}' is added twice; a cache belongs to one group and is registered once.");
            }

            caches.Add(Convert(cache, groups, routed, readVersion, prefix, hashNames));
        }

        ValidateRelationships(groups, caches, names, routed);
        RefuseExcludedOverlap(caches);
        RefuseSharedPatterns(caches);
        var registrations = _groups.Select(g => new GroupRegistration(g.Name, true, g.Listed, [.. caches.Where(c => c.Group == g.Name).Select(c => c.Name)])).ToArray();
        return new KeyMoveSetup(registrations, stages, new RegisteredGroupFacts(caches, _floorAttested, _formatSettled, _nodeListComplete, _memoryFits, inPlaceReadersDeployed: _inPlaceReadersDeployed), new RegisteredKeySpace(caches, prefix, _alert, [.. _excluded], new Dictionary<string, TimeSpan>(_moveMinTtl)), new UnavailableMoveClaim(), prefix) { Alert = _alert, Caches = caches, Values = new KeyMoveValueClasses() };
    }

    // The prefix heads every scan pattern, so a character that a pattern reads as a wildcard would make the scan miss the keys it names.
    private static void RefuseGlob(string prefix)
    {
        if (prefix.AsSpan().IndexOfAny(GlobCharacters) >= 0)
        {
            throw new ArgumentException($"The library key prefix '{prefix}' holds a glob character (* ? [ ] \\), which a scan pattern would read as a wildcard.", nameof(prefix));
        }
    }

    private static void Attest(Dictionary<string, string> into, string group, string evidenceId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(group);
        ArgumentException.ThrowIfNullOrWhiteSpace(evidenceId);
        if (evidenceId.AsSpan().IndexOfAny(EvidenceIdSeparators) >= 0)
        {
            throw new ArgumentException($"The evidence id '{evidenceId}' holds a comma, a colon or whitespace.", nameof(evidenceId));
        }

        if (!into.TryAdd(group, evidenceId))
        {
            throw new InvalidOperationException($"The group '{group}' is attested twice for the same fact.");
        }
    }

    private static KeyMoveCache Convert(KeyMoveCacheRegistration cache, HashSet<string> groups, IReadOnlyDictionary<string, RoutedEntry> routed, Func<Func<string>, string?> readVersion, string prefix, IReadOnlySet<string>? hashNames)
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

        RefuseOtherParts(cache, router);
        var parts = CurrentParts(cache, router.Version, router.InPlaceKey, readVersion);
        var format = cache.StandardKeyFormat;
        var pattern = format.Pattern(StandardKeyParts.None);
        ValidateKeyspace(cache, prefix, pattern);
        ValidateStandardFormat(cache, parts, prefix, pattern);
        string Format(string key) => format.Format(key, parts);
        string? Parse(string key) => format.TryParse(key, out var caller, out var found) && found == parts ? caller : null;
        var versioned = VersionedParts(format, parts);

        return new KeyMoveCache(cache.Name, cache.Group, cache.NoOrigin || cache.AtMostOnce, cache.AtMostOnce, cache.AcceptRefill, cache.MaxSourceTtl, cache.InPlacePattern, router.InPlaceKey, cache.ParseInPlaceKey, pattern, Format, Parse, cache.OwnsInPlaceKey, cache.OwnsStandardKey, cache.MoveMinTtl, Kind: KindOf(cache, hashNames))
        {
            StandardBinding = BindFormat(format, parts),
            HasStandardParts = format.Parts.Count != 0,
            // Only a versioned router cache has a version set: a version in the standard parts alone names its keys and nothing more.
            Version = router.Version,
            PreviousVersion = router.PreviousVersion,
            StandardPatternOf = versioned is null ? null : version => format.Pattern(versioned(version)),
            InPlacePatternOf = InPlacePatternOf(cache, router),
            FormatStandardOf = versioned is null ? null : (key, version) => format.Format(key, versioned(version)),
        };
    }

    // The router's keys of one version, so a version that still holds keys in place is not pruned.
    private static Func<string, string>? InPlacePatternOf(KeyMoveCacheRegistration cache, RoutedEntry router) =>
        router is { Version: { } version, Format: { } format } ? VersionedRedisKeys.Create(format, router.Parts, version, router.InPlaceKey, cache.Name, nameof(cache)).PatternOf : null;

    // The parts of another version: the own parts with the version replaced, made once per version.
    private static Func<string, StandardKeyParts>? VersionedParts(IStandardKeyFormat format, StandardKeyParts parts)
    {
        var names = format.Parts.ToArray();
        var index = Array.IndexOf(names, VersionPart);
        if (index < 0)
        {
            return null;
        }

        var made = new System.Collections.Concurrent.ConcurrentDictionary<string, StandardKeyParts>(StringComparer.Ordinal);
        return version => made.GetOrAdd(version, v =>
        {
            var values = names.Select((_, i) => i == index ? v : parts[i]).ToArray();
            return new StandardKeyParts(names, values);
        });
    }

    private static StandardKeyBinding BindFormat(IStandardKeyFormat format, StandardKeyParts parts)
    {
        var version = VersionOf(parts);
        var redis = format as RedisStandardKeyFormat;
        object identity = redis is null ? format : redis.Identity;
        return new StandardKeyBinding(identity, parts, version, Parse, found => IsOtherVersion((StandardKeyParts)found), format.IsInKeyspace, version is null ? null : redis?.UnversionedPrefix);

        (string? Caller, object? Parts) Parse(string key) =>
            format.TryParse(key, out var caller, out var found) && found.IsFor(format.Parts) ? (caller, found) : default;

        bool IsOtherVersion(StandardKeyParts found)
        {
            if (version is null || VersionOf(found) == version)
            {
                return false;
            }

            for (var i = 0; i < format.Parts.Count; i++)
            {
                if (format.Parts[i] != VersionPart && found[i] != parts[i])
                {
                    return false;
                }
            }

            return true;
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
    private static KeyMoveKind KindOf(KeyMoveCacheRegistration cache, IReadOnlySet<string>? hashNames)
    {
        if (hashNames is null)
        {
            return cache.Kind;
        }

        var kind = hashNames.Contains(cache.Name) ? KeyMoveKind.Hash : KeyMoveKind.String;
        if (cache.Kind != KeyMoveKind.String && cache.Kind != kind)
        {
            throw new InvalidOperationException($"The key move cache '{cache.Name}' is registered with the router as {(kind == KeyMoveKind.Hash ? "a hash cache" : "a string cache")}, which its kind disagrees with.");
        }

        return kind;
    }

    private static void ValidateKeyspace(KeyMoveCacheRegistration cache, string prefix, string pattern)
    {
        if (string.IsNullOrWhiteSpace(cache.InPlacePattern) || string.IsNullOrWhiteSpace(pattern))
        {
            throw new InvalidOperationException($"The key move cache '{cache.Name}' needs a scan pattern for each side.");
        }

        if (cache.InPlacePattern.AsSpan().IndexOfAny("*?[\\") == 0)
        {
            throw new InvalidOperationException($"The in-place pattern '{cache.InPlacePattern}' of the key move cache '{cache.Name}' starts with a wildcard, so it would cover the whole keyspace; it must start with the application's own key text.");
        }

        if (!pattern.StartsWith(prefix, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"The standard pattern '{pattern}' of the key move cache '{cache.Name}' is outside the application's namespace '{prefix}'.");
        }

        if (cache.MaxSourceTtl is { } ttl && ttl <= TimeSpan.Zero)
        {
            throw new InvalidOperationException($"The key move cache '{cache.Name}' has a MaxSourceTtl that is not positive.");
        }
    }

    // A formatted key is checked on probes, since a function cannot be proved for every key; the key space checks every key it meets again.
    private static void ValidateStandardFormat(KeyMoveCacheRegistration cache, StandardKeyParts parts, string prefix, string pattern)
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

            CheckProbeKey(cache, format, parts, prefix, pattern, made);
        }
    }

    private static void CheckProbeKey(KeyMoveCacheRegistration cache, IStandardKeyFormat format, StandardKeyParts parts, string prefix, string pattern, string made)
    {
        if (made is null || !made.StartsWith(prefix, StringComparison.Ordinal))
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

        var attested = new[] { _formatSettled, _nodeListComplete, _memoryFits, _inPlaceReadersDeployed }.SelectMany(d => d.Keys).FirstOrDefault(g => !groups.Contains(g));
        if (attested is not null)
        {
            throw new InvalidOperationException($"An attestation names the group '{attested}', which was not added.");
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
}
