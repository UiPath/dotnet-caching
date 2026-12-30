namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Final-format ownership and exact infrastructure names from the instance registrations.</summary>
internal sealed record InstanceKeyRegistration(
    Func<string, RedisType, string?> FinalOwner,
    IReadOnlyList<string>? SetPatterns = null,
    IReadOnlyList<string>? StreamPatterns = null,
    string? NodeListKey = null,
    IReadOnlyList<string>? LockPatterns = null,
    IReadOnlyList<string>? PinnedPatterns = null,
    IReadOnlyDictionary<string, RedisType>? RouterRecords = null,
    IReadOnlyDictionary<string, RedisType>? DestinationOnlyRecords = null,
    MaintainerKeys? SourceMaintainer = null,
    MaintainerKeys? DestinationMaintainer = null,
    Func<string, RedisType, bool>? CacheClaims = null,
    IReadOnlyList<string>? CacheScanPatterns = null,
    Func<bool>? StreamNamesOwned = null,
    Func<string, bool>? SetOwned = null,
    MaintainerKeys? ApplicationMaintainer = null,
    Func<string, bool, bool>? SetUnreadable = null,
    IReadOnlyList<string>? FinalScanPatterns = null,
    IReadOnlyList<InPlaceLeftoverPattern>? InPlaceLeftoverPatterns = null,
    bool AcceptForeignKeys = false,
    Func<string, bool>? RouterAckName = null,
    Func<string, string?>? SetGroup = null)
{
    private const string VersionSet = "vers:";
    private const string VersionAnchors = "vers-anchor:";
    private const string VersionSeed = "vers-seed:";

    private static readonly (string Name, RedisType Type)[] VersionRecords =
        [(VersionSet, RedisType.SortedSet), (VersionAnchors, RedisType.Hash), (VersionSeed, RedisType.String)];

    // The checkpoint records MoveKeyNames.WitnessShardKey names on a destination, before the group.
    private static readonly string[] DestinationCheckpoints =
        ["witness:checkpoint:", "witness:checkpoint-peer-dst:", "witness:checkpoint-retired-dst:", "witness:checkpoint-repair:", "witness:checkpoint-peer-repair-dst:"];

    private static readonly RedisType[] NativeTypes = [RedisType.String, RedisType.Hash, RedisType.Set, RedisType.List, RedisType.SortedSet, RedisType.Stream];

    /// <summary>The one cache that owns the key as its data, or null. In a move of several groups a cache of another type, or one of <paramref name="caches"/> that keeps a set, must not claim the name either: the gates leave out what another group owns.</summary>
    public static string? FinalDataOwner(IGroupKeySpace space, IReadOnlyList<string> groups, string key, RedisType type, IReadOnlyList<KeyMoveCache>? caches = null)
    {
        if (KeyInventory.KindOf(type) is null)
        {
            return null;
        }

        string? owner = null;
        foreach (var group in groups)
        {
            var inspection = KeyInventory.InspectKey(space, group, MoveSide.Standard, key, type, includeUnversioned: true, out _)!.Value;
            if (inspection.Blockers.Count != 0 || inspection.ObsoleteStandardOf is not null || inspection.DeadVersionOf is not null)
            {
                return null;
            }

            if (inspection.Owners.Count == 0)
            {
                continue;
            }

            // The key space judges the owners over every group, so each group names the same one.
            if (inspection.Owners is not [var only] || (owner is not null && owner != only))
            {
                return null;
            }

            owner = only;
        }

        return owner is null || groups.Count == 1 || (ClaimsOfAnyType(space, groups[0], key) == 1 && !ClaimingSets(caches ?? [], key).Any()) ? owner : null;
    }

    /// <summary>The group of the set cache that owns the key on the new side, or null when no set does, or when another cache of any type claims the name too.</summary>
    public static string? SetGroupOf(IGroupKeySpace space, IReadOnlyList<string> groups, IReadOnlyList<KeyMoveCache> caches, string key) =>
        ClaimingSets(caches, key).Take(2).ToArray() is [var only] && GlobPatterns.Matches(only.StandardPattern, key) && Owns(only.ParseStandard, only.OwnsStandard, key) && ClaimsOfAnyType(space, groups[0], key) == 0
            ? only.Group
            : null;

    /// <summary>Whether any group's cache claims the key as its data, whether or not the claim is valid: an owner, a second one, a blocker, or a key a version of it left behind. Unlike <see cref="FinalDataOwner"/>, a claim that is invalid still counts.</summary>
    public static bool ClaimedByCache(IGroupKeySpace space, IReadOnlyList<string> groups, string key, RedisType type)
    {
        if (KeyInventory.KindOf(type) is null)
        {
            return false;
        }

        foreach (var group in groups)
        {
            var inspection = KeyInventory.InspectKey(space, group, MoveSide.Standard, key, type, includeUnversioned: true, out _)!.Value;
            if (inspection.Blockers.Count != 0 || inspection.ObsoleteStandardOf is not null || inspection.DeadVersionOf is not null || inspection.Owners.Count != 0)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Whether a registered set cache takes the name as its key, on either side and whatever is stored there. A set cache is no part of the key space the mover reads, so its names are read from its own registration. A parser or predicate that throws leaves the key claimed, and each cache is asked once per key.</summary>
    public static bool ClaimedBySet(IEnumerable<KeyMoveCache> caches, string key) =>
        caches.Any(cache => cache.Kind == KeyMoveKind.Set && (Claims(cache.ParseInPlace, cache.OwnsInPlace, key) || Claims(cache.ParseStandard, cache.OwnsStandard, key)));

    /// <summary>Whether a registered set takes the key as its own, on either side, by its key map and its ownership predicate, as the set drain reads a key. Unlike <see cref="ClaimedBySet"/>, a parser or predicate that throws proves nothing: the key is not taken for the set's, and is classified as any other.</summary>
    public static bool OwnedBySet(IEnumerable<KeyMoveCache> caches, string key) =>
        caches.Any(cache => cache.Kind == KeyMoveKind.Set && (Owns(cache.ParseInPlace, cache.OwnsInPlace, key) || Owns(cache.ParseStandard, cache.OwnsStandard, key)));

    /// <summary>Whether the set drain of a group would throw on the key. The drain scans every set pattern of the scanned side of the group (the old side's on the source, the new side's on the destination), then asks each set of the group in registration order whether it owns a scanned key, and stops at the first that does. A key map or ownership predicate that throws before one owns the key fails the drain, so such a key is no set key and no foreign key, and an inventory must not let it pass for a key to approve.</summary>
    public static bool UnreadableBySet(IEnumerable<KeyMoveCache> caches, string key, bool destination = false) =>
        UnreadableSets(caches)(key, destination);

    /// <summary><see cref="UnreadableBySet"/> with the sets grouped once, in registration order, for an inventory that asks it for every key.</summary>
    public static Func<string, bool, bool> UnreadableSets(IEnumerable<KeyMoveCache> caches)
    {
        var groups = caches.Where(cache => cache.Kind == KeyMoveKind.Set).GroupBy(cache => cache.Group).Select(group => group.ToArray()).ToArray();
        return (key, destination) => Array.Exists(groups, group =>
            Array.Exists(group, cache => GlobPatterns.Matches(destination ? cache.StandardPattern : cache.InPlacePattern, key)) && DrainThrows(group, key, destination));
    }

    /// <summary>Whether a set cache of one of <paramref name="groups"/> claims a key by its key map, in place or on the new side. A set is no part of the key space the data claims read, so its claim is asked here; a map that cannot say counts as claiming.</summary>
    public static Func<string, bool> SetClaims(IEnumerable<KeyMoveCache> caches, IReadOnlyList<string> groups)
    {
        var sets = caches.Where(cache => cache.Kind == KeyMoveKind.Set && groups.Contains(cache.Group)).ToArray();
        return key => sets.Any(cache => Claims(cache.ParseInPlace, cache.OwnsInPlace, key) || Claims(cache.ParseStandard, cache.OwnsStandard, key));
    }

    /// <summary>Whether the key is a durability probe's, named and typed as <see cref="MoveKeyNames.DurabilityProbe"/> writes it, plain or under a slot tag.</summary>
    public static bool IsDurabilityProbe(string library, string logical, RedisType type)
    {
        const string record = "durable:";
        var prefix = library + MoveKeyNames.Keyspace + ":";
        if (type != RedisType.String || !logical.StartsWith(prefix, StringComparison.Ordinal))
        {
            return false;
        }

        var suffix = logical[prefix.Length..];
        if (suffix.StartsWith('{'))
        {
            var close = suffix.IndexOf("}:", StringComparison.Ordinal);
            if (close < 0 || !IsSlotTag(suffix[1..close]))
            {
                return false;
            }

            suffix = suffix[(close + 2)..];
        }

        if (!suffix.StartsWith(record, StringComparison.Ordinal))
        {
            return false;
        }

        var group = suffix[record.Length..];
        return MoveKeyNames.IsValidName(group) && ClaimGrammar.ValidGroup(group);
    }

    /// <summary>Whether the key is the mark of a server, which belongs to no group and counts as a claim record.</summary>
    public static bool IsMark(string library, string logical, RedisType type) => type == RedisType.Hash && logical == MoveKeyNames.MarkOf(library);

    public static string? StateGroup(string library, string logical) => TaggedGroup(library, logical, "}:state");

    public static string? LeaderGroup(string library, string logical) => TaggedGroup(library, logical, "}:lead");

    public static string? EnrollmentGroup(string library, string logical) => TaggedGroup(library, logical, "}:state:enrollment");

    public static string? DryRunGroup(string library, string logical) => TaggedGroup(library, logical, "}:dry");

    public static string? AllowedKeysGroup(string library, string logical) => TaggedGroup(library, logical, "}:allowed");

    public static string? ReverseDryRunGroup(string library, string logical) => TaggedGroup(library, logical, "}:dry:rev");

    /// <summary>The group of a versioned cache's version set, anchors or seed, named and typed as <see cref="MoveKeyNames"/> writes them, or null.</summary>
    public static string? VersionRecordGroup(string library, string logical, RedisType type)
    {
        var prefix = library + MoveKeyNames.Keyspace + ":{";
        if (!logical.StartsWith(prefix, StringComparison.Ordinal))
        {
            return null;
        }

        var close = logical.IndexOf("}:", prefix.Length, StringComparison.Ordinal);
        if (close <= prefix.Length)
        {
            return null;
        }

        var record = logical.AsSpan(close + 2);
        foreach (var (name, recordType) in VersionRecords)
        {
            if (type == recordType && record.StartsWith(name, StringComparison.Ordinal) && MoveKeyNames.IsValidName(record[name.Length..]))
            {
                var group = logical[prefix.Length..close];
                return ClaimGrammar.ValidGroup(group) ? group : throw new FormatException("Invalid group name in a version record key.");
            }
        }

        return null;
    }

    public static string? SlotControlGroup(string library, string logical)
    {
        var suffix = MoveRecordSuffix(library, logical);
        if (!suffix.StartsWith("ctl:", StringComparison.Ordinal))
        {
            return null;
        }

        var group = suffix[4..].ToString();
        return ClaimGrammar.ValidGroup(group) ? group : null;
    }

    /// <summary>The group whose witness checkpoint on the destination the key belongs to, or null.</summary>
    public static string? DestinationCheckpointGroup(string library, string logical)
    {
        var suffix = MoveRecordSuffix(library, logical);
        foreach (var record in DestinationCheckpoints)
        {
            if (suffix.StartsWith(record, StringComparison.Ordinal))
            {
                return suffix[record.Length..].ToString();
            }
        }

        return null;
    }

    /// <summary>Whether a key the classification took for the maintainer's lock or a quarantine hash is the maintainer's only with its own evidence, which the inventory then reads: a lease value at the lock, the owner marker in the hash. Every maintainer writes the lease, so a lock string is always proven; only a maintainer that writes owner markers has its hashes proven.</summary>
    public bool NeedsOwnerProof(InstanceSide side, RedisType type) =>
        ((side.IsDestination ? DestinationMaintainer : SourceMaintainer) is { Active: true } maintainer && (type == RedisType.String || maintainer.RequiresOwnerMarker)) ||
        (type == RedisType.String && ApplicationLockOn(side) is not null);

    /// <summary>Whether the name is the application maintainer's lock on this side and no maintainer the side runs names it: a key of that name is the lock only with the lease the inventory reads, and is classified as it was before when it has none.</summary>
    public bool IsApplicationLockOnly(InstanceSide side, string logical) =>
        ApplicationLockOn(side) == logical && !((side.IsDestination ? DestinationMaintainer : SourceMaintainer) is { Active: true } own && own.LockKey == logical);

    /// <summary>Whether a name under the owned prefix is one no cache claims, valid or in conflict, and no library record takes: only such a name, of a native type, may be left alone by an operator pattern.</summary>
    public bool IsUnclaimedName(InstanceSide side, string logical, RedisType type) =>
        type is not (RedisType.Unknown or RedisType.VectorSet) && side.IsOwnedLogicalKey(logical) && !Matches(PinnedPatterns, logical) &&
        ClassifyLibrary(side, logical, type) is null && !ClaimedAsAny(logical);

    /// <summary>Why an operator may not allow the key, given without the connector prefix, or null when it may be: a registered cache scans it on either side, a string, hash or set cache claims it, or it is a name of the library (a move or claim record, a stream, the node list, the maintainer's lock or quarantine). A key left out of the inventory must be one the move can never select.</summary>
    public string? AllowedKeyRefusal(InstanceSide side, string key)
    {
        // The application maintainer's keys are named here only by what the inventory reads of them, which a key the operator allows has not been shown to have: their names do not refuse an allowance.
        return ApplicationMaintainer is not null
            ? (this with { ApplicationMaintainer = null }).AllowedKeyRefusal(side, key)
            : UnselectableRefusal(side, key, CacheScanPatterns);
    }

    /// <summary>Why a key prefix may not be allowed: it starts, or is started by, a cache scan pattern, a cache claim or a library name; null when it may be.</summary>
    public string? AllowedPrefixRefusal(InstanceSide side, string prefix)
    {
        if (ApplicationMaintainer is not null)
        {
            return (this with { ApplicationMaintainer = null }).AllowedPrefixRefusal(side, prefix);
        }

        if (CacheScanPatterns?.Any(pattern => Related(GlobPatterns.Head(pattern), prefix)) == true)
        {
            return "cache_pattern";
        }

        if (ClaimedAsAny(prefix))
        {
            return "cache_claim";
        }

        return LibraryStarts(side).Any(start => Related(start, prefix)) ? "library_name" : null;
    }

    public InstanceKeyClass Classify(InstanceSide side, string logical, RedisType type, out string? owner)
    {
        owner = null;
        // The library writes its records with native types only, and the move reads them with native commands, so a module's type at a record name is invalid.
        var library = ClassifyLibrary(side, logical, type);
        if (library is { } known)
        {
            return type is RedisType.Unknown or RedisType.VectorSet ? InstanceKeyClass.Invalid : known;
        }

        var pinned = Matches(PinnedPatterns, logical);
        var ownedData = !pinned && side.IsOwnedLogicalKey(logical);
        if (ownedData)
        {
            owner = FinalOwner(logical, type);
            if (owner is not null)
            {
                return InstanceKeyClass.Data;
            }
        }

        // The acknowledgements of a group that is registered no longer are still the router's own, and expire by themselves.
        if (!side.IsDestination && type == RedisType.Hash && RouterAckName?.Invoke(logical) == true)
        {
            return InstanceKeyClass.RouterRecord;
        }

        // What would be foreign or invalid may be an in-place key of a registered cache that no scan of the move can select, or an orphan that nothing claims: either stays on the source and is never read by the mover.
        if (ClassifyLeftover(side, logical, type, pinned, ownedData, out var leftoverOwner) is { } leftover)
        {
            owner = leftoverOwner;
            return leftover;
        }

        return ownedData ? InstanceKeyClass.Invalid : InstanceKeyClass.ForeignSource;
    }

    /// <summary>Whether a name wrapped as a whole in a hash tag is an accepted foreign key, judged by the name inside the tag. Such a key is never data of the move, and any doubt about the name keeps it foreign.</summary>
    public bool AcceptsWrapped(InstanceSide side, string inner, RedisType type) =>
        !side.IsDestination && FinalScanPatterns is not null && InPlaceOwnership(side, inner) is (null, false) &&
        IsAcceptedForeign(side, inner, type, Matches(PinnedPatterns, inner));

    private static bool IsSlotTag(string tag) => tag.Length is > 0 and <= SlotTags.MaxLength && SlotTags.For(HashSlot.Of(tag)) == tag;

    // A cache that excludes a key by its ownership predicate does not claim it, as the drain gate reads it; a parser or predicate that throws leaves the key claimed.
    // The string and hash caches of every group that claim the name, whatever is stored there.
    private static int ClaimsOfAnyType(IGroupKeySpace space, string group, string key) =>
        space.Inspect(group, MoveSide.Standard, key, kind: null, includeUnversionedStandard: true).Owners.Count;

    // The set caches that scan the name and take it on that side; a map that throws counts as a claim.
    private static IEnumerable<KeyMoveCache> ClaimingSets(IReadOnlyList<KeyMoveCache> caches, string key) =>
        caches.Where(cache => cache.Kind == KeyMoveKind.Set &&
            ((GlobPatterns.Matches(cache.StandardPattern, key) && Claims(cache.ParseStandard, cache.OwnsStandard, key)) ||
                (GlobPatterns.Matches(cache.InPlacePattern, key) && Claims(cache.ParseInPlace, cache.OwnsInPlace, key))));

    private static bool Claims(Func<string, string?> parse, Func<string, bool>? owns, string key)
    {
        try
        {
            return parse(key) is not null && owns?.Invoke(key) != false;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return true;
        }
    }

    private static bool Owns(Func<string, string?> parse, Func<string, bool>? owns, string key)
    {
        try
        {
            return parse(key) is not null && owns?.Invoke(key) != false;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return false;
        }
    }

    // The drain's own order: each set of the group is asked until one owns the key, and a throw on the way fails it.
    private static bool DrainThrows(IEnumerable<KeyMoveCache> sets, string key, bool destination)
    {
        foreach (var cache in sets)
        {
            try
            {
                if (destination ? cache.ParseStandard(key) is not null && cache.OwnsStandard?.Invoke(key) != false : cache.ParseInPlace(key) is not null && cache.OwnsInPlace?.Invoke(key) != false)
                {
                    return false;
                }
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                return true;
            }
        }

        return false;
    }
    private static bool IsWriteDeadline(string library, string logical)
    {
        var suffix = logical.IndexOf(MoveKeyNames.WriteDeadlineSuffix, StringComparison.Ordinal);
        return suffix >= 0 && MoveKeyNames.IsNonce(logical.AsSpan(suffix + MoveKeyNames.WriteDeadlineSuffix.Length)) &&
            TaggedGroup(library, logical[..(suffix + 1)], "}") is not null;
    }

    private static string? TaggedGroup(string library, string logical, string suffix)
    {
        var prefix = library + MoveKeyNames.Keyspace + ":{";
        if (!logical.StartsWith(prefix, StringComparison.Ordinal) || !logical.EndsWith(suffix, StringComparison.Ordinal) ||
            logical.Length <= prefix.Length + suffix.Length)
        {
            return null;
        }

        var group = logical[prefix.Length..^suffix.Length];
        return ClaimGrammar.ValidGroup(group) ? group : throw new FormatException("Invalid group name in a move state key.");
    }

    private static bool IsTransferRecord(InstanceSide side, string key, RedisType type)
    {
        const string move = MoveKeyNames.Keyspace + ":";
        if (key.StartsWith(move, StringComparison.Ordinal) && side.IsOwnedLogicalKey(key[move.Length..]))
        {
            return true;
        }

        if (ReservedKeys.TryStagedKey(key, out var dataKey) && side.IsOwnedLogicalKey(dataKey))
        {
            return true;
        }

        var suffix = MoveRecordSuffix(side.LibraryPrefix, key);

        // A cache may be named tokens or contract: its version records are move records, whose group is validated with them.
        foreach (var (name, recordType) in VersionRecords)
        {
            if (type == recordType && suffix.StartsWith(name, StringComparison.Ordinal))
            {
                return false;
            }
        }

        return suffix.StartsWith("g:", StringComparison.Ordinal) || suffix.StartsWith("l:", StringComparison.Ordinal) ||
            suffix.StartsWith("s:", StringComparison.Ordinal) || suffix.StartsWith("key:", StringComparison.Ordinal) ||
            suffix.EndsWith(":tokens", StringComparison.Ordinal) || suffix.EndsWith(":contract", StringComparison.Ordinal);
    }

    private static ReadOnlySpan<char> MoveRecordSuffix(string libraryPrefix, string key)
    {
        var prefix = libraryPrefix + MoveKeyNames.Keyspace + ":";
        if (!key.StartsWith(prefix, StringComparison.Ordinal))
        {
            return default;
        }

        var suffix = key.AsSpan(prefix.Length);
        if (suffix.StartsWith("{", StringComparison.Ordinal))
        {
            var end = suffix.IndexOf("}:", StringComparison.Ordinal);
            if (end < 0)
            {
                return default;
            }

            suffix = suffix[(end + 2)..];
        }

        return suffix;
    }

    // The type the maintainer writes under this name: a string for its lock, a hash for a quarantine; null when the name is neither.
    private static RedisType? MaintainerTypeOf(MaintainerKeys? maintainer, InstanceSide side, string key)
    {
        if (maintainer is not { Active: true })
        {
            return null;
        }

        if (key == maintainer.LockKey)
        {
            return RedisType.String;
        }

        return maintainer.IsQuarantineKey(key, side.ConnectionPrefix) ? RedisType.Hash : null;
    }

    private static bool Related(string first, string second) =>
        first.StartsWith(second, StringComparison.Ordinal) || second.StartsWith(first, StringComparison.Ordinal);

    private static bool Matches(IReadOnlyList<string>? patterns, string key) =>
        patterns is not null && patterns.Any(pattern => GlobPatterns.Matches(pattern, key));

    private static InstanceKeyClass ClassifyMoveRecord(string prefix, string key, RedisType type)
    {
        if (type == RedisType.String && IsWriteDeadline(prefix, key))
        {
            return InstanceKeyClass.WriteDeadline;
        }

        // A state record of the wrong type is a conflict with the move, not one of its records.
        if (type != RedisType.Hash && key.StartsWith(prefix + MoveKeyNames.Keyspace + ":{", StringComparison.Ordinal) && key.EndsWith("}:state", StringComparison.Ordinal))
        {
            return InstanceKeyClass.Invalid;
        }

        return MoveRecordSuffix(prefix, key).StartsWith("ctl:", StringComparison.Ordinal) ? InstanceKeyClass.SlotControl : InstanceKeyClass.Control;
    }

    /// <summary>The leftover class of a key that is no data key, or null. A key outside the data affix that no cache claims is, when foreign keys are accepted, a foreign leftover. A key an in-place pattern of a registered string or hash cache matches and the cache claims is that cache's in-place leftover; otherwise a key under the data affix that no cache claims is an unclaimed leftover. Either may stay on the source only if no scan of the move can ever select it: no final-format pattern matches it, no cache or set claims it, it is no name of the library, and its type is native. A destination tolerates none, and an unclaimed leftover needs a registration that gives its final-format patterns.</summary>
    private InstanceKeyClass? ClassifyLeftover(InstanceSide side, string logical, RedisType type, bool pinned, bool ownedData, out string? owner)
    {
        owner = null;
        var (cache, failed) = pinned ? (null, false) : InPlaceOwnership(side, logical);
        if (cache is not null)
        {
            owner = cache;
            return LeavesTheSource(side, logical, type) ? InstanceKeyClass.InPlaceLeftover : null;
        }

        // A parser or predicate that failed cannot rule the key out, so the key is a claimed one and no orphan.
        if (failed || side.IsDestination || FinalScanPatterns is null)
        {
            return null;
        }

        if (ownedData)
        {
            return LeavesTheSource(side, logical, type) ? InstanceKeyClass.UnclaimedLeftover : null;
        }

        return IsAcceptedForeign(side, logical, type, pinned) ? InstanceKeyClass.ForeignLeftover : null;
    }

    // A pinned name under the data affix is not owned data, yet no foreign key either. A reserved name is the library's, another router's records included.
    private bool IsAcceptedForeign(InstanceSide side, string logical, RedisType type, bool pinned) =>
        AcceptForeignKeys && !pinned && !side.IsOwnedLogicalKey(logical) && !ReservedKeys.IsReserved(side.LibraryPrefix, logical) &&
        LeavesTheSource(side, logical, type);

    private bool LeavesTheSource(InstanceSide side, string logical, RedisType type) =>
        NativeTypes.Contains(type) && UnselectableRefusal(side, logical, FinalScanPatterns) is null;

    // Each matching pattern is asked once per key, with three outcomes: a cache claims the key, every matching cache rejects it, or a key map or ownership predicate failed before any cache claimed it.
    private (string? Cache, bool Failed) InPlaceOwnership(InstanceSide side, string logical)
    {
        if (side.IsDestination || InPlaceLeftoverPatterns is not { Count: > 0 } patterns)
        {
            return (null, false);
        }

        var failed = false;
        foreach (var entry in patterns.Where(entry => GlobPatterns.Matches(entry.Pattern, logical)))
        {
            try
            {
                if (entry.Claims?.Invoke(logical) != false)
                {
                    return (entry.Cache, failed);
                }
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                failed = true;
            }
        }

        return (null, failed);
    }

    /// <summary>Why a scan of the move could select the key, or null when none can: it matches one of <paramref name="scanPatterns"/>, a cache claims it, or it is a name of the library. The refusal of an allowed key and the safety test of a leftover differ only in the patterns they hold the key against.</summary>
    private string? UnselectableRefusal(InstanceSide side, string key, IReadOnlyList<string>? scanPatterns)
    {
        if (Matches(scanPatterns, key))
        {
            return "cache_pattern";
        }

        if (ClaimedAsAny(key))
        {
            return "cache_claim";
        }

        // The physical name is rebuilt with the connector prefix: when that is the library's own, a name outside the library prefix still lands on a raw record of the move.
        // With no stack writing Redis Streams, a stream of the namespace is another writer's: its name is the operator's to allow, by its exact entry.
        try
        {
            return NativeTypes.Any(type => ClassifyLibrary(side, key, type) is not null) ? "library_name" : null;
        }
        catch (FormatException)
        {
            // A reserved name with a malformed group is no key an operator may allow; it is refused, not thrown.
            return "malformed_library_name";
        }
    }

    // A cutover record of the router counts only with its Redis type. The record of a group outside the move is written only on the destination,
    // so this takes none on the source; Classify recognises an acknowledgement hash of the router's scope there.
    private InstanceKeyClass? ClassifyRouterRecord(InstanceSide side, string key, RedisType type)
    {
        if ((RouterRecords is not null && RouterRecords.TryGetValue(key, out var expected)) ||
            (side.IsDestination && DestinationOnlyRecords is not null && DestinationOnlyRecords.TryGetValue(key, out expected)))
        {
            return type == expected ? InstanceKeyClass.RouterRecord : InstanceKeyClass.Invalid;
        }

        return null;
    }

    // The maintainer's lock by its exact name and its quarantine hashes by the library's reserved marker, so no application key is taken for either.
    private InstanceKeyClass? ClassifyMaintainer(InstanceSide side, string key, RedisType type)
    {
        // The names first, which is cheap; only a key with one of them has its ownership looked at.
        // The application's own maintainer ran on a source before the move, and its lock and quarantine hashes are still there, under the names its key strategy gives them.
        var own = MaintainerTypeOf(side.IsDestination ? DestinationMaintainer : SourceMaintainer, side, key);
        var expected = own ?? MaintainerTypeOf(ApplicationMaintainerOn(side), side, key);

        // A key a cache claims, rightly or in conflict with another, is not exempt: a custom key map cannot hide cache data or an ambiguity behind the maintainer's names. A cache of either supported kind counts, whatever type the key has now, since the move would write its own kind over it.
        if (expected is null || ClaimedAs(key, RedisType.String) || ClaimedAs(key, RedisType.Hash))
        {
            return null;
        }

        if (type == expected)
        {
            return InstanceKeyClass.Maintainer;
        }

        // The name alone does not make a key the application maintainer's: another application's key may be there, so it keeps its classification unless it has the maintainer's type, and for the lock the lease the inventory reads.
        return own is null ? null : InstanceKeyClass.Invalid;
    }

    // The application's maintainer on a source, whichever connector the move reaches it by: the application's key strategy renders its keys as the router renders its own.
    private MaintainerKeys? ApplicationMaintainerOn(InstanceSide side) =>
        !side.IsDestination && ApplicationMaintainer is { Active: true } application ? application : null;

    private string? ApplicationLockOn(InstanceSide side) => ApplicationMaintainerOn(side)?.LockKey;

    // The literal start of each name family ClassifyLibrary takes, for this side.
    private IEnumerable<string> LibraryStarts(InstanceSide side)
    {
        yield return MoveKeyNames.Keyspace + ":";
        yield return side.LibraryPrefix + MoveKeyNames.Keyspace + ":";
        yield return side.LibraryPrefix + MoveKeyNames.ClaimKeyspace + ":";
        foreach (var pattern in (StreamPatterns ?? []).Concat(SetPatterns ?? []).Concat(LockPatterns ?? []))
        {
            yield return GlobPatterns.Head(pattern);
        }

        foreach (var name in (RouterRecords?.Keys ?? []).Concat(side.IsDestination ? DestinationOnlyRecords?.Keys ?? [] : []))
        {
            yield return name;
        }

        if (NodeListKey is not null)
        {
            yield return NodeListKey;
        }

        if ((side.IsDestination ? DestinationMaintainer : SourceMaintainer) is { } maintainer)
        {
            yield return maintainer.LockKey;
            yield return maintainer.QuarantineHead;
        }
    }

    // A cache of any kind a move supports may own the name, so what is stored there now does not decide.
    private bool ClaimedAsAny(string key) => ClaimedAs(key, RedisType.String) || ClaimedAs(key, RedisType.Hash) || ClaimedAs(key, RedisType.Set);

    private bool ClaimedAs(string key, RedisType type) => CacheClaims?.Invoke(key, type) ?? FinalOwner(key, type) is not null;

    // Every classification path asks whether a stream name is the library's here, so the allowance, the unclaimed check and the inventory agree.
    private InstanceKeyClass? ClassifyLibrary(InstanceSide side, string key, RedisType type) =>
        IsMark(side.LibraryPrefix, key, type) ? InstanceKeyClass.Claim : ClassifyReserved(side, key, type) ?? ClassifyMoveSpace(side.LibraryPrefix, key, type, StreamNamesOwned?.Invoke() ?? true, side.IsDestination);

    private InstanceKeyClass? ClassifyReserved(InstanceSide side, string key, RedisType type)
    {
        if (IsTransferRecord(side, key, type))
        {
            return InstanceKeyClass.TransferRecord;
        }

        if (ClassifyRouterRecord(side, key, type) is { } record)
        {
            return record;
        }

        if (key == NodeListKey)
        {
            return type == RedisType.Hash ? InstanceKeyClass.NodeList : InstanceKeyClass.Invalid;
        }

        if (ClassifyMaintainer(side, key, type) is { } maintainer)
        {
            return maintainer;
        }

        return Matches(LockPatterns, key) ? InstanceKeyClass.Lock : null;
    }

    private InstanceKeyClass? ClassifyMoveSpace(string prefix, string key, RedisType type, bool streamNames, bool destination)
    {
        if (key.StartsWith(prefix + MoveKeyNames.Keyspace + ":", StringComparison.Ordinal))
        {
            return ClassifyMoveRecord(prefix, key, type);
        }

        if (key.StartsWith(prefix + MoveKeyNames.ClaimKeyspace + ":", StringComparison.Ordinal))
        {
            return InstanceKeyClass.Claim;
        }

        if (streamNames && Matches(StreamPatterns, key))
        {
            return type == RedisType.Stream ? InstanceKeyClass.Stream : InstanceKeyClass.Invalid;
        }

        // A scan pattern only finds candidates: the set's own key map and ownership predicate confirm them, as the drain gate reads its sets.
        if (Matches(SetPatterns, key))
        {
            // A map that throws on the key makes the drain gate fail on it too, so it is a conflict to resolve before the move, not a foreign key to approve.
            if (SetUnreadable?.Invoke(key, destination) == true)
            {
                return InstanceKeyClass.Invalid;
            }

            if (SetOwned?.Invoke(key) ?? true)
            {
                return type == RedisType.Set ? InstanceKeyClass.Set : InstanceKeyClass.Invalid;
            }
        }

        return null;
    }
}
