namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What the registered caches of a group say about their keys, in logical names with no connector prefix.</summary>
internal interface IGroupKeySpace
{
    /// <summary>The minimum remaining life of a key the mover moves, when neither the cache nor its group says otherwise.</summary>
    static readonly TimeSpan DefaultMoveMinTtl = TimeSpan.FromMinutes(10);

    /// <summary>Glob patterns that together cover every key of the group's caches on <paramref name="side"/>, each starting with the library prefix of the keys.</summary>
    IReadOnlyList<string> Patterns(string group, MoveSide side);

    /// <summary>The glob patterns of one cache's keys on <paramref name="side"/>, each starting with the library prefix; empty for a cache that is not registered in the group.</summary>
    IReadOnlyList<string> PatternsOf(string group, string cacheId, MoveSide side);

    /// <summary>The names of the caches registered in the group.</summary>
    IReadOnlyList<string> CacheIds(string group);

    /// <summary>Whether this group needs a primary read and fresh adverts to settle another version's keys.</summary>
    bool ChecksVersions(string group);

    Task<VersionEvidence?> ReadVersionEvidenceAsync(string group, CancellationToken cancellationToken);

    IGroupKeySpace WithVersionEvidence(VersionEvidence evidence, bool confirmDead = false);

    bool HasMissingAnchor(string cacheId);

    /// <summary>The registered caches that own the key, restricted to the given Redis type when supplied.</summary>
    IReadOnlyList<string> OwnersOf(string group, MoveSide side, string key, KeyMoveKind? kind = null);

    /// <summary>The string and hash caches of every group that own the standard key or may own it: a cache whose key map or predicate fails on the key, or whose version of it is not settled, counts, also beside an owner.</summary>
    IReadOnlyList<string> ClaimantsOf(string standardKey);

    /// <summary>Inspects ownership and retains the parsed caller key for mapping to the other side.</summary>
    KeyInspection Inspect(string group, MoveSide side, string key, KeyMoveKind? kind = null, bool includeUnversionedStandard = false);

    /// <summary>Inspects in-place ownership and round-tripping for the done sweep without reading the stored value.</summary>
    KeyInspection InspectForSweep(string group, string key);

    /// <summary>The caches that also claim <paramref name="key"/> as live data a purge of it as a standard key would delete: any registered cache, those in <paramref name="standardOwners"/> too, whose in-place key map reads the key and gives the same key back in any version, any registered cache but those in <paramref name="standardOwners"/> that reads it as an in-place key by its predicate or its parser, and any registered set on either side.</summary>
    IReadOnlyList<string> InPlaceOwnersOf(string key, IReadOnlyList<string> standardOwners);

    /// <summary>Returns the patterns needed to check for blockers beyond the ordinary source scan.</summary>
    IReadOnlyList<string> AdditionalBlockerPatterns(string group, MoveSide source, IReadOnlyList<string> cacheIds, MoveSide scanSide);

    /// <summary>False when the key's owner maps it to a destination outside the namespace or onto a reserved key, which is a defect of the registration, not a class a mover may skip.</summary>
    bool HasValidDestination(string group, MoveSide side, string cacheId, string key);

    /// <summary>The key maps to the other side and its class is not one the mover skips, so a pass would still move it; a live <paramref name="timeToLive"/> below the cache's minimum, going forward, is the short class the mover leaves.</summary>
    bool IsMovable(string group, MoveSide side, string cacheId, string key, TimeSpan? timeToLive);

    /// <summary>A cache of the group that stores hashes owns <paramref name="pattern"/>, so the mover scans it for hashes.</summary>
    bool HoldsHashes(string group, MoveSide side, string pattern);

    /// <summary>A cache of the group that stores strings, or none at all, owns <paramref name="pattern"/>, so the mover scans it for strings.</summary>
    bool HoldsStrings(string group, MoveSide side, string pattern);

    /// <summary>The cache's standard key kind.</summary>
    KeyMoveKind KindOf(string group, string cacheId);

    /// <summary>The longest <c>MaxSourceTtl</c> of the cache, for the canary; null when unknown.</summary>
    TimeSpan? MaxSourceTtl(string group, string cacheId);

    /// <summary>The remaining life below which the mover leaves a key of the cache to its next read: the cache's own value, else its group's, else <see cref="DefaultMoveMinTtl"/>; zero moves every key.</summary>
    TimeSpan MoveMinTtl(string group, string cacheId);
}
