namespace UiPath.Caching.KeyMove;

/// <summary>What the registered caches of a group say about their keys, in logical names with no connector prefix.</summary>
internal interface IGroupKeySpace
{
    /// <summary>The minimum remaining life of a key the mover moves, when neither the cache nor its group says otherwise.</summary>
    static readonly TimeSpan DefaultMoveMinTtl = TimeSpan.FromMinutes(10);

    /// <summary>Glob patterns that together cover every key of the group's caches on <paramref name="side"/>, each starting with the library prefix of the keys.</summary>
    IReadOnlyList<string> Patterns(string group, MoveSide side);

    /// <summary>The glob patterns of one cache's keys on <paramref name="side"/>, each starting with the library prefix; empty for a cache that is not registered in the group.</summary>
    IReadOnlyList<string> PatternsOf(string group, string cacheId, MoveSide side);

    /// <summary>The registered caches that own the key, restricted to the given Redis type when supplied.</summary>
    IReadOnlyList<string> OwnersOf(string group, MoveSide side, string key, KeyMoveKind? kind = null);

    /// <summary>Returns owner names and names in the group with foreign or unreadable keys.</summary>
    (IReadOnlyList<string> Owners, IReadOnlyList<string> Blockers) Inspect(string group, MoveSide side, string key, KeyMoveKind? kind = null);

    /// <summary>False when the key's owner maps it to a destination outside the namespace or onto a reserved key, which is a defect of the registration, not a class a mover may skip.</summary>
    bool HasValidDestination(string group, MoveSide side, string cacheId, string key);

    /// <summary>The key maps to the other side and its class is not one the mover skips, so a pass would still move it; a live <paramref name="timeToLive"/> below the cache's minimum, going forward, is the short class the mover leaves.</summary>
    bool IsMovable(string group, MoveSide side, string cacheId, string key, TimeSpan? timeToLive);

    /// <summary>A cache of the group that stores hashes owns <paramref name="pattern"/>, so the mover scans it for hashes.</summary>
    bool HoldsHashes(string group, MoveSide side, string pattern);

    /// <summary>A cache of the group that stores strings, or none at all, owns <paramref name="pattern"/>, so the mover scans it for strings.</summary>
    bool HoldsStrings(string group, MoveSide side, string pattern);

    /// <summary>K2 or K2N: the caller key that the cache reads from <paramref name="key"/> on <paramref name="side"/>; null when the cache does not read it.</summary>
    string? CallerKeyOf(string group, MoveSide side, string cacheId, string key);

    /// <summary>What the cache stores under each key, so the inventory asks for the right length without guessing from an error.</summary>
    KeyMoveKind KindOf(string group, string cacheId);

    /// <summary>The longest <c>MaxSourceTtl</c> of the cache, for the canary; null when unknown.</summary>
    TimeSpan? MaxSourceTtl(string group, string cacheId);

    /// <summary>The remaining life below which the mover leaves a key of the cache to its next read: the cache's own value, else its group's, else <see cref="DefaultMoveMinTtl"/>; zero moves every key.</summary>
    TimeSpan MoveMinTtl(string group, string cacheId);
}
