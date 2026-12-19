namespace UiPath.Caching.Migration;

public sealed class RouterCacheRegistration<T>
    where T : class
{
    private Func<string, string>? _redisKey;

    public required string Name { get; init; }

    public required string Group { get; init; }

    /// <summary>Also supplies the library route's storage while the keys stay in place (<see cref="IInPlaceSourceCache{T}"/>). Null registers no source, which needs <see cref="WithoutSource"/>, for a group whose keys have moved: the library route of a key move group's cache then attaches only once the group is Done and swept, and until then the start fails with a message naming the cache and the group and the router stays in bypass. A call that takes the source path finds the source unavailable: a read misses, and a write returns <c>NotSent</c> in bypass. <see cref="IRouter.ClearAsync"/> throws <see cref="NotSupportedException"/> for such a cache, as the router clears keys only through its source.</summary>
    public ISourceCache<T>? Source { get; init; }

    /// <summary>Registers the cache with no <see cref="Source"/>, on purpose, for a group whose keys have moved. A null source without it, or the flag with a source, is refused when the cache is added, so a forgotten source does not become a cache that misses on every source path. A key move cannot be started on a group that has such a cache, since a node that restarted during it could not attach the cache.</summary>
    public bool WithoutSource { get; init; }

    /// <summary>The fail-safe policy for expired snapshots from an in-place source. Factory fallback requires <see cref="CachePolicy.FailSafeEnabled"/> and <see cref="CachePolicy.FailSafeDistributedEnabled"/>, plain reads also <see cref="CachePolicy.FailSafeAllowStaleReads"/>, and factory timeouts from this policy apply to single-key calls that observed a stale candidate.</summary>
    public CachePolicy? SourcePolicy { get; init; }

    /// <summary>The caller key to the full Redis key text, used verbatim on the library path.</summary>
    public required Func<string, string> RedisKey { get => _redisKey!; init => _redisKey = value; }

    /// <summary>Longest a local copy lives; zero means no local copy.</summary>
    public TimeSpan LocalCap { get; init; }

    /// <summary>Maximum scan time for an in-place Clear. Null uses five minutes. A caller token can cancel the scan sooner.</summary>
    public TimeSpan? ClearScanTimeout { get; init; }

    /// <summary>The lifetime of a write that names none; null means no expiry.</summary>
    public TimeSpan? DefaultExpiry { get; init; }

    /// <summary>For a cache whose older client puts a type version in its keys: the version of this process, read once when the router is built. The key map writes it into the key as the older client does; the router's events and topic take the name <c>{Name}@{version}</c>, so a peer on another version does not hear them, while the group, the predicate and the telemetry keep <see cref="Name"/>.</summary>
    public Func<string>? Version { get; init; }

    /// <summary>The format for standard keys in the application namespace, without the connector prefix.</summary>
    /// <remarks>Required with <see cref="Version"/>, and it must declare a <c>version</c> part. With the own version, after the prefix <see cref="RedisKey"/> puts before it, it gives the key <see cref="RedisKey"/> gives; with another live version it gives that version's key, which a delete removes too.</remarks>
    public IStandardKeyFormat? StandardKeyFormat { get; init; }

    /// <summary>The current values in the format's declared order, leaving the version to <see cref="Version"/>.</summary>
    public StandardKeyParts Parts { get; init; }

    /// <summary>The version of the release before this one, which a delete also covers until the version ages out; set it in the first versioned release.</summary>
    public string? PreviousVersion { get; init; }

    /// <summary>A null the source stores is a hit, as the older client reads it, on both paths and in the local tier; the source reports it as <c>new SourceRead&lt;T&gt;(ReadOutcome.Found, null)</c>. A null from a factory is still not stored.</summary>
    public bool CacheNulls { get; init; }

    /// <summary>How long after a write of unknown outcome the key stays off the local tier before its second eviction.</summary>
    public TimeSpan PendingWindow { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>The codecs and key maps of the key move forms; without them the cache keeps the router's per-group path whatever its group's state.</summary>
    internal KeyMoveBinding<T>? KeyMove { get; init; }

    /// <summary>The keyspace the router reserved for the stack, once the registration is added to a builder; null before.</summary>
    internal StackReservedKeyspace? Reserved { get; private set; }

    /// <summary>A copy of this registration whose key map refuses a key in <paramref name="reserved"/>, so the caller's own registration is left as it is and a registration given to two builders is guarded by each separately.</summary>
    internal RouterCacheRegistration<T> WithReservedKeys(StackReservedKeyspace reserved)
    {
        var copy = (RouterCacheRegistration<T>)MemberwiseClone();
        var map = RedisKey;
        copy._redisKey = key => reserved.Check(Name, map(key));
        copy.Reserved = reserved;
        return copy;
    }
}
