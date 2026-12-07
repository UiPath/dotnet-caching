namespace UiPath.Caching;

/// <summary>
/// Per-cache-instance settings resolved by <see cref="ICachePolicyFactory"/>. Each
/// <see cref="ICache{T}"/> / <see cref="IHashCache{T}"/> binds a policy by name at construction.
/// A field set to <c>null</c> always means "inherit from the next level down" (named policy →
/// default policy → library default); to explicitly disable a feature, set the relevant boolean
/// to <c>false</c>.
/// </summary>
public sealed class CachePolicy
{
    /// <summary>The floor under <see cref="DistributedExpiration"/> and the providers' <c>DefaultExpiration</c>: the L2 lifetime a write takes when nothing else names one.</summary>
    /// <remarks>
    /// Omission never means "forever"; ask for unbounded with <see cref="TimeSpan.MaxValue"/>. Applied on the write paths and
    /// not merged into the resolved policy, so "nothing configured" stays observable as <see langword="null"/>.
    /// </remarks>
    public static readonly TimeSpan DefaultDistributedExpiration = TimeSpan.FromHours(1);

    /// <summary>
    /// Per-policy L1 (in-memory tier) cap. Applied at <c>SetAsync</c> / <c>GetOrAddAsync</c> write
    /// time when the L2 is connected, falling back to <see cref="IMultilayerCacheOptions.LocalMaxExpiration"/>
    /// if null. L1 effective TTL is <c>min(entry.Expiration, LocalExpiration)</c>. Naming aligns
    /// with .NET HybridCache's Local/Distributed tier vocabulary.
    /// </summary>
    public TimeSpan? LocalExpiration { get; init; }

    /// <summary>
    /// Per-policy L1 cap used when the L2 is disconnected (connection monitor reports unhealthy).
    /// Falls back to <see cref="IMultilayerCacheOptions.LocalMaxExpirationDisconnected"/> if null.
    /// </summary>
    public TimeSpan? LocalExpirationDisconnected { get; init; }

    /// <summary>The L1 cap for a copy kept from a read of the L2 (a cold read, a get-or-add found in the L2, a reread after a peer's write): the copy lives for the entry's remaining L2 life, capped by this, whatever the write-time <see cref="LocalExpiration"/>. <see cref="TimeSpan.MaxValue"/> leaves only the remaining life. While the L2 is disconnected the smaller of <see cref="LocalExpirationDisconnected"/> and this applies. <c>null</c> uses <see cref="LocalExpiration"/> (default).</summary>
    public TimeSpan? LocalExpirationOnRead { get; init; }

    /// <summary>Upper bound on a random duration, uniform in <c>[0, LocalJitterMaxDuration)</c>, added to the L1 cap (<see cref="LocalExpiration"/>, <see cref="LocalExpirationOnRead"/> or <c>LocalMaxExpiration</c>) each time a copy is kept while the L2 is connected, so copies kept together do not all expire together. A copy never outlives its entry's own expiration, a zero cap stays zero, and the disconnected cap is not jittered. <see cref="JitterMaxDuration"/> jitters the L2 only. <c>null</c> or zero disables it (default).</summary>
    public TimeSpan? LocalJitterMaxDuration { get; init; }

    /// <summary>
    /// Per-policy L2 lifetime. Used as the entry expiration on <c>SetAsync</c> / <c>GetOrAddAsync</c>
    /// when the caller doesn't pass an explicit <c>expiration</c> argument, falling back to
    /// <see cref="ICacheOptions.DefaultExpiration"/>. Also drives the rehydrate trigger's "Duration"
    /// for soft-TTL math.
    /// </summary>
    public TimeSpan? DistributedExpiration { get; init; }

    public TimeSpan? FactoryTimeout { get; init; }

    /// <summary>Single-key <c>SetAsync</c> and the fill after a <c>GetOrAdd</c> miss return after the local write; the distributed write (and a set's broadcast) follows detached. <c>null</c> inherits (default off).</summary>
    public bool? BackgroundDistributedWrite { get; init; }

    /// <summary>Keeps the local copy on a peer's write and refreshes it from the inner tier in the background, if a local hit read it since it was stored and within the local expiration; any other copy is dropped. <c>null</c> inherits (default on).</summary>
    public bool? RefreshLocalOnPeerWrite { get; init; }

    /// <summary>For this long after the first peer write a held copy misses, a refresh that could not settle (a peer wrote again, a key sharing the stripe changed under the read, the read timed out or waited past the cache <c>Timeout</c>) is read again and the copy stays served, instead of being dropped to a read of the inner tier. Trades staleness of at most this plus two cache <c>Timeout</c>s for no inner read on the request path. Zero drops after one re-read, as before. A failed read, a key gone from the inner tier and a peer's removal still drop at once. <c>null</c> inherits (default 100 ms).</summary>
    public TimeSpan? RefreshLocalRetryWindow { get; init; }

    /// <summary>
    /// Upper bound on the random duration added to the L2 (distributed) expiration at write time —
    /// uniform random in <c>[0, JitterMaxDuration)</c> added to the resolved write duration on
    /// <c>SetAsync</c> / <c>GetOrAddAsync</c> / <c>RefreshAsync</c>. The resolved write duration is
    /// <see cref="DistributedExpiration"/> or, if null, <c>IMultilayerCacheOptions.DefaultExpiration</c>.
    /// Applies only when the caller does not pass an explicit <c>expiration</c> argument (caller-supplied
    /// values are honored exactly). Spreads cluster-wide expirations after bulk writes (e.g. deploy
    /// warm-up). The L1 cap (<see cref="LocalExpiration"/> /
    /// <c>IMultilayerCacheOptions.LocalMaxExpiration</c>) is unaffected in the typical case where it is
    /// less than or equal to the resolved L2 duration; if the L1 cap is configured longer, the L2 entry's
    /// jittered absolute expiration flows through to the in-memory entry's absolute expiration — per-node
    /// only, no cluster-sync concern. Bulk <c>SetAsync(KeyValuePair[])</c> writes share a single jittered
    /// TTL across the batch (one draw per call), which still spreads expirations across nodes but does
    /// not vary within the batch. <c>null</c> or <see cref="TimeSpan.Zero"/> disables jitter. A
    /// <c>JitterMaxDuration</c> larger than <see cref="DistributedExpiration"/> is accepted but produces
    /// wildly skewed TTLs — pick a value smaller than the typical lifetime.
    /// </summary>
    public TimeSpan? JitterMaxDuration { get; init; }

    /// <summary>
    /// Master switch for proactive background refresh. Rehydration fires only when this is
    /// <c>true</c> <em>and</em> <see cref="Rehydrate"/> carries tuning settings. <c>null</c>
    /// inherits from the next level down (default <em>off</em>).
    /// </summary>
    public bool? RehydrateEnabled { get; init; }

    /// <summary>
    /// Rehydrate tuning. Merged whole-object: a named policy that sets <c>Rehydrate</c> replaces the
    /// default's <c>Rehydrate</c> entirely (no per-field merge). To override a single field like
    /// <see cref="RehydrateOptions.Threshold"/>, redeclare the full <see cref="RehydrateOptions"/>
    /// in the named policy. (Compare with <see cref="Lock"/>, which is field-level merged.)
    /// </summary>
    public RehydrateOptions? Rehydrate { get; init; }

    /// <summary>When a <c>GetOrAdd</c> generator throws, or runs past <see cref="FailSafeTimeout"/>, returns the value this node last held for the key instead. Multilayer caches only (<c>InMemoryRedis</c>, <c>InMemory</c>); batch calls and hash caches do not serve it. <c>null</c> inherits (default off).</summary>
    public bool? FailSafeEnabled { get; init; }

    /// <summary>How long after it expires locally a value can still be returned by fail-safe. <c>null</c> inherits (default 1 day).</summary>
    public TimeSpan? FailSafeMaxStaleAge { get; init; }

    /// <summary>After fail-safe returns a value, how long a <c>GetOrAdd</c> of the key keeps returning it without reading the inner tier or running the generator. <c>null</c> inherits (default 30 s).</summary>
    public TimeSpan? FailSafeCooldown { get; init; }

    /// <summary>With fail-safe and a value to fall back to, how long the generator runs before that value is returned; the generator then finishes in the background and its value is stored. <see cref="FactoryTimeout"/> still cancels it. <c>null</c> or zero waits for the generator (default).</summary>
    public TimeSpan? FailSafeTimeout { get; init; }

    /// <summary>With fail-safe and a value to fall back to, how long a <c>GetOrAdd</c> miss waits for its read of the distributed tier before it runs the generator. <see cref="FailSafeTimeout"/> bounds that run, and the kept value is returned only if the generator fails or times out. The read is not cancelled: a late hit still fills the local tier. A key with no kept value waits for the read as before, and so does a call with the distributed lock on. Requires <see cref="FailSafeTimeout"/>: the read timeout saves time only together with it, and it adds generator load during a distributed-tier latency spike. Single-key calls of multilayer caches only. <c>null</c> or zero waits for the read (default).</summary>
    public TimeSpan? FailSafeDistributedReadTimeout { get; init; }

    /// <summary>With <see cref="FailSafeEnabled"/>, writes keep an expired copy in Redis for <see cref="FailSafeDistributedMaxStaleAge"/>. Needs <c>RedisCacheOptions.EntryMetadataEnabled</c>. <c>null</c> inherits (default off).</summary>
    public bool? FailSafeDistributedEnabled { get; init; }

    /// <summary>How long past its logical expiration a value stays in Redis, in whole seconds from 1 second to <see cref="uint.MaxValue"/> seconds. <c>null</c> inherits, then takes <see cref="FailSafeMaxStaleAge"/>, then 1 day.</summary>
    public TimeSpan? FailSafeDistributedMaxStaleAge { get; init; }

    /// <summary>Allows single-key reads to return a value kept by fail-safe after it expires.</summary>
    public bool? FailSafeAllowStaleReads { get; init; }

    /// <summary>
    /// Lock settings. Merged field-level against the default policy's <see cref="LockProfile"/> —
    /// a named policy can override individual fields (e.g. <see cref="LockProfile.LocalSingleFlightEnabled"/>)
    /// while inheriting the rest. (Compare with <see cref="Rehydrate"/>, which is replaced wholesale.)
    /// </summary>
    public LockProfile? Lock { get; init; }

    /// <summary>Which value serializer the policy writes with and reads. Merged field by field against the default policy. <c>null</c> inherits (default JSON).</summary>
    public SerializerPolicy? Serializer { get; init; }

    /// <summary>The serializer <see cref="SerializerPolicy.Write"/> names, set once the policy factory has resolved it; <c>null</c> writes JSON.</summary>
    internal ICacheValueSerializer? WriteSerializer { get; init; }
}
