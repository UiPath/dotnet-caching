using UiPath.Caching.Broadcast;

namespace UiPath.Caching;

public class CacheOptions
{
    public const char KeySeparator = ':';

    public static readonly Uri MachineUri = new($"urn:{Environment.MachineName}".ToLowerInvariant());

    public bool Enabled { get; set; } = true;

    public bool TelemetryEnabled { get; set; } = true;

    public bool BroadcastEnabled { get; set; } = true;

    [SuppressMessage("Major Code Smell",
        "S1133:Deprecated code should be removed",
        Justification = "Still read, so removing it would relocate every brace-free key.")]
    [Obsolete("Changes which keys co-locate, not how well they spread, and refuses a key whose braces form no valid tag. Flipping it relocates every brace-free entry.")]
    public bool ShardKeyEnabled { get; set; }

    public bool AuditEnabled { get; set; } = true;

    /// <summary>Seeds <see cref="CacheKey.DefaultCasing"/> when options bind. The distributed cache ignores this — its keys are always sensitive.</summary>
    public CacheKeyCasing KeyCasing { get; set; } = CacheKeyCasing.Insensitive;

    public string DefaultCache { get; set; } = KnownCacheProviderNames.InMemoryRedis;

    /// <summary>
    /// Off when null or blank, the default: a named provider that is unknown, disabled or not registered gives <see cref="DefaultCache"/>.
    /// When set, a known provider that is disabled or not registered gives this provider instead, an unknown name throws, and this
    /// name is checked when the factory is built. A null or blank provider name gives <see cref="DefaultCache"/> either way.
    /// </summary>
    public string? DisabledProviderFallback { get; set; }

    public string DefaultTopic { get; set; } = KnownTopicNames.RedisStreams;

    public Uri? SourceUri { get; set; } = MachineUri;

    public char Separator { get; set; } = KeySeparator;

    /// <summary>The first segment of every Redis name the library writes: <c>&lt;namespace&gt;:&lt;keyspace&gt;:&lt;key&gt;</c>.</summary>
    public string KeyNamespace { get; set; } = default!;

#pragma warning disable S1133 // removing an [Obsolete] public member is a breaking change for consumers
    [Obsolete("Use KeyNamespace.")]
    public string AppShortName { get => KeyNamespace; set => KeyNamespace = value; }
#pragma warning restore S1133

    public int LargeValueThreshold { get; set; } = 20_000;

    public bool ConnectionMonitorEnabled { get; set; } = true;


    /// <summary>
    /// Initial wait between distributed-lock acquire retries when the lock is contended.
    /// The interval doubles after every failed attempt up to <see cref="DistributedLockMaxPollInterval"/>.
    /// Actual delays vary ±20% due to jitter applied at each step to de-synchronize concurrent waiters.
    /// Defaults to 50 ms. Must be greater than zero and ≤ <see cref="IMultilayerCacheOptions.DistributedLockTimeout"/>;
    /// otherwise the first retry sleep clamps to the remaining wait budget, neutralizing exponential backoff
    /// and limiting the loop to ~1–2 acquire attempts.
    /// </summary>
    public TimeSpan DistributedLockPollInterval { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// Upper bound for the exponential-backoff retry interval used by the distributed lock.
    /// Defaults to 500 ms. Must be greater than or equal to <see cref="DistributedLockPollInterval"/>.
    /// Values above <see cref="IMultilayerCacheOptions.DistributedLockTimeout"/> are accepted but have no
    /// effect — the remaining-wait clamp on each sleep takes over before the cap is reached.
    /// </summary>
    public TimeSpan DistributedLockMaxPollInterval { get; set; } = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Per-cache-instance policies keyed by name. <see cref="ICache{T}"/> / <see cref="IHashCache{T}"/>
    /// bind a policy by name at construction (defaulting to <c>typeof(T).FullName!</c>); the resolved
    /// policy drives lock settings, foreground factory timeout, hydrating-cache behavior, and the
    /// L1/L2 TTLs via <see cref="CachePolicy.LocalExpiration"/> /
    /// <see cref="CachePolicy.LocalExpirationDisconnected"/> /
    /// <see cref="CachePolicy.DistributedExpiration"/>. Per-call <c>expiration</c> arguments still
    /// take precedence over the policy's L2 TTL. Names not registered fall back to
    /// <see cref="DefaultCachePolicy"/>.
    /// </summary>
    public IDictionary<string, CachePolicy> Policies { get; set; } = new Dictionary<string, CachePolicy>();

    /// <summary>
    /// Fallback policy used when a cache instance's name is not registered in <see cref="Policies"/>.
    /// When null, each cache implementation materializes its own effective default from its provider
    /// options (<c>IMultilayerCacheOptions.LocalMaxExpiration</c>, <c>DefaultExpiration</c>, lock
    /// fields, etc.) at construction.
    /// </summary>
    public CachePolicy? DefaultCachePolicy { get; set; }
}
