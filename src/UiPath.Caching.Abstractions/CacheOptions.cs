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

    /// <summary>Off when null or blank, the default. When set, a known provider that is disabled or not registered gives this provider instead of <see cref="DefaultCache"/>, and an unknown name throws when the factory is built.</summary>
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

    /// <summary>Runs the cache read and miss paths once at host start, on reserved keys, so the first request does not compile them. Sends only reads to Redis. A value the enum does not define turns it off.</summary>
    public StartupWarmUpMode StartupWarmUp { get; set; } = StartupWarmUpMode.Background;

    /// <summary>Initial wait between distributed-lock acquire retries, doubled after each failed attempt up to <see cref="DistributedLockMaxPollInterval"/> with about ±20% jitter. Defaults to 50 ms; must be greater than zero and at most <c>IMultilayerCacheOptions.DistributedLockTimeout</c>, or backoff is neutralized.</summary>
    public TimeSpan DistributedLockPollInterval { get; set; } = TimeSpan.FromMilliseconds(50);

    /// <summary>Upper bound for the distributed lock's backoff interval. Defaults to 500 ms; must be at least <see cref="DistributedLockPollInterval"/>.</summary>
    public TimeSpan DistributedLockMaxPollInterval { get; set; } = TimeSpan.FromMilliseconds(500);

    /// <summary>Per-cache-instance policies keyed by name; a cache binds one at construction (default <c>typeof(T).FullName!</c>) and an unregistered name falls back to <see cref="DefaultCachePolicy"/>. A per-call <c>expiration</c> still takes precedence over the policy's L2 TTL.</summary>
    public IDictionary<string, CachePolicy> Policies { get; set; } = new Dictionary<string, CachePolicy>();

    /// <summary>Fallback policy for a cache instance whose name is not in <see cref="Policies"/>; when null, each cache builds its own default from its provider options.</summary>
    public CachePolicy? DefaultCachePolicy { get; set; }
}
