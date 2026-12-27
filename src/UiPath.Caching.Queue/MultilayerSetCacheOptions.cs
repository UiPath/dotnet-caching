namespace UiPath.Caching;

/// <summary>The settings <see cref="InMemoryQueueCacheOptions"/> and <see cref="InMemoryRedisQueueCacheOptions"/> share: a local snapshot of each set, in front of a backing tier when there is one. The two differ only in the defaults of <see cref="DefaultExpiration"/> and <see cref="LocalMaxExpiration"/>.</summary>
public abstract class MultilayerSetCacheOptions : IMultilayerSetCacheOptions
{
    private protected MultilayerSetCacheOptions()
    {
    }

    /// <summary>Indicates whether the backing is enabled.</summary>
    public bool Enabled { get; set; } = true;

    /// <summary>Whole-set lifetime when neither the call nor the policy names one. <see cref="InMemoryQueueCacheOptions"/> starts at <see cref="CachePolicy.DefaultDistributedExpiration"/>, which <see langword="null"/> also resolves to; <see cref="InMemoryRedisQueueCacheOptions"/> starts <see langword="null"/>, which inherits the backing tier's default.</summary>
    public TimeSpan? DefaultExpiration { get; set; }

    /// <summary>Upper bound on how long a local set snapshot is served before it is re-fetched from the backing tier, which also bounds staleness for mutations on other nodes since the local tier gets no cross-node invalidation. <see cref="InMemoryRedisQueueCacheOptions"/> starts at one minute, <see cref="InMemoryQueueCacheOptions"/> at <see langword="null"/>, which means no time bound and is not recommended with a backing tier on several nodes.</summary>
    public TimeSpan? LocalMaxExpiration { get; set; }

    /// <summary>Monitors the backing tier's connection state. Must be enabled for <see cref="UseLocalOnlyWhenDisconnected"/> to take effect; without that, local snapshots are dropped while the tier is unreachable. Disabled by default.</summary>
    public bool ConnectionMonitorEnabled { get; set; }

    /// <summary>How often the connection monitor re-evaluates a failed connection. Defaults to five seconds.</summary>
    public TimeSpan? ConnectionMonitorPeriod { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>Serves reads from the local snapshot and applies mutations locally while the backing tier is unreachable, instead of failing; that local state expires after <see cref="LocalMaxExpirationDisconnected"/>. Requires <see cref="ConnectionMonitorEnabled"/>. Disabled by default.</summary>
    public bool UseLocalOnlyWhenDisconnected { get; set; }

    /// <summary>Upper bound on the lifetime of local set state written while the backing tier is unreachable (see <see cref="UseLocalOnlyWhenDisconnected"/>), so it dies quickly once connectivity returns. Defaults to thirty seconds.</summary>
    public TimeSpan? LocalMaxExpirationDisconnected { get; set; } = TimeSpan.FromSeconds(30);

    /// <inheritdoc/>
    public bool TrackStatistics { get; set; }

    /// <inheritdoc/>
    public TimeSpan StatisticsFlushInterval { get; set; } = TimeSpan.FromMinutes(1);

    /// <inheritdoc/>
    public long? SizeLimit { get; set; }

    /// <inheritdoc/>
    public double? CompactionPercentage { get; set; }

    /// <inheritdoc/>
    public ICacheEntrySizeProvider? SizeProvider { get; set; }
}
