using StackExchange.Redis.Profiling;

namespace UiPath.Caching.Redis;

[ExcludeFromCodeCoverage]
public class RedisConnectionOptions
{
    public string ConnectionString { get; set; } = string.Empty;

    public string? ConnectionStringExtraParams { get; set; }

    /// <summary>Connection timeout. Overrides the connection-string value when set.</summary>
    public TimeSpan? ConnectTimeout { get; set; }

    /// <summary>Synchronous command timeout. Overrides the connection-string value when set.</summary>
    public TimeSpan? SyncTimeout { get; set; }

    /// <summary>Asynchronous command timeout. Overrides the connection-string value when set.</summary>
    public TimeSpan? AsyncTimeout { get; set; }

    public bool WarmUpOnStart { get; set; }

    public int BackOffMilliseconds { get; set; } = 1000;

    public bool? HeartbeatConsistencyChecks { get; set; }

    public TimeSpan? HeartbeatInterval { get; set; }


    [Obsolete("Each app owns its profiler flag; the library does not read this key.")]
    public string ProfilerFeatureFlagKey { get; set; } = "RedisProfiler.Enabled";

    public bool PlannedMaintenanceEnabled { get; set; } = true;

    /// <summary>Ask the server for advance notice of maintenance; null leaves the client's own default.</summary>
    public RedisMaintenanceNotifications? MaintenanceNotifications { get; set; }

    /// <summary>Command timeout during an announced window; unset derives twice the async timeout.</summary>
    public TimeSpan? MaintenanceRelaxedTimeout { get; set; }

    /// <summary>Caps an announced window; unset lets the client derive it.</summary>
    public TimeSpan? MaintenanceRelaxedWindowMax { get; set; }

    public bool LogConnectionFailedEvents { get; set; } = true;

    public bool LogConnectionRestoredEvents { get; set; } = true;

    public bool EnableHangDetection { get; set; } = true;

    public int LastWriteIntervalThresholdMilliseconds { get; set; } = 15000;

    public int LastReadIntervalThresholdMilliseconds { get; set; } = 15000;

    public string? DefaultVersion { get; set; } = new Version(6, 0).ToString();

    public TimeSpan? HangDetectionDueTime { get; set; }

    public TimeSpan? HangDetectionPeriod { get; set; }

    /// <summary>Rebuild the connection when a discovered cluster node has left the cluster; StackExchange.Redis retries a retired node forever.</summary>
    public bool EnableStaleEndpointDetection { get; set; } = true;

    public TimeSpan StaleEndpointThreshold { get; set; } = TimeSpan.FromMinutes(1);

    public TimeSpan StaleEndpointScanInterval { get; set; } = TimeSpan.FromSeconds(30);

    public bool? FailFastBacklogPolicy { get; set; } = true;

    public bool ProfilerEnabled { get; set; }

    public bool ProfilerHasDefaultSession { get; set; } = true;

    public TimeSpan ProfilerFlushInterval { get; set; } = TimeSpan.FromSeconds(1);

    public TimeSpan? ProfilerSessionMaxLifespan { get; set; } = TimeSpan.FromMinutes(1);

    public int? ProfilerSessionMaxChecks { get; set; } = 100;

    public bool ProfilerTrackMetricEnabled { get; set; } = true;

    public IReadOnlyList<string> ProfilerCommandDenyList { get; set; } = [];

    public Func<ProfilingSession?>? ProfilingSessionFactory { get; set; }

    /// <summary>Creates the connection in place of <c>ConnectionMultiplexer.ConnectAsync</c>; awaited, so it may connect asynchronously.</summary>
    public Func<ConfigurationOptions, CancellationToken, ValueTask<IConnectionMultiplexer>>? ConnectionFactory { get; set; }

    public string? ConnectionMultiplexerFactoryType { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether the connection should fail immediately 
    /// if the initial connection attempt cannot be established.
    /// </summary>
    /// <remarks>
    /// When set to <c>true</c>, the connection attempt will throw an exception if the 
    /// initial connection cannot be established. This is useful in scenarios where 
    /// immediate feedback about connection issues is required.
    /// 
    /// When set to <c>false</c>, the connection multiplexer will silently retry in the 
    /// background, allowing the application to continue running while the connection 
    /// is re-established. This is useful for applications that can tolerate temporary 
    /// connection interruptions.
    /// </remarks>
    public bool AbortOnConnectFail { get; set; }

    /// <summary>Read and write interactive connections on threads StackExchange.Redis owns instead of the thread pool (the pub/sub connection stays on the pool). Process-wide: it applies to every StackExchange.Redis socket opened after the cache connects, not only the cache's, and once set it is not reset.</summary>
    public bool DedicatedThreads { get; set; }
}
