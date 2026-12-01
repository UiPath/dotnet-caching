namespace UiPath.Caching.Redis;

public class RedisConfigurationOptionsProvider(ILoggerFactory loggerFactory, IOptions<RedisConnectionOptions> optionsAccessor) : IRedisConfigurationOptionsProvider
{
    private const double MaxMaintenanceSeconds = 600d;

    private readonly RedisConnectionOptions _options = optionsAccessor.Value;

    public ConfigurationOptions GetConfiguration()
    {
        var connectionString = GetConnectionString(_options);
        var config = ParseConfiguration(_options, connectionString);
        config.LoggerFactory = loggerFactory;

        if (connectionString.Length == 0)
        {
            // These options go to a supplied ConnectionFactory.
            ApplyMaintenanceNotifications(config);
            ApplyMaintenanceRelaxedWindow(config);
            ApplyBacklogPolicy(config);
            return config;
        }

        config.AbortOnConnectFail = _options.AbortOnConnectFail; 
        config.ChannelPrefix = default;
        if (Version.TryParse(_options.DefaultVersion, out var version))
        {
            config.DefaultVersion = version;
        }
        if (_options.BackOffMilliseconds > 0)
        {
            config.ReconnectRetryPolicy = new ExponentialRetry(_options.BackOffMilliseconds);
        }

        ApplyMaintenanceNotifications(config);
        ApplyMaintenanceRelaxedWindow(config);

        if (_options.HeartbeatConsistencyChecks.HasValue)
        {
            config.HeartbeatConsistencyChecks = _options.HeartbeatConsistencyChecks.Value;
        }

        if (_options.HeartbeatInterval.HasValue)
        {
            config.HeartbeatInterval = _options.HeartbeatInterval.Value;
        }

        ApplyBacklogPolicy(config);

        return config;
    }

    /// <inheritdoc />
    public void ReapplyDerivedBounds(ConfigurationOptions configuration)
    {
        // ToString lists only assigned keys, so a present key means something set it.
        var rendered = configuration.ToString(includePassword: false);
        if (HasKey(rendered, "maintRelaxedTimeout"))
        {
            return;
        }

        // Nothing to derive from; the async timeout follows the sync one when unset.
        if (string.IsNullOrWhiteSpace(_options.ConnectionString) && !HasKey(rendered, "asyncTimeout") && !HasKey(rendered, "syncTimeout"))
        {
            return;
        }

#pragma warning disable SER010 // Server-native maintenance notifications are for evaluation purposes only
        configuration.MaintenanceRelaxedTimeout = DeriveRelaxedTimeout(configuration.AsyncTimeout);
#pragma warning restore SER010
    }

    internal static void ValidateTimeouts(RedisConnectionOptions options) =>
        _ = ResolveTimeouts(options);

    private static string GetConnectionString(RedisConnectionOptions options)
    {
        if (string.IsNullOrWhiteSpace(options.ConnectionString))
        {
            return string.Empty;
        }

        return string.IsNullOrWhiteSpace(options.ConnectionStringExtraParams)
            ? options.ConnectionString
            : $"{options.ConnectionString},{options.ConnectionStringExtraParams}";
    }

    private static ConfigurationOptions ParseConfiguration(RedisConnectionOptions options, string connectionString)
    {
        var config = connectionString.Length == 0 ? new ConfigurationOptions() : ConfigurationOptions.Parse(connectionString);
        var (connect, sync, asyncTimeout) = ResolveTimeouts(options);
        if (connect.HasValue)
        {
            config.ConnectTimeout = connect.Value;
        }

        if (sync.HasValue)
        {
            config.SyncTimeout = sync.Value;
        }

        if (asyncTimeout.HasValue)
        {
            config.AsyncTimeout = asyncTimeout.Value;
        }

        return config;
    }

    private static (int? Connect, int? Sync, int? Async) ResolveTimeouts(RedisConnectionOptions options) =>
        (ResolveTimeout(options.ConnectTimeout, nameof(options.ConnectTimeout)),
            ResolveTimeout(options.SyncTimeout, nameof(options.SyncTimeout)),
            ResolveTimeout(options.AsyncTimeout, nameof(options.AsyncTimeout)));

    private static int? ResolveTimeout(TimeSpan? configuredTimeout, string name)
    {
        if (configuredTimeout is not { } timeout)
        {
            return null;
        }

        var milliseconds = timeout.Ticks / TimeSpan.TicksPerMillisecond;
        if (milliseconds is <= 0 or > int.MaxValue || timeout.Ticks % TimeSpan.TicksPerMillisecond != 0)
        {
            throw new InvalidOperationException($"{name} value '{timeout:c}' must be a positive whole number of milliseconds up to {int.MaxValue}.");
        }

        return (int)milliseconds;
    }

    // The client renders whole seconds, and a zero window maximum turns relaxation off.
    private static TimeSpan WholeSeconds(TimeSpan value) =>
        TimeSpan.FromSeconds(Math.Clamp(Math.Ceiling(value.TotalSeconds), 1d, MaxMaintenanceSeconds));

    private static TimeSpan DeriveRelaxedTimeout(int asyncTimeoutMilliseconds) =>
        WholeSeconds(TimeSpan.FromMilliseconds(asyncTimeoutMilliseconds * 2L));

    private static bool HasKey(string connectionString, string key) =>
        connectionString.Split(',').Any(part =>
            part.Split('=', 2) is [var name, _] && name.Trim().Equals(key, StringComparison.OrdinalIgnoreCase));

    private void ApplyBacklogPolicy(ConfigurationOptions config)
    {
        // Only an explicit false restores queuing.
        if (_options.FailFastBacklogPolicy is not false)
        {
            config.BacklogPolicy = BacklogPolicy.FailFast;
        }
    }

    private void ApplyMaintenanceNotifications(ConfigurationOptions config)
    {
        if (_options.MaintenanceNotifications is not { } notifications)
        {
            return;
        }

        // The suppression stops here: SER010 rides on the type, so exposing StackExchange's enum would raise it
        // in every consumer that sets the option.
#pragma warning disable SER010 // Server-native maintenance notifications are for evaluation purposes only
        config.MaintenanceNotifications = notifications switch
        {
            RedisMaintenanceNotifications.Disabled => MaintenanceNotificationMode.Disabled,
            RedisMaintenanceNotifications.Auto => MaintenanceNotificationMode.Auto,
            RedisMaintenanceNotifications.Required => MaintenanceNotificationMode.Enabled,
            _ => throw new InvalidOperationException($"Unsupported {nameof(RedisMaintenanceNotifications)} value '{notifications}'."),
        };
#pragma warning restore SER010
    }

    private void ApplyMaintenanceRelaxedWindow(ConfigurationOptions config)
    {
        // Supplied values only; ReapplyDerivedBounds derives after the configurators.
#pragma warning disable SER010 // Server-native maintenance notifications are for evaluation purposes only
        if (_options.MaintenanceRelaxedTimeout is { } relaxedTimeout)
        {
            config.MaintenanceRelaxedTimeout = WholeSeconds(relaxedTimeout);
        }

        // Unset, the client derives it from the relaxed timeout.
        if (_options.MaintenanceRelaxedWindowMax is { } windowMax)
        {
            config.MaintenanceRelaxedWindowMax = WholeSeconds(windowMax);
        }
#pragma warning restore SER010
    }
}
