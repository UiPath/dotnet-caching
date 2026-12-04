using Microsoft.Extensions.Hosting;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Config;

[ExcludeFromCodeCoverage]
public static class RedisCollectionExtensions
{
    public const string Connections = "Connections:Redis";

    public static ICachingBuilder AddRedis(this ICachingBuilder builder, string sectionName = KnownCacheProviderNames.Redis)
    {
        return builder.AddRedis(opt => builder.Configuration.GetSection(sectionName).Bind(opt));
    }

    public static ICachingBuilder AddRedis(this ICachingBuilder builder,  Action<RedisCacheOptions> configure)
    {
        var options = new RedisCacheOptions();
        configure(options);
        builder.Services.Configure(configure);
        if (!builder.Enabled || !options.Enabled)
        {
            return builder;
        }
        builder.Services.TryAddSingleton<IEntryFrameWrites>(sp =>
            sp.GetRequiredService<FormatNegotiation>().FrameWrites(sp.GetRequiredService<IOptions<RedisCacheOptions>>().Value));
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<ICacheProvider, RedisCacheProvider>(RedisCacheProvider.Create));
        return builder;
    }

    public static ICachingBuilder AddRedisConnection(this ICachingBuilder builder, string sectionName = Connections)
    {
        var section = builder.Configuration.GetSection(sectionName);
        RemovedConfigurationKeys.ThrowIfPresent(section, RemovedConfigurationKeys.RedisConnection);
        return builder.AddRedisConnection(opt => section.Bind(opt));
    }

    public static ICachingBuilder AddRedisConnection(this ICachingBuilder builder, Action<RedisConnectionOptions> configure)
    {
        RedisConnectionOptions redisConnectionOptions = new RedisConnectionOptions();
        configure(redisConnectionOptions);
        builder.Services.Configure(configure);
        return builder.AddRedisConnection(redisConnectionOptions);
    }

    public static ICachingBuilder AddRedisConnection(this ICachingBuilder builder, string sectionName, Action<RedisConnectionOptions> configure)
    {
        RemovedConfigurationKeys.ThrowIfPresent(builder.Configuration.GetSection(sectionName), RemovedConfigurationKeys.RedisConnection);

        void ConfigureOptions(RedisConnectionOptions opt)
        {
            builder.Configuration.GetSection(sectionName).Bind(opt);
            configure(opt);
        }

        RedisConnectionOptions redisConnectionOptions = new RedisConnectionOptions();
        ConfigureOptions(redisConnectionOptions);
        builder.Services.Configure((Action<RedisConnectionOptions>)ConfigureOptions);
        return builder.AddRedisConnection(redisConnectionOptions);
    }

    /// <summary>
    /// Registers a custom <see cref="IRedisConfigurationOptionsProvider"/> built by <paramref name="factory"/>,
    /// replacing the default <see cref="RedisConfigurationOptionsProvider"/>. Can be called before or after
    /// <c>AddRedisConnection</c> — the supplied factory always wins.
    /// </summary>
    public static ICachingBuilder AddRedisConfigurationOptionsProvider(
        this ICachingBuilder builder,
        Func<IServiceProvider, IRedisConfigurationOptionsProvider> factory)
    {
        ArgumentNullException.ThrowIfNull(factory);
        builder.Services.Replace(ServiceDescriptor.Transient(factory));
        return builder;
    }

    public static ICachingBuilder AddRedisProfiler(this ICachingBuilder builder, bool enabled)
    {
        if (enabled)
        {
            builder.Services.TryAddSingleton<IProfiledCommandProcessor, ProfiledCommandProcessor>();
            builder.Services.TryAddSingleton<IRedisProfiler, RedisProfiler>();
        }
        else
        {
            builder.Services.TryAddSingleton<IRedisProfiler>(sp => NullRedisProfiler.Instance);
        }
        return builder;
    }

    public static ICachingBuilder AddIRedisPlannedMaintenance(this ICachingBuilder builder, bool enabled)
    {
        if (enabled)
        {
            builder.Services.TryAddTimeProvider();
            builder.Services.TryAddSingleton(sp => new RedisPlannedMaintenance(
                sp.GetRequiredService<ICachingTelemetryProvider>(),
                sp.GetRequiredService<IRedisConnector>(),
                sp.GetRequiredService<TimeProvider>(),
                sp.GetRequiredService<IOptions<CacheOptions>>(),
                sp.GetRequiredService<IOptions<RedisCacheOptions>>()));
            builder.Services.TryAddSingleton<IRedisPlannedMaintenance>(sp => sp.GetRequiredService<RedisPlannedMaintenance>());
            builder.Services.TryAddSingleton<UiPath.Caching.Policies.IDisruptionState>(sp => sp.GetRequiredService<RedisPlannedMaintenance>());
            if (builder.Enabled)
            {
                builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, RedisPlannedMaintenance>(sp => sp.GetRequiredService<RedisPlannedMaintenance>()));
            }
        }
        return builder;
    }

    private static ICachingBuilder AddRedisConnection(this ICachingBuilder builder, RedisConnectionOptions redisConnectionOptions)
    {
        RedisConfigurationOptionsProvider.ValidateTimeouts(redisConnectionOptions);
        builder
            .AddRedisProfiler(redisConnectionOptions.ProfilerEnabled)
            .AddIRedisPlannedMaintenance(redisConnectionOptions.PlannedMaintenanceEnabled);
        builder.Services.TryAddSingleton<IRedisConnector>(sp => new RedisConnector(
            sp.GetRequiredService<ICachingTelemetryProvider>(),
            sp.GetRequiredService<IRedisConfigurationOptionsProvider>(),
            sp.GetRequiredService<IConnectionMultiplexerFactory>(),
            sp.GetRequiredService<IOptions<RedisConnectionOptions>>(),
            sp.GetService<IEnumerable<IRedisConnectionConfigurator>>(),
            sp.GetRequiredService<TimeProvider>(),
            topologyReader: null,
            logger: sp.GetService<ILoggerFactory>()?.CreateLogger<RedisConnector>()));
        builder.Services.TryAddTransient<IRedisConfigurationOptionsProvider, RedisConfigurationOptionsProvider>();
        var factoryImplementationType = typeof(ConnectionMultiplexerFactory);
        if (!string.IsNullOrWhiteSpace(redisConnectionOptions.ConnectionMultiplexerFactoryType))
        {
            try
            {
                var tempType = Type.GetType(redisConnectionOptions.ConnectionMultiplexerFactoryType);
                if (tempType is not null && typeof(IConnectionMultiplexerFactory).IsAssignableFrom(tempType))
                {
                    factoryImplementationType = tempType;
                }
            }
            catch
            {
                factoryImplementationType = typeof(ConnectionMultiplexerFactory);
            }
        }

        builder.Services.TryAddTransient(typeof(IConnectionMultiplexerFactory), factoryImplementationType);

        if (builder.Enabled && redisConnectionOptions.WarmUpOnStart)
        {
            builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, RedisConnectionWarmup>());
        }

        return builder;
    }
}
