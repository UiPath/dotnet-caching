using Microsoft.Extensions.Hosting;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Config;

[ExcludeFromCodeCoverage]
public static class RedisCollectionExtensions
{
    public const string Connections = "Connections:Redis";

    extension(ICachingBuilder builder)
    {
        public ICachingBuilder AddRedis(string sectionName = KnownCacheProviderNames.Redis) => builder.AddRedis(opt => builder.Configuration.GetSection(sectionName).Bind(opt));

        public ICachingBuilder AddRedis(Action<RedisCacheOptions> configure)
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

        public ICachingBuilder AddRedisConnection(string sectionName = Connections)
        {
            var section = builder.Configuration.GetSection(sectionName);
            RemovedConfigurationKeys.ThrowIfPresent(section, RemovedConfigurationKeys.RedisConnection);
            return builder.AddRedisConnection(opt => section.Bind(opt));
        }

        public ICachingBuilder AddRedisConnection(Action<RedisConnectionOptions> configure)
        {
            RedisConnectionOptions redisConnectionOptions = new RedisConnectionOptions();
            configure(redisConnectionOptions);
            builder.Services.Configure(configure);
            return builder.AddRedisConnection(redisConnectionOptions);
        }

        public ICachingBuilder AddRedisConnection(string sectionName, Action<RedisConnectionOptions> configure)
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

        /// <summary>Registers a custom <see cref="IRedisConfigurationOptionsProvider"/> built by <paramref name="factory"/>, replacing the default <see cref="RedisConfigurationOptionsProvider"/>; the supplied factory wins whether this is called before or after <c>AddRedisConnection</c>.</summary>
        public ICachingBuilder AddRedisConfigurationOptionsProvider(
            Func<IServiceProvider, IRedisConfigurationOptionsProvider> factory)
        {
            ArgumentNullException.ThrowIfNull(factory);
            builder.Services.Replace(ServiceDescriptor.Transient(factory));
            return builder;
        }

        public ICachingBuilder AddRedisProfiler(bool enabled)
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

        public ICachingBuilder AddIRedisPlannedMaintenance(bool enabled)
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

        private ICachingBuilder AddRedisConnection(RedisConnectionOptions redisConnectionOptions)
        {
            RedisConfigurationOptionsProvider.ValidateTimeouts(redisConnectionOptions);
            if (builder.Enabled)
            {
                StartupPrecompile.IncludeRedis();
            }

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
}
