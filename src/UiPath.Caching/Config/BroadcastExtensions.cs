using UiPath.Caching.Broadcast.Redis;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Config;

[ExcludeFromCodeCoverage]
public static class BroadcastExtensions
{
    private const string BroadcastEnabledKey = "BroadcastEnabled";
    private const string RedisPubSubSectionName = "Broadcast:RedisPubSub";
    private const string RedisStreamsSectionName = "Broadcast:RedisStreams";

    extension(ICachingBuilder builder)
    {
        public ICachingBuilder AddBroadcast() =>
        builder.AddBroadcast(BroadcastEnabledKey);

        public ICachingBuilder AddBroadcast(string fieldName) =>
            builder.AddBroadcast(builder.Configuration.GetValue<bool?>(fieldName).GetValueOrDefault(true));

        public ICachingBuilder AddBroadcast(bool enabled)
        {
            if (builder.Enabled && enabled)
            {
                builder.Services.TryAddSingleton<ITopicFactory, TopicFactory>();
                builder.Services.AddHostedService<TopicSelectionValidator>();
                builder.AddRedisPubSub().AddRedisStreams();
            }

            return builder;
        }

        public ICachingBuilder AddRedisPubSub(string sectionName = RedisPubSubSectionName) =>
            builder.AddRedisPubSub(opt => builder.Configuration.GetSection(sectionName).Bind(opt), sectionName);

        public ICachingBuilder AddRedisPubSub(Action<RedisPubSubTopicOptions> configureOptions) =>
            builder.AddRedisPubSub(configureOptions, RedisPubSubSectionName);

        public ICachingBuilder AddRedisPubSub(Action<RedisPubSubTopicOptions> configureOptions, string sectionName)
        {
            RedisPubSubTopicOptions options = new();
            configureOptions.Invoke(options);
            builder.Services.TryConfigure(configureOptions);
            EnsureRegistry<RedisPubSubTopicOptions>(builder, sectionName);
            if (builder.Enabled && options.Enabled)
            {
                AddRedisPubSubProvider(builder.Services);
                builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<ITopicProvider, RedisPubSubTopicProvider>(static services => services.GetRequiredService<RedisPubSubTopicProvider>()));
            }

            return builder;
        }

        public ICachingBuilder AddRedisStreams(string sectionName = RedisStreamsSectionName) =>
            builder.AddRedisStreams(opt => ConfigurationBinding.Bind(builder.Configuration.GetSection(sectionName), opt), sectionName);

        public ICachingBuilder AddRedisStreams(Action<RedisStreamsTopicOptions> configureOptions) =>
            builder.AddRedisStreams(configureOptions, RedisStreamsSectionName);

        public ICachingBuilder AddRedisStreams(Action<RedisStreamsTopicOptions> configureOptions, string sectionName)
        {
            RedisStreamsTopicOptions options = new();
            configureOptions.Invoke(options);
            builder.Services.TryConfigure(configureOptions);
            EnsureRegistry<RedisStreamsTopicOptions>(builder, sectionName);
            if (builder.Enabled && options.Enabled)
            {
                RedisStreamsTopicOptionsValidator.ThrowIfInvalid(options);
                builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<RedisStreamsTopicOptions>, RedisStreamsTopicOptionsValidator>());
                // The idle back-off stays within the window the node list counts a reader as live.
                builder.Services.AddOptions<RedisStreamsTopicOptions>()
                    .PostConfigure<IOptions<RedisCacheOptions>>(static (streams, redis) => streams.ReaderLivenessWindow = redis.Value.FormatNegotiation.LivenessWindow);
                if (options.StreamsUnsupported == StreamsUnsupportedAction.PubSub)
                {
                    AddRedisPubSubStandby(builder);
                }

                // One instance behind both registrations, made through the internal constructor that takes the fallback.
                builder.Services.TryAddSingleton(static services => new RedisStreamsTopicProvider(
                    services.GetRequiredService<IOptions<RedisStreamsTopicOptions>>(),
                    services.GetRequiredService<IOptions<CacheOptions>>(),
                    services.GetRequiredService<PerTopicOptionsRegistry<RedisStreamsTopicOptions>>(),
                    services.GetRequiredService<IRedisConnector>(),
                    services.GetRequiredService<IEventFormatterProxy<ICacheEvent>>(),
                    services.GetRequiredService<IResiliencePipelineProvider>(),
                    services.GetRequiredService<ILoggerFactory>(),
                    services.GetRequiredService<ICachingTelemetryProvider>(),
                    services.GetRequiredService<IRedisProfiler>(),
                    services.GetService<RedisPubSubTopicProvider>(),
                    services.GetRequiredService<TimeProvider>()));
                builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<ITopicProvider, RedisStreamsTopicProvider>(static services => services.GetRequiredService<RedisStreamsTopicProvider>()));
                if (options.StreamsUnsupported == StreamsUnsupportedAction.Fail)
                {
                    builder.Services.AddHostedService<StreamsSupportGate>();
                }

                if (options.MaintainerEnabled)
                {
                    builder.Services.AddHostedService<RedisStreamHealthMaintainer>();
                }
            }
            return builder;
        }

        public ICachingBuilder ConfigureRedisStreamsTopic(string topicName, Action<RedisStreamsTopicOptions> configure) =>
            ConfigureTopic(builder, topicName, configure, nameof(AddRedisStreams), nameof(ConfigureRedisStreamsTopic));

        public ICachingBuilder ConfigureRedisPubSubTopic(string topicName, Action<RedisPubSubTopicOptions> configure) =>
            ConfigureTopic(builder, topicName, configure, nameof(AddRedisPubSub), nameof(ConfigureRedisPubSubTopic));
    }

    private static ICachingBuilder ConfigureTopic<TOptions>(ICachingBuilder builder, string topicName, Action<TOptions> configure, string addName, string configureName)
        where TOptions : class
    {
        ArgumentNullException.ThrowIfNull(topicName);
        ArgumentNullException.ThrowIfNull(configure);
        RequireRegistry<TOptions>(builder, addName, configureName)
            .Configure(topicName, configure);
        return builder;
    }

    private static void AddRedisPubSubProvider(IServiceCollection services) => services.TryAddSingleton<RedisPubSubTopicProvider>();

    // Claims nothing at registration, so AddRedisPubSub may come before or after: the provider is made on first use, from the options and registry the app registered
    // for Pub/Sub, else from the default section. Its Enabled is whatever those say, and only AddRedisPubSub puts it among the providers TopicFactory chooses from.
    private static void AddRedisPubSubStandby(ICachingBuilder builder) =>
        builder.Services.TryAddSingleton(services =>
        {
            var configured = services.GetServices<IConfigureOptions<RedisPubSubTopicOptions>>().Any();
            var section = builder.Configuration.GetSection(RedisPubSubSectionName);
            var options = configured ? services.GetRequiredService<IOptions<RedisPubSubTopicOptions>>() : Options.Create(section.Get<RedisPubSubTopicOptions>() ?? new());
            var registry = (configured ? services.GetService<PerTopicOptionsRegistry<RedisPubSubTopicOptions>>() : null)
                ?? new PerTopicOptionsRegistry<RedisPubSubTopicOptions>(builder.Configuration.GetSection($"{RedisPubSubSectionName}:Topics"));
            return new RedisPubSubTopicProvider(
                options,
                services.GetRequiredService<IOptions<CacheOptions>>(),
                registry,
                services.GetRequiredService<IRedisConnector>(),
                services.GetRequiredService<IEventFormatterProxy<ICacheEvent>>(),
                services.GetRequiredService<IResiliencePipelineProvider>(),
                services.GetRequiredService<ICachingTelemetryProvider>(),
                services.GetRequiredService<IRedisProfiler>(),
                services.GetRequiredService<ILoggerFactory>(),
                services.GetRequiredService<TimeProvider>());
        });

    private static void EnsureRegistry<TOptions>(ICachingBuilder builder, string sectionName)
        where TOptions : class
    {
        var topicsSection = builder.Configuration.GetSection($"{sectionName}:Topics");
        var descriptor = builder.Services.FirstOrDefault(sd => sd.ServiceType == typeof(PerTopicOptionsRegistry<TOptions>));
        if (descriptor?.ImplementationInstance is PerTopicOptionsRegistry<TOptions> existing)
        {
            if (!string.Equals(existing.TopicsSection.Path, topicsSection.Path, StringComparison.Ordinal))
            {
                throw new InvalidOperationException(
                    $"A {nameof(PerTopicOptionsRegistry<>)} for {typeof(TOptions).Name} is already registered against section '{existing.TopicsSection.Path}'; a different section '{topicsSection.Path}' was requested. Call AddRedis* once per provider with a consistent sectionName.");
            }
            return;
        }

        builder.Services.AddSingleton(new PerTopicOptionsRegistry<TOptions>(topicsSection));
    }

    private static PerTopicOptionsRegistry<TOptions> RequireRegistry<TOptions>(ICachingBuilder builder, string addMethodName, string configureMethodName)
        where TOptions : class
    {
        var descriptor = builder.Services.FirstOrDefault(sd => sd.ServiceType == typeof(PerTopicOptionsRegistry<TOptions>));
        if (descriptor?.ImplementationInstance is PerTopicOptionsRegistry<TOptions> existing)
        {
            return existing;
        }

        throw new InvalidOperationException(
            $"Call {addMethodName} before {configureMethodName} so the per-topic registry binds to the correct configuration section.");
    }
}
