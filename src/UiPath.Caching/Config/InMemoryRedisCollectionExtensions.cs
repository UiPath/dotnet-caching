namespace UiPath.Caching.Config;

[ExcludeFromCodeCoverage]
public static class InMemoryRedisCollectionExtensions
{
    extension(ICachingBuilder builder)
    {
        public ICachingBuilder AddInMemoryRedis(string sectionName = KnownCacheProviderNames.InMemoryRedis)
        {
            var section = builder.Configuration.GetSection(sectionName);
            RemovedConfigurationKeys.ThrowIfPresent(section, RemovedConfigurationKeys.Multilayer);
            return builder.AddInMemoryRedis(opt => section.Bind(opt));
        }

        public ICachingBuilder AddInMemoryRedis(Action<InMemoryRedisCacheOptions> configure)
        {
            var options = new InMemoryRedisCacheOptions();
            configure(options);
            builder.Services.Configure(configure);
            BroadcastFlavors.BindSections<InMemoryRedisCacheOptions>(builder, BroadcastFlavors.InMemoryRedis);
            if (!builder.Enabled || !options.Enabled)
            {
                return builder;
            }
            var validation = new MultilayerCacheLockOptionsValidator<InMemoryRedisCacheOptions>().Validate(name: null, options);
            if (!validation.Failed)
            {
                validation = new InMemoryRedisTimeoutValidator().Validate(name: null, options);
            }

            if (validation.Failed)
            {
                throw new OptionsValidationException(
                    nameof(InMemoryRedisCacheOptions),
                    typeof(InMemoryRedisCacheOptions),
                    validation.Failures);
            }
            builder.Services
                .TryAddEnumerable(ServiceDescriptor.Singleton<IPostConfigureOptions<RedisCacheOptions>, PropagateCacheNullValuesFromMultilayer>());
            builder.Services.TryAddMemoryCacheFactory();
            builder.AddRedisDistributedLock();
            builder.Services
                .TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<InMemoryRedisCacheOptions>, MultilayerCacheLockOptionsValidator<InMemoryRedisCacheOptions>>());
            builder.Services
                .TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<InMemoryRedisCacheOptions>, MultilayerCacheLockCrossOptionsValidator<InMemoryRedisCacheOptions>>());
            builder.Services
                .TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<InMemoryRedisCacheOptions>, InMemoryRedisTimeoutValidator>());
            BroadcastFlavors.Add<InMemoryRedisCacheOptions>(
                builder.Services,
                BroadcastFlavors.InMemoryRedis,
                BroadcastFlavors.CreateInMemoryRedis,
                static sp =>
                {
                    var options = sp.GetRequiredService<IOptions<InMemoryRedisCacheOptions>>().Value;
                    return new FlavorAliasProvider(
                        KnownCacheProviderNames.InMemoryRedis,
                        BroadcastFlavors.InMemoryRedis,
                        () => options.Enabled,
                        () => options.BroadcastEnable,
                        () => options.Topic,
                        sp.GetRequiredService<IOptions<CacheOptions>>(),
                        sp.GetRequiredService<ITopicFactory>,
                        sp.GetServices<ICacheProvider>,
                        () => BroadcastFlavors.CreateInMemoryRedisPlain(sp));
                },
                static options => options.BroadcastEnable,
                static (options, value) => options.BroadcastEnable = value);
            builder.AddBroadcast();
            BroadcastFlavors.AddEventServices(builder);
            return builder;
        }
    }
}
