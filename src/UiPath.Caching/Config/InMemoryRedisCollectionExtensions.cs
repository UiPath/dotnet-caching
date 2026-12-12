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
            builder.Services
                .TryAddEnumerable(ServiceDescriptor.Singleton<ICacheProvider, InMemoryRedisCacheProvider>());
            builder.AddBroadcast();
            return builder.AddCallback();
        }

        private ICachingBuilder AddCallback()
        {
            builder.RegisterOnCompleteCallback(typeof(InMemoryRedisCollectionExtensions), b =>
            {
                b.Services.TryAddSingleton<IChangeTokenFactory, ChangeTokenFactory<byte[]>>();
                b.Services.TryAddSingleton<IEventFormatterProxy<ICacheEvent>, CacheEventFormatter>();
                b.Services.TryAddSingleton<ICacheEventFactory, CacheEventFactory>();
            });

            return builder;
        }
    }
}
