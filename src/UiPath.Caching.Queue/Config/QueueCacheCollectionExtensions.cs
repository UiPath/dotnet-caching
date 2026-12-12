using Microsoft.Extensions.Configuration;
using UiPath.Caching.Config;

namespace UiPath.Caching.Queue.Config;

/// <summary>Per-backing registration for the queue-package caches: each method registers one <see cref="IQueueCacheProvider"/> serving every collection kind, plus <see cref="IQueueCacheFactory"/>, <see cref="ISetCache"/> and <see cref="ISetCache{T}"/>, all degrading to no-ops when caching or the backing is disabled.</summary>
[ExcludeFromCodeCoverage]
public static class QueueCacheCollectionExtensions
{
    private const string SetCacheKeyspaceOwner = "ISetCache (UiPath.Caching.Queue)";

    extension(ICachingBuilder builder)
    {
        public ICachingBuilder AddQueueMemory() =>
        builder.AddQueueMemory(KnownCacheProviderNames.InMemory);

        public ICachingBuilder AddQueueMemory(string sectionName) =>
            builder.AddQueueMemory(opt => builder.Configuration.GetSection(sectionName).Bind(opt));

        /// <summary>Registers the in-process backing (<c>InMemory</c>), which needs <c>AddCaching</c> but no Redis. The factory selects providers by <see cref="CacheOptions.DefaultCache"/> (default <c>InMemoryRedis</c>), so point it at <c>InMemory</c> when this is the only registered queue-cache backing.</summary>
        public ICachingBuilder AddQueueMemory(Action<InMemoryQueueCacheOptions> configureOptions)
        {
            ArgumentNullException.ThrowIfNull(builder);
            ArgumentNullException.ThrowIfNull(configureOptions);
            var options = new InMemoryQueueCacheOptions();
            configureOptions(options);
            builder.Services.TryConfigure(configureOptions);
            if (!builder.Enabled || !options.Enabled)
            {
                builder.Services.AddNullQueueCache();
                return builder;
            }

            builder.Services.TryAddMemoryCacheFactory();
            builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IQueueCacheProvider, InMemoryQueueCacheProvider>());
            builder.Services.AddQueueCacheCore();
            return builder;
        }

        public ICachingBuilder AddQueueRedis() =>
            builder.AddQueueRedis(KnownCacheProviderNames.Redis);

        public ICachingBuilder AddQueueRedis(string sectionName) =>
            builder.AddQueueRedis(opt => builder.Configuration.GetSection(sectionName).Bind(opt));

        /// <summary>Registers the Redis backing (<c>Redis</c>).</summary>
        /// <remarks>The core caching and Redis services must already be registered (<c>AddCaching(... builder.AddRedis())</c>); otherwise resolving <see cref="ISetCache"/> throws at first use.</remarks>
        public ICachingBuilder AddQueueRedis(Action<RedisSetCacheOptions> configureOptions)
        {
            ArgumentNullException.ThrowIfNull(builder);
            ArgumentNullException.ThrowIfNull(configureOptions);
            var options = new RedisSetCacheOptions();
            configureOptions.Invoke(options);
            builder.Services.TryConfigure(configureOptions);
            builder.Services.ReserveRedisKeyspace(RedisSetCache.RedisSetKeyspace, SetCacheKeyspaceOwner);
            if (!builder.Enabled || !options.Enabled)
            {
                builder.Services.AddNullQueueCache();
                return builder;
            }

            builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IQueueCacheProvider, RedisQueueCacheProvider>());
            builder.Services.AddQueueCacheCore();
            return builder;
        }

        public ICachingBuilder AddQueueInMemoryRedis() =>
            builder.AddQueueInMemoryRedis(KnownCacheProviderNames.InMemoryRedis);

        public ICachingBuilder AddQueueInMemoryRedis(string sectionName) =>
            builder.AddQueueInMemoryRedis(opt => builder.Configuration.GetSection(sectionName).Bind(opt));

        /// <summary>Registers the multilayer backing (<c>InMemoryRedis</c>): a local in-process snapshot in front of the Redis set cache. Also registers the <c>Redis</c> backing it takes its L2 from, with the same prerequisites as <see cref="AddQueueRedis(ICachingBuilder, Action{RedisSetCacheOptions})"/>.</summary>
        public ICachingBuilder AddQueueInMemoryRedis(Action<InMemoryRedisQueueCacheOptions> configureOptions)
        {
            ArgumentNullException.ThrowIfNull(builder);
            ArgumentNullException.ThrowIfNull(configureOptions);
            var options = new InMemoryRedisQueueCacheOptions();
            configureOptions.Invoke(options);
            builder.Services.TryConfigure(configureOptions);
            builder.Services.ReserveRedisKeyspace(RedisSetCache.RedisSetKeyspace, SetCacheKeyspaceOwner);
            if (!builder.Enabled || !options.Enabled)
            {
                builder.Services.AddNullQueueCache();
                return builder;
            }

            builder.Services.TryAddMemoryCacheFactory();
            // The multilayer provider resolves its Redis L2 through the factory, so the Redis provider must be present; TryAddEnumerable keeps this idempotent with an explicit AddQueueRedis.
            builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IQueueCacheProvider, RedisQueueCacheProvider>());
            builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IQueueCacheProvider, InMemoryRedisQueueCacheProvider>());
            builder.Services.AddQueueCacheCore();
            return builder;
        }
    }

    extension(IServiceCollection services)
    {
        private void AddQueueCacheCore()
        {
            services.TryAddSingleton<IQueueCacheFactory>(sp =>
                new QueueCacheFactory(sp.GetRequiredService<IOptions<CacheOptions>>(), sp.GetServices<IQueueCacheProvider>()));
            // Deferred accessor so a provider can reach the factory without a construction-time cycle
            // (the factory is built from the providers). Mirrors the core's Func<ICacheFactory>.
            services.TryAddTransient<Func<IQueueCacheFactory>>(sp => () => sp.GetRequiredService<IQueueCacheFactory>());
            services.TryAddSingleton<ISetCache>(sp => sp.GetRequiredService<IQueueCacheFactory>().CreateSetCache());
            services.TryAddTransient(typeof(ISetCache<>), typeof(SetCache<>));
        }

        private void AddNullQueueCache()
        {
            services.TryAddSingleton<ISetCache>(NullSetCache.Instance);
            services.TryAddSingleton<IQueueCacheFactory>(NullQueueCacheFactory.Instance);
            services.TryAddTransient(typeof(ISetCache<>), typeof(SetCache<>));
        }
    }
}
