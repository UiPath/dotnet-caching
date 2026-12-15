using UiPath.Caching.Locking;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Config;

internal static class BroadcastFlavors
{
    internal static readonly BroadcastFlavor[] InMemoryRedis =
    [
        new(KnownCacheProviderNames.InMemoryRedisStreams, KnownCacheProviderNames.InMemoryRedis, KnownTopicNames.RedisStreams),
        new(KnownCacheProviderNames.InMemoryRedisPubSub, KnownCacheProviderNames.InMemoryRedis, KnownTopicNames.RedisPubSub),
    ];

    internal static readonly BroadcastFlavor[] InMemory =
    [
        new(KnownCacheProviderNames.InMemoryStreams, KnownCacheProviderNames.InMemory, KnownTopicNames.RedisStreams),
        new(KnownCacheProviderNames.InMemoryPubSub, KnownCacheProviderNames.InMemory, KnownTopicNames.RedisPubSub),
    ];

    internal static void AddEventServices(ICachingBuilder builder) =>
        builder.RegisterOnCompleteCallback(typeof(BroadcastFlavors), b =>
        {
            b.Services.TryAddSingleton<IChangeTokenFactory, ChangeTokenFactory<byte[]>>();
            b.Services.TryAddSingleton<IEventFormatterProxy<ICacheEvent>, CacheEventFormatter>();
            b.Services.TryAddSingleton<ICacheEventFactory, CacheEventFactory>();
        });

    internal static void Add<TOptions>(
        IServiceCollection services,
        BroadcastFlavor[] flavors,
        Func<IServiceProvider, BroadcastFlavor, ICacheProvider> create,
        Func<IServiceProvider, ICacheProvider> createAlias,
        Func<TOptions, bool> broadcastOf,
        Action<TOptions, bool> setBroadcast)
        where TOptions : class, IMultilayerCacheOptions, new()
    {
        if (services.Any(d => d.ServiceType == typeof(IOptionsFactory<TOptions>)))
        {
            return;
        }

        services.AddSingleton<IOptionsFactory<TOptions>>(sp => new FlavorOptionsFactory<TOptions>(sp, flavors, broadcastOf, setBroadcast));
        services.AddSingleton(createAlias);
        foreach (var flavor in flavors)
        {
            services.AddSingleton(sp => create(sp, flavor));
        }
    }

    internal static void BindSections<TOptions>(ICachingBuilder builder, IEnumerable<BroadcastFlavor> flavors)
        where TOptions : class
    {
        foreach (var name in flavors.Select(flavor => flavor.Name))
        {
            var section = builder.Configuration.GetSection(name);
            // No configuration: binding the null section sets nothing, and the binder costs host start.
            if (section is NullConfigurationSection { Value: null })
            {
                continue;
            }

            RemovedConfigurationKeys.ThrowIfPresent(section, RemovedConfigurationKeys.Multilayer);
            builder.Services.Configure<TOptions>(name, options => section.Bind(options));
        }
    }

    internal static string MaskingName(string cacheName) =>
        InMemoryRedis.Concat(InMemory).FirstOrDefault(f => string.Equals(f.Name, cacheName, StringComparison.OrdinalIgnoreCase))?.Alias ?? cacheName;

    internal static bool IsMemoryOnly(string? providerName) =>
        string.Equals(providerName, KnownCacheProviderNames.InMemory, StringComparison.OrdinalIgnoreCase)
        || InMemory.Any(f => string.Equals(f.Name, providerName, StringComparison.OrdinalIgnoreCase));

    internal static BroadcastFlavor? Find(IEnumerable<BroadcastFlavor> flavors, string? name) =>
        flavors.FirstOrDefault(f => string.Equals(f.Name, name, StringComparison.OrdinalIgnoreCase));

    internal static BroadcastFlavor? OfTopic(IEnumerable<BroadcastFlavor> flavors, string? topic) =>
        flavors.FirstOrDefault(f => string.Equals(f.Topic, topic, StringComparison.OrdinalIgnoreCase));

    internal static bool IsAvailable(IServiceProvider sp, bool broadcastEnable, BroadcastFlavor flavor) =>
        broadcastEnable
        && sp.GetRequiredService<IOptions<CacheOptions>>().Value.BroadcastEnabled
        && sp.GetRequiredService<ITopicFactory>().ProviderNames.Contains(flavor.Topic, StringComparer.OrdinalIgnoreCase);

    internal static InMemoryRedisCacheProvider CreateInMemoryRedis(IServiceProvider sp, BroadcastFlavor flavor)
    {
        var options = sp.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>().Get(flavor.Name);
        return CreateInMemoryRedis(sp, flavor.Name, flavor.Alias, IsAvailable(sp, options.BroadcastEnable, flavor), Options.Create(options));
    }

    internal static InMemoryRedisCacheProvider CreateInMemoryRedisPlain(IServiceProvider sp) =>
        CreateInMemoryRedis(sp, KnownCacheProviderNames.InMemoryRedis, KnownCacheProviderNames.InMemoryRedis, available: true, sp.GetRequiredService<IOptions<InMemoryRedisCacheOptions>>());

    internal static InMemoryCacheProvider CreateInMemory(IServiceProvider sp, BroadcastFlavor flavor)
    {
        var options = sp.GetRequiredService<IOptionsMonitor<InMemoryCacheOptions>>().Get(flavor.Name);
        return CreateInMemory(sp, flavor.Name, flavor.Alias, IsAvailable(sp, options.BroadcastEnable, flavor), Options.Create(options));
    }

    internal static InMemoryCacheProvider CreateInMemoryPlain(IServiceProvider sp) =>
        CreateInMemory(sp, KnownCacheProviderNames.InMemory, KnownCacheProviderNames.InMemory, available: true, sp.GetRequiredService<IOptions<InMemoryCacheOptions>>());

    // With broadcast off the provider drops the change token and event factories, so they are not built.
    private static InMemoryRedisCacheProvider CreateInMemoryRedis(IServiceProvider sp, string name, string baseName, bool available, IOptions<InMemoryRedisCacheOptions> options) =>
        new(
            name,
            available,
            deferChecks: true,
            options,
            sp.GetRequiredService<IOptions<CacheOptions>>(),
            sp.GetRequiredService<IMemoryCacheFactory>(),
            sp.GetRequiredService<Func<ICacheFactory>>(),
            options.Value.BroadcastEnable ? sp.GetRequiredService<IChangeTokenFactory>() : NullChangeTokenFactory.Instance,
            sp.GetRequiredService<ITopicFactory>(),
            options.Value.BroadcastEnable ? sp.GetRequiredService<ICacheEventFactory>() : NullCacheEventFactory.Instance,
            sp.GetRequiredService<ICachingTelemetryProvider>(),
            sp.GetRequiredService<ILoggerFactory>(),
            sp.GetRequiredService<IDistributedLock>(),
            sp.GetRequiredService<ICachePolicyFactory>(),
            sp.GetRequiredService<TimeProvider>(),
            BaseNameMaskingPolicy.For(sp.GetService<IKeyMaskingPolicy>(), baseName));

    // With broadcast off the provider drops the change token and event factories, so they are not built. The topic factory is still resolved: it fails a broadcast host with no Redis connection.
    private static InMemoryCacheProvider CreateInMemory(IServiceProvider sp, string name, string baseName, bool available, IOptions<InMemoryCacheOptions> options) =>
        new(
            name,
            available,
            deferChecks: true,
            options,
            sp.GetRequiredService<IOptions<CacheOptions>>(),
            sp.GetRequiredService<IMemoryCacheFactory>(),
            options.Value.BroadcastEnable ? sp.GetRequiredService<ICacheEventFactory>() : NullCacheEventFactory.Instance,
            options.Value.BroadcastEnable ? sp.GetRequiredService<IChangeTokenFactory>() : NullChangeTokenFactory.Instance,
            sp.GetRequiredService<ITopicFactory>(),
            sp.GetRequiredService<ICachingTelemetryProvider>(),
            sp.GetRequiredService<ILoggerFactory>(),
            sp.GetRequiredService<ICachePolicyFactory>(),
            sp.GetRequiredService<TimeProvider>(),
            BaseNameMaskingPolicy.For(sp.GetService<IKeyMaskingPolicy>(), baseName));
}
