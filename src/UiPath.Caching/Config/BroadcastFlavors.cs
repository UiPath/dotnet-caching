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

    internal static void Add<TOptions>(IServiceCollection services, BroadcastFlavor[] flavors, Func<IServiceProvider, BroadcastFlavor, ICacheProvider> create, Func<IServiceProvider, ICacheProvider> createAlias)
        where TOptions : class, IMultilayerCacheOptions
    {
        if (services.Any(d => d.ServiceType == typeof(FlavorOptionsSetup<TOptions>)))
        {
            return;
        }

        services.AddSingleton(sp => new FlavorOptionsSetup<TOptions>(sp, flavors));
        services.Insert(0, ServiceDescriptor.Singleton<IConfigureOptions<TOptions>>(static sp => sp.GetRequiredService<FlavorOptionsSetup<TOptions>>()));
        services.Insert(0, ServiceDescriptor.Singleton<IPostConfigureOptions<TOptions>>(static sp => sp.GetRequiredService<FlavorOptionsSetup<TOptions>>()));
        services.AddSingleton(createAlias);
        foreach (var flavor in flavors)
        {
            services.AddSingleton(sp => create(sp, flavor));
        }
    }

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
        return CreateInMemoryRedis(sp, flavor.Name, IsAvailable(sp, options.BroadcastEnable, flavor), Options.Create(options));
    }

    internal static InMemoryRedisCacheProvider CreateInMemoryRedisPlain(IServiceProvider sp) =>
        CreateInMemoryRedis(sp, KnownCacheProviderNames.InMemoryRedis, available: true, sp.GetRequiredService<IOptions<InMemoryRedisCacheOptions>>());

    internal static InMemoryCacheProvider CreateInMemory(IServiceProvider sp, BroadcastFlavor flavor)
    {
        var options = sp.GetRequiredService<IOptionsMonitor<InMemoryCacheOptions>>().Get(flavor.Name);
        return CreateInMemory(sp, flavor.Name, IsAvailable(sp, options.BroadcastEnable, flavor), Options.Create(options));
    }

    internal static InMemoryCacheProvider CreateInMemoryPlain(IServiceProvider sp) =>
        CreateInMemory(sp, KnownCacheProviderNames.InMemory, available: true, sp.GetRequiredService<IOptions<InMemoryCacheOptions>>());

    private static InMemoryRedisCacheProvider CreateInMemoryRedis(IServiceProvider sp, string name, bool available, IOptions<InMemoryRedisCacheOptions> options) =>
        new(
            name,
            available,
            options,
            sp.GetRequiredService<IOptions<CacheOptions>>(),
            sp.GetRequiredService<IMemoryCacheFactory>(),
            sp.GetRequiredService<Func<ICacheFactory>>(),
            sp.GetRequiredService<IChangeTokenFactory>(),
            sp.GetRequiredService<ITopicFactory>(),
            sp.GetRequiredService<ICacheEventFactory>(),
            sp.GetRequiredService<ICachingTelemetryProvider>(),
            sp.GetRequiredService<ILoggerFactory>(),
            sp.GetRequiredService<IDistributedLock>(),
            sp.GetRequiredService<ICachePolicyFactory>(),
            sp.GetRequiredService<TimeProvider>(),
            sp.GetService<IKeyMaskingPolicy>());

    private static InMemoryCacheProvider CreateInMemory(IServiceProvider sp, string name, bool available, IOptions<InMemoryCacheOptions> options) =>
        new(
            name,
            available,
            options,
            sp.GetRequiredService<IOptions<CacheOptions>>(),
            sp.GetRequiredService<IMemoryCacheFactory>(),
            sp.GetRequiredService<ICacheEventFactory>(),
            sp.GetRequiredService<IChangeTokenFactory>(),
            sp.GetRequiredService<ITopicFactory>(),
            sp.GetRequiredService<ICachingTelemetryProvider>(),
            sp.GetRequiredService<ILoggerFactory>(),
            sp.GetRequiredService<ICachePolicyFactory>(),
            sp.GetRequiredService<TimeProvider>(),
            sp.GetService<IKeyMaskingPolicy>());
}
