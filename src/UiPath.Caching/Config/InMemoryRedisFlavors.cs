using UiPath.Caching.Locking;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Config;

internal static class InMemoryRedisFlavors
{
    internal static readonly string[] Names = [KnownCacheProviderNames.InMemoryRedisStreams, KnownCacheProviderNames.InMemoryRedisPubSub];

    internal static string? TopicOf(string? flavor) =>
        string.Equals(flavor, KnownCacheProviderNames.InMemoryRedisStreams, StringComparison.OrdinalIgnoreCase) ? KnownTopicNames.RedisStreams
        : string.Equals(flavor, KnownCacheProviderNames.InMemoryRedisPubSub, StringComparison.OrdinalIgnoreCase) ? KnownTopicNames.RedisPubSub
        : null;

    internal static string? FlavorOfTopic(string? topic) =>
        string.Equals(topic, KnownTopicNames.RedisStreams, StringComparison.OrdinalIgnoreCase) ? KnownCacheProviderNames.InMemoryRedisStreams
        : string.Equals(topic, KnownTopicNames.RedisPubSub, StringComparison.OrdinalIgnoreCase) ? KnownCacheProviderNames.InMemoryRedisPubSub
        : null;

    internal static InMemoryRedisCacheProvider CreateFlavor(IServiceProvider sp, string flavor)
    {
        var options = sp.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>().Get(flavor);
        var cacheOptions = sp.GetRequiredService<IOptions<CacheOptions>>();
        var topicFactory = sp.GetRequiredService<ITopicFactory>();
        var transport = TopicOf(flavor)!;
        var available = options.BroadcastEnable
            && cacheOptions.Value.BroadcastEnabled
            && topicFactory.ProviderNames.Contains(transport, StringComparer.OrdinalIgnoreCase);
        return Create(sp, flavor, available, Options.Create(options));
    }

    internal static InMemoryRedisCacheProvider CreatePlain(IServiceProvider sp) =>
        Create(sp, KnownCacheProviderNames.InMemoryRedis, available: true, sp.GetRequiredService<IOptions<InMemoryRedisCacheOptions>>());

    private static InMemoryRedisCacheProvider Create(IServiceProvider sp, string name, bool available, IOptions<InMemoryRedisCacheOptions> options) =>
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
}
