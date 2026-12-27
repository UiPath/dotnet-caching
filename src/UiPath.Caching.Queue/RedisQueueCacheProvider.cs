namespace UiPath.Caching;

/// <summary><see cref="IQueueCacheProvider"/> for the Redis backing; lazily builds a <see cref="Redis.RedisSetCache"/> over the shared Redis connection.</summary>
public sealed class RedisQueueCacheProvider : IQueueCacheProvider
{
    private readonly Lazy<RedisSetCache> _setCache;

    public RedisQueueCacheProvider(
        IOptions<RedisCacheOptions> redisCacheOptions,
        IOptions<CacheOptions> cacheOptions,
        IOptions<RedisSetCacheOptions> setCacheOptions,
        IRedisConnector redis,
        ISerializerProxy<byte[]> serializerProxy,
        IResiliencePipelineProvider resiliencePipelineProvider,
        ICachingTelemetryProvider cachingTelemetryProvider,
        ILoggerFactory loggerFactory,
        ICachePolicyFactory policyFactory,
        TimeProvider clock)
    {
        var redisOptions = redisCacheOptions.Value;
        var options = cacheOptions.Value;
        var setOptions = setCacheOptions.Value;
        Enabled = setOptions.Enabled;
        _setCache = new Lazy<RedisSetCache>(() => new RedisSetCache(
            redis,
            serializerProxy,
            resiliencePipelineProvider,
            cachingTelemetryProvider ?? NullTelemetryProvider.Instance,
            redisOptions,
            options,
            setOptions,
            policyFactory,
            clock,
            (loggerFactory ?? NullLoggerFactory.Instance).CreateLogger<RedisSetCache>()));
    }

    public string Name => KnownCacheProviderNames.Redis;

    public bool Enabled { get; }

    public ISetCache CreateSetCache() =>
        _setCache.Value;

    public void Dispose()
    {
        if (_setCache.IsValueCreated)
        {
            _setCache.Value.Dispose();
        }
    }
}
