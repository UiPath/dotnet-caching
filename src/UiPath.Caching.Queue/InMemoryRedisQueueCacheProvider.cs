namespace UiPath.Caching;

/// <summary><see cref="IQueueCacheProvider"/> for the multilayer backing: a local snapshot (L1) in front of the Redis set cache (L2), taken from <see cref="IQueueCacheFactory"/> through a <see cref="Func{TResult}"/> resolved lazily, since the factory is built from the providers and a direct dependency would be a construction-time cycle.</summary>
public sealed class InMemoryRedisQueueCacheProvider : IQueueCacheProvider
{
    private readonly Lazy<MultilayerSetCache> _setCache;

    public InMemoryRedisQueueCacheProvider(
        IOptions<InMemoryRedisQueueCacheOptions> optionsAccessor,
        IMemoryCacheFactory memoryCacheFactory,
        Func<IQueueCacheFactory> queueCacheFactoryAccessor,
        ISerializerProxy<byte[]> serializer,
        TimeProvider clock)
    {
        ArgumentNullException.ThrowIfNull(queueCacheFactoryAccessor);
        var options = optionsAccessor.Value;
        Enabled = options.Enabled;
        _setCache = new Lazy<MultilayerSetCache>(() =>
            new MultilayerSetCache(Name, queueCacheFactoryAccessor().CreateSetCache(KnownCacheProviderNames.Redis), memoryCacheFactory, serializer, options, clock));
    }

    public string Name => KnownCacheProviderNames.InMemoryRedis;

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
