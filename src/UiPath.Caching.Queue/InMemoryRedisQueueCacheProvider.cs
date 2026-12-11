using UiPath.Caching.Locking;

namespace UiPath.Caching;

/// <summary><see cref="IQueueCacheProvider"/> for the multilayer backing: a local snapshot (L1) in front of the Redis set cache (L2), taken from <see cref="IQueueCacheFactory"/> through a <see cref="Func{TResult}"/> resolved lazily, since the factory is built from the providers and a direct dependency would be a construction-time cycle.</summary>
public sealed class InMemoryRedisQueueCacheProvider : IQueueCacheProvider
{
    private readonly InMemoryRedisQueueCacheOptions _options;
    private readonly IMemoryCacheFactory _memoryCacheFactory;
    private readonly Lazy<IQueueCacheFactory> _queueCacheFactory;
    private readonly ISerializerProxy<byte[]> _serializer;
    private readonly TimeProvider _clock;
    private readonly Lazy<MultilayerSetCache> _setCache;

    public InMemoryRedisQueueCacheProvider(
        IOptions<InMemoryRedisQueueCacheOptions> optionsAccessor,
        IMemoryCacheFactory memoryCacheFactory,
        Func<IQueueCacheFactory> queueCacheFactoryAccessor,
        ISerializerProxy<byte[]> serializer,
        TimeProvider clock)
    {
        _clock = clock;
        _options = optionsAccessor.Value;
        _memoryCacheFactory = memoryCacheFactory;
        _queueCacheFactory = new Lazy<IQueueCacheFactory>(queueCacheFactoryAccessor);
        _serializer = serializer;
        _setCache = new Lazy<MultilayerSetCache>(() => BuildSetCache());
        Enabled = _options.Enabled;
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

    private MultilayerSetCache BuildSetCache()
    {
        var inner = _queueCacheFactory.Value.CreateSetCache(KnownCacheProviderNames.Redis);
        return new(Name, inner, _memoryCacheFactory, _serializer, _options, _clock);
    }
}
