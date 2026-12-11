using UiPath.Caching.Locking;

namespace UiPath.Caching;

/// <summary><see cref="IQueueCacheProvider"/> for the in-process backing: a <see cref="MultilayerSetCache"/> over <see cref="NullSetCache.Instance"/>, so the local tier is the storage and serves mutations as it does while disconnected.</summary>
public sealed class InMemoryQueueCacheProvider : IQueueCacheProvider
{
    private readonly InMemoryQueueCacheOptions _options;
    private readonly IMemoryCacheFactory _memoryCacheFactory;
    private readonly ISerializerProxy<byte[]> _serializer;
    private readonly TimeProvider _clock;
    private readonly Lazy<MultilayerSetCache> _setCache;

    public InMemoryQueueCacheProvider(
        IOptions<InMemoryQueueCacheOptions> optionsAccessor,
        IMemoryCacheFactory memoryCacheFactory,
        ISerializerProxy<byte[]> serializer,
        TimeProvider clock)
    {
        _clock = clock;
        _options = optionsAccessor.Value;
        _memoryCacheFactory = memoryCacheFactory;
        _serializer = serializer;
        _setCache = new Lazy<MultilayerSetCache>(() => BuildSetCache());
        Enabled = _options.Enabled;
    }

    public string Name => KnownCacheProviderNames.InMemory;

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

    private MultilayerSetCache BuildSetCache() =>
        new(Name, NullSetCache.Instance, _memoryCacheFactory, _serializer, _options, _clock);
}
