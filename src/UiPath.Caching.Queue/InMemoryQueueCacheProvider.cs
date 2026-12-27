namespace UiPath.Caching;

/// <summary><see cref="IQueueCacheProvider"/> for the in-process backing: a <see cref="MultilayerSetCache"/> over <see cref="NullSetCache.Instance"/>, so the local tier is the storage and serves mutations as it does while disconnected.</summary>
public sealed class InMemoryQueueCacheProvider : IQueueCacheProvider
{
    private readonly Lazy<MultilayerSetCache> _setCache;

    public InMemoryQueueCacheProvider(
        IOptions<InMemoryQueueCacheOptions> optionsAccessor,
        IMemoryCacheFactory memoryCacheFactory,
        ISerializerProxy<byte[]> serializer,
        TimeProvider clock)
    {
        var options = optionsAccessor.Value;
        Enabled = options.Enabled;
        _setCache = new Lazy<MultilayerSetCache>(() =>
            new MultilayerSetCache(Name, NullSetCache.Instance, memoryCacheFactory, serializer, options, clock));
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
}
