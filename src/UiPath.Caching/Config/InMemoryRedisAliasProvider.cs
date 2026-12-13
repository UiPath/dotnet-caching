namespace UiPath.Caching.Config;

/// <summary>The <c>InMemoryRedis</c> name: resolves to the flavor of the default transport, or to one plain instance when broadcast is off.</summary>
internal sealed class InMemoryRedisAliasProvider(
    IOptions<InMemoryRedisCacheOptions> optionsAccessor,
    IOptions<CacheOptions> cacheOptionsAccessor,
    Func<IEnumerable<ICacheProvider>> providers,
    Func<InMemoryRedisCacheProvider> plainFactory) : ICacheProvider
{
    private readonly InMemoryRedisCacheOptions _options = optionsAccessor.Value;
    private readonly CacheOptions _cacheOptions = cacheOptionsAccessor.Value;
    private readonly Lazy<InMemoryRedisCacheProvider> _plain = new(plainFactory);

    public string Name => KnownCacheProviderNames.InMemoryRedis;

    public bool Enabled => _options.Enabled;

    public ICache CreateCache() =>
        Target().CreateCache();

    public IHashCache CreateHashCache() =>
        Target().CreateHashCache();

    public void Dispose()
    {
        if (_plain.IsValueCreated)
        {
            _plain.Value.Dispose();
        }
    }

    private ICacheProvider Target()
    {
        if (_options.BroadcastEnable && _cacheOptions.BroadcastEnabled)
        {
            var flavor = InMemoryRedisFlavors.FlavorOfTopic(string.IsNullOrWhiteSpace(_options.Topic) ? _cacheOptions.DefaultTopic : _options.Topic);
            if (flavor is not null
                && providers().FirstOrDefault(p => p.Enabled && string.Equals(p.Name, flavor, StringComparison.OrdinalIgnoreCase)) is { } target)
            {
                return target;
            }
        }

        return _plain.Value;
    }
}
