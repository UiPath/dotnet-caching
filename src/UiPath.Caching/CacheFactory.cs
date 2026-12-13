using UiPath.Caching.Config;

namespace UiPath.Caching;

public sealed class CacheFactory : ICacheFactory, IPolicyDefaults
{
    private const string NotAProvider = "which is neither a registered cache provider nor a known provider name";

    private readonly Dictionary<string, ICacheProvider> _providers = [with(StringComparer.OrdinalIgnoreCase)];
    private readonly CacheOptions _options;
    private readonly string? _disabledProviderFallback;
    private volatile bool _disposed;

    public CacheFactory(IOptions<CacheOptions> cacheOptions)
        : this(cacheOptions, [], policyFactory: null)
    {
    }

    public CacheFactory(IOptions<CacheOptions> cacheOptions, IEnumerable<ICacheProvider> providers)
        : this(cacheOptions, providers, policyFactory: null)
    {
    }

    public CacheFactory(IOptions<CacheOptions> cacheOptions, IEnumerable<ICacheProvider> providers, ICachePolicyFactory? policyFactory)
    {
        _options = cacheOptions.Value;
        PolicyFactory = policyFactory;
        foreach (var provider in providers)
        {
            AddProvider(provider);
        }

        foreach (var alias in _providers.Values.OfType<IFlavorAlias>())
        {
            alias.Start();
        }

        _disabledProviderFallback = ValidatedFallback(_options.DisabledProviderFallback);
    }

    public IEnumerable<string> ProviderNames => _providers.Values.Where(p => p.Enabled && p is not IFlavorAlias { DelegatesToFlavor: true }).Select(p => p.Name);

    public ICachePolicyFactory? PolicyFactory { get; }

    public void AddProvider(ICacheProvider provider)
    {
        this.ThrowIfDisposed(_disposed);
        _providers[provider.Name] = provider;
        (provider as IFlavorAlias)?.Attach(this);
    }

    public ICache CreateCache(string? providerName = null) =>
        _disabledProviderFallback is null || string.IsNullOrWhiteSpace(providerName)
            ? GetProvider(providerName ?? _options.DefaultCache)?.CreateCache() ?? DefaultCache()
            : ResolveProvider(providerName, _disabledProviderFallback)?.CreateCache() ?? NullCache.Instance;

    public IHashCache CreateHashCache(string? providerName = null) =>
        _disabledProviderFallback is null || string.IsNullOrWhiteSpace(providerName)
            ? GetProvider(providerName ?? _options.DefaultCache)?.CreateHashCache() ?? DefaultHashCache()
            : ResolveProvider(providerName, _disabledProviderFallback)?.CreateHashCache() ?? NullHashCache.Instance;

    public void Dispose()
    {
        foreach (var p in _providers)
        {
            try
            {
                p.Value.Dispose();
            }
            catch
            {
                // Swallow exceptions on dispose
            }
        }
        _providers.Clear();
        _disposed = true;
    }

    internal ICacheProvider? FindProvider(string providerName) =>
        _providers.GetValueOrDefault(providerName);

    private ICache DefaultCache() => GetProvider(_options.DefaultCache)?.CreateCache() ?? NullCache.Instance;

    private IHashCache DefaultHashCache() => GetProvider(_options.DefaultCache)?.CreateHashCache() ?? NullHashCache.Instance;

    // With DisabledProviderFallback set, a known provider that is off takes it, and that one off gives the null cache.
    private ICacheProvider? ResolveProvider(string providerName, string fallback) =>
        IsKnown(providerName)
            ? GetProvider(providerName) ?? GetProvider(fallback)
            : throw new ArgumentException($"'{providerName}' {NotAProvider}.", nameof(providerName));

    // Unset or blank leaves the factory as it always was; a name is checked when the factory is built, not at first use.
    private string? ValidatedFallback(string? fallback)
    {
        if (string.IsNullOrWhiteSpace(fallback))
        {
            return null;
        }

        return IsKnown(fallback)
            ? fallback
            : throw new OptionsValidationException(Options.DefaultName, typeof(CacheOptions), [$"DisabledProviderFallback names '{fallback}', {NotAProvider}."]);
    }

    private bool IsKnown(string providerName) =>
        _providers.ContainsKey(providerName)
        || string.Equals(providerName, KnownCacheProviderNames.InMemory, StringComparison.OrdinalIgnoreCase)
        || string.Equals(providerName, KnownCacheProviderNames.Redis, StringComparison.OrdinalIgnoreCase)
        || string.Equals(providerName, KnownCacheProviderNames.InMemoryRedis, StringComparison.OrdinalIgnoreCase)
        || string.Equals(providerName, KnownCacheProviderNames.InMemoryRedisStreams, StringComparison.OrdinalIgnoreCase)
        || string.Equals(providerName, KnownCacheProviderNames.InMemoryRedisPubSub, StringComparison.OrdinalIgnoreCase)
        || string.Equals(providerName, KnownCacheProviderNames.InMemoryStreams, StringComparison.OrdinalIgnoreCase)
        || string.Equals(providerName, KnownCacheProviderNames.InMemoryPubSub, StringComparison.OrdinalIgnoreCase);

    private ICacheProvider? GetProvider(string providerName) =>
        _providers.TryGetValue(providerName, out var provider) && provider.Enabled ? provider : null;
}
