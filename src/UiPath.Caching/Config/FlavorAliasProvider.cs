namespace UiPath.Caching.Config;

/// <summary>An alias name such as <c>InMemoryRedis</c>: resolves to the flavor of the default transport, or to one plain instance when broadcast is off.</summary>
internal sealed class FlavorAliasProvider(
    string name,
    IReadOnlyList<BroadcastFlavor> flavors,
    Func<bool> enabled,
    Func<bool> broadcastEnable,
    Func<string?> topic,
    IOptions<CacheOptions> cacheOptionsAccessor,
    Func<IEnumerable<ICacheProvider>> providers,
    Func<ICacheProvider> plainFactory) : ICacheProvider
{
    private readonly CacheOptions _cacheOptions = cacheOptionsAccessor.Value;
    private readonly Lazy<ICacheProvider> _plain = new(plainFactory);

    public string Name => name;

    public bool Enabled => enabled();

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
        if (broadcastEnable() && _cacheOptions.BroadcastEnabled)
        {
            var selected = topic();
            var flavor = BroadcastFlavors.OfTopic(flavors, string.IsNullOrWhiteSpace(selected) ? _cacheOptions.DefaultTopic : selected);
            if (flavor is not null
                && providers().FirstOrDefault(p => p.Enabled && string.Equals(p.Name, flavor.Name, StringComparison.OrdinalIgnoreCase)) is { } target)
            {
                return target;
            }
        }

        return _plain.Value;
    }
}
