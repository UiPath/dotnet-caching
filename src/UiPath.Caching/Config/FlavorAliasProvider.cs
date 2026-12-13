namespace UiPath.Caching.Config;

/// <summary>An alias name such as <c>InMemoryRedis</c>: resolves to the flavor of the default transport, or to one plain instance when broadcast is off or the topic is not a known transport.</summary>
internal sealed class FlavorAliasProvider(
    string name,
    IReadOnlyList<BroadcastFlavor> flavors,
    Func<bool> enabled,
    Func<bool> broadcastEnable,
    Func<string?> topic,
    IOptions<CacheOptions> cacheOptionsAccessor,
    Func<IEnumerable<ICacheProvider>> providers,
    Func<ICacheProvider> plainFactory) : ICacheProvider, IFlavorAlias
{
    private readonly Lazy<ICacheProvider> _plain = new(plainFactory);
    private readonly Lazy<(ICacheProvider? Flavor, bool Plain)> _selection = new(() => Select(flavors, broadcastEnable, topic, cacheOptionsAccessor.Value, providers));

    public string Name => name;

    public bool Enabled => enabled() && (_selection.Value.Plain || _selection.Value.Flavor is not null);

    public bool DelegatesToFlavor => _selection.Value.Flavor is not null;

    internal bool BaseEnabled => enabled();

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

    private static (ICacheProvider? Flavor, bool Plain) Select(
        IReadOnlyList<BroadcastFlavor> flavors,
        Func<bool> broadcastEnable,
        Func<string?> topic,
        CacheOptions cacheOptions,
        Func<IEnumerable<ICacheProvider>> providers)
    {
        if (!broadcastEnable() || !cacheOptions.BroadcastEnabled)
        {
            return (null, true);
        }

        var selected = topic();
        var flavor = BroadcastFlavors.OfTopic(flavors, string.IsNullOrWhiteSpace(selected) ? cacheOptions.DefaultTopic : selected);
        if (flavor is null)
        {
            return (null, true);
        }

        var target = providers().FirstOrDefault(p => string.Equals(p.Name, flavor.Name, StringComparison.OrdinalIgnoreCase));
        return (target is { Enabled: true } ? target : null, false);
    }

    private ICacheProvider Target() =>
        _selection.Value.Plain ? _plain.Value : _selection.Value.Flavor ?? throw new InvalidOperationException($"{name} resolves to a flavor that is not available.");
}
