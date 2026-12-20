namespace UiPath.Caching.Config;

/// <summary>An alias name such as <c>InMemoryRedis</c>: resolves to the flavor of the default transport, or to one plain instance when broadcast is off, there is no topic factory, or the topic is not a known transport.</summary>
internal sealed class FlavorAliasProvider(
    string name,
    IReadOnlyList<BroadcastFlavor> flavors,
    Func<bool> enabled,
    Func<bool> broadcastEnable,
    Func<string?> topic,
    IOptions<CacheOptions> cacheOptionsAccessor,
    Func<ITopicFactory> topicFactory,
    Func<IEnumerable<ICacheProvider>> providers,
    Func<ICacheProvider> plainFactory) : ICacheProvider, IFlavorAlias, IProviderKeyStrategy
{
    private readonly Lazy<ICacheProvider> _plain = new(plainFactory);
    private CacheFactory? _factory;
    private int _disposed;

    public string Name => name;

    public bool Enabled => enabled() && Select() is not { Plain: false, Target: null };

    public bool DelegatesToFlavor => Select().Target is not null;

    ICacheKeyStrategy? IProviderKeyStrategy.ProviderKeyStrategy
    {
        get => Resolved() is IProviderKeyStrategy layered ? layered.ProviderKeyStrategy : null;
    }

    internal bool BaseEnabled => enabled();

    public ICache CreateCache() =>
        Target().CreateCache();

    public IHashCache CreateHashCache() =>
        Target().CreateHashCache();

    public void Attach(CacheFactory factory) => _factory = factory;

    public string? Problem()
    {
        if (!enabled() || Select() is not { Plain: false, Target: null, Wanted: { } wanted })
        {
            return null;
        }

        return $"{name} selects the {wanted.Topic} transport, but {wanted.Name} is not available, so broadcast would be off. Enable the {wanted.Topic} transport and {wanted.Name}, or point {name}:Topic or DefaultTopic at an available one.";
    }

    public void Start()
    {
        if (!enabled())
        {
            return;
        }

        if (Resolved() is IStartupChecks checks)
        {
            checks.RunStartupChecks();
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }

        if (_plain.IsValueCreated)
        {
            _plain.Value.Dispose();
        }
    }

    /// <summary>The provider this alias builds its caches from now: the plain one, the flavor it selects, or null when the selected flavor is not available.</summary>
    internal ICacheProvider? Resolved()
    {
        var selection = Select();
        return selection.Plain ? _plain.Value : selection.Target;
    }

    private (ICacheProvider? Target, bool Plain, BroadcastFlavor? Wanted) Select()
    {
        var cacheOptions = cacheOptionsAccessor.Value;
        if (!broadcastEnable() || !cacheOptions.BroadcastEnabled || topicFactory() is not TopicFactory)
        {
            return (null, true, null);
        }

        var selected = topic();
        var flavor = BroadcastFlavors.OfTopic(flavors, string.IsNullOrWhiteSpace(selected) ? cacheOptions.DefaultTopic : selected);
        if (flavor is null)
        {
            return (null, true, null);
        }

        var target = _factory?.FindProvider(flavor.Name) ?? providers().FirstOrDefault(p => string.Equals(p.Name, flavor.Name, StringComparison.OrdinalIgnoreCase));
        return (target is { Enabled: true } ? target : null, false, flavor);
    }

    private ICacheProvider Target()
    {
        var selection = Select();
        return selection.Plain ? _plain.Value : selection.Target ?? throw new InvalidOperationException($"{name} resolves to a flavor that is not available.");
    }
}
