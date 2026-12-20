namespace UiPath.Caching;

/// <summary>One cache of the application, named by its provider, key strategy and policy: the single source for the factory that builds it and for an instance move that moves its keys, so the move key is the factory key by construction.</summary>
/// <remarks>Create it with <see cref="Create{T}"/>, give it to <see cref="CacheFactoryExtensions"/> <c>CreateCache</c> to get the cache, and to the instance move's <c>AddLibraryCache</c>.</remarks>
public abstract class LibraryCacheDefinition
{
    private protected LibraryCacheDefinition(string name, string provider, ICacheKeyStrategy keys, CachePolicy? policy, Type valueType)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentException.ThrowIfNullOrWhiteSpace(provider);
        ArgumentNullException.ThrowIfNull(keys);
        Name = name;
        Provider = provider;
        KeyStrategy = keys;
        Policy = policy;
        ValueType = valueType;
    }

    /// <summary>The name that tells this cache from the others, also the name of its cache in an instance move.</summary>
    public string Name { get; }

    /// <summary>The name of the cache provider the cache is created from.</summary>
    public string Provider { get; }

    /// <summary>The strategy that names the keys of the cache.</summary>
    public ICacheKeyStrategy KeyStrategy { get; }

    /// <summary>The policy of the cache; null leaves it to the factory's default.</summary>
    public CachePolicy? Policy { get; }

    /// <summary>The type of the values the cache holds.</summary>
    public Type ValueType { get; }

    /// <summary>A definition of a cache of <typeparamref name="T"/>.</summary>
    /// <param name="name">The name that tells this definition from the others.</param>
    /// <param name="provider">The cache provider, such as <see cref="KnownCacheProviderNames.InMemoryRedis"/>.</param>
    /// <param name="keys">The key strategy, which names the cache's keys.</param>
    /// <param name="policy">The policy; null leaves it to the factory's default.</param>
    /// <exception cref="NotCacheableException"><typeparamref name="T"/> is a type no cache can hold, as <c>int</c>, whose default cannot stand for an absent value: the cache the factory builds from the definition would throw on every call.</exception>
    public static LibraryCacheDefinition<T> Create<T>(string name, string provider, ICacheKeyStrategy keys, CachePolicy? policy = null)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return new(name, provider, keys, policy);
    }

    /// <summary>The key as the cache names it before the Redis tier does: the key strategy applied as the cache applies it.</summary>
    internal abstract CacheKey GetCacheKey(CacheKey key);
}
