namespace UiPath.Caching;

/// <summary>One cache of the application, named by its provider, key strategy and policy. Give it to <see cref="CacheFactoryExtensions"/> <c>CreateCacheFrom</c> to get the cache.</summary>
public abstract class CacheDefinition
{
    private protected CacheDefinition(string name, string provider, ICacheKeyStrategy keys, CachePolicy? policy, Type valueType)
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

    /// <summary>The name that tells this cache from the others.</summary>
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
    public static CacheDefinition<T> Create<T>(string name, string provider, ICacheKeyStrategy keys, CachePolicy? policy = null)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return new(name, provider, keys, policy);
    }

    /// <summary>A definition of a cache of <typeparamref name="TValue"/> whose keys are values of <typeparamref name="TKey"/>.</summary>
    /// <param name="name">The name that tells this definition from the others.</param>
    /// <param name="provider">The cache provider, such as <see cref="KnownCacheProviderNames.InMemoryRedis"/>.</param>
    /// <param name="keys">The key strategy, which names the cache's keys.</param>
    /// <param name="policy">The policy; null leaves it to the factory's default.</param>
    /// <param name="keyFormat">Gives the key of the cache for a <typeparamref name="TKey"/>; null is allowed for <c>string</c>, <c>int</c>, <c>long</c> and <c>Guid</c>.</param>
    /// <exception cref="ArgumentException"><paramref name="keyFormat"/> is null and <typeparamref name="TKey"/> has no default format.</exception>
    public static CacheDefinition<TKey, TValue> Create<TKey, TValue>(string name, string provider, ICacheKeyStrategy keys, CachePolicy? policy = null, Func<TKey, CacheKey>? keyFormat = null)
    {
        keyFormat ??= CacheKeyFormat.Default<TKey>()
            ?? throw new ArgumentException($"Keys of type {typeof(TKey)} have no default format: a key formatter is required.", nameof(keyFormat));
        return new(name, provider, keys, policy, keyFormat);
    }

    /// <summary>The key as <see cref="KeyStrategy"/> names it; the provider may name it again before it is stored.</summary>
    internal abstract CacheKey GetCacheKey(CacheKey key);
}
