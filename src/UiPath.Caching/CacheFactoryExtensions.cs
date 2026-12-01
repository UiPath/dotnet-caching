namespace UiPath.Caching;

public static class CacheFactoryExtensions
{
    public static ICache<T> CreateCache<T>(this ICacheFactory factory, string? providerName = null) =>
        new Cache<T>(factory.CreateCache(providerName));

    /// <summary>
    /// A typed cache on <paramref name="providerName"/> with <paramref name="keyStrategy"/> and <paramref name="policy"/>, returned as
    /// <see cref="ICache{T}"/> as the overload without them returns it. It calls <see cref="ICacheFactory.CreateCache(string)"/> with the
    /// provider as passed, so the factory decides what a disabled or unknown name gives. A null <paramref name="keyStrategy"/> keeps the
    /// default key strategy.
    /// </summary>
    public static ICache<T> CreateCache<T>(this ICacheFactory factory, string providerName, ICacheKeyStrategy? keyStrategy = null, CachePolicy? policy = null)
    {
        ArgumentNullException.ThrowIfNull(factory);
        ArgumentException.ThrowIfNullOrWhiteSpace(providerName);
        return new Cache<T>(factory.CreateCache(providerName), keyStrategy, policy);
    }

    public static IHashCache<T> CreateHashCache<T>(this ICacheFactory factory, string? providerName = null) =>
        new HashCache<T>(factory.CreateHashCache(providerName));

    /// <summary>The hash cache counterpart of <see cref="CreateCache{T}(ICacheFactory, string, ICacheKeyStrategy?, CachePolicy?)"/>, returned as <see cref="IHashCache{T}"/>.</summary>
    public static IHashCache<T> CreateHashCache<T>(this ICacheFactory factory, string providerName, ICacheKeyStrategy? keyStrategy = null)
    {
        ArgumentNullException.ThrowIfNull(factory);
        ArgumentException.ThrowIfNullOrWhiteSpace(providerName);
        return new HashCache<T>(factory.CreateHashCache(providerName), keyStrategy);
    }
}
