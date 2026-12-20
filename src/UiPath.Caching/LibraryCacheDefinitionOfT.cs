namespace UiPath.Caching;

/// <inheritdoc cref="LibraryCacheDefinition"/>
public sealed class LibraryCacheDefinition<T> : LibraryCacheDefinition
{
    internal LibraryCacheDefinition(string name, string provider, ICacheKeyStrategy keys, CachePolicy? policy)
        : base(name, provider, keys, policy, typeof(T))
    {
    }

    internal override CacheKey GetCacheKey(CacheKey key) => KeyStrategy.GetCacheKey<T>(key);
}
