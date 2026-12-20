namespace UiPath.Caching;

/// <inheritdoc cref="CacheDefinition"/>
public sealed class CacheDefinition<T> : CacheDefinition
{
    internal CacheDefinition(string name, string provider, ICacheKeyStrategy keys, CachePolicy? policy)
        : base(name, provider, keys, policy, typeof(T))
    {
    }

    internal override CacheKey GetCacheKey(CacheKey key) => KeyStrategy.GetCacheKey<T>(key);
}
