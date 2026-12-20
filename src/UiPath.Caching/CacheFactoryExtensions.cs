namespace UiPath.Caching;

public static class CacheFactoryExtensions
{
    extension(ICacheFactory factory)
    {
        public ICache<T> CreateCache<T>(string? providerName = null) =>
        new Cache<T>(factory.CreateCache(providerName));

        /// <summary>A typed cache on <paramref name="providerName"/> with <paramref name="keyStrategy"/> and <paramref name="policy"/>, as <see cref="ICache{T}"/>; the factory decides what a disabled or unknown name gives, and a null <paramref name="keyStrategy"/> keeps the default key strategy.</summary>
        public ICache<T> CreateCache<T>(string providerName, ICacheKeyStrategy? keyStrategy = null, CachePolicy? policy = null)
        {
            ArgumentNullException.ThrowIfNull(factory);
            ArgumentException.ThrowIfNullOrWhiteSpace(providerName);
            return new Cache<T>(factory.CreateCache(providerName), keyStrategy, policy);
        }

        /// <summary>The typed cache of <paramref name="definition"/>: its provider, key strategy and policy, as <see cref="CreateCache{T}(ICacheFactory, string, ICacheKeyStrategy?, CachePolicy?)"/> takes them. It has a name of its own, so a call such as <c>CreateCache&lt;T&gt;(null)</c> keeps binding to the overloads that take a provider name. An instance move registers the same definition, so the keys it moves are the keys this cache reads.</summary>
        public ICache<T> CreateCacheFrom<T>(LibraryCacheDefinition<T> definition)
        {
            ArgumentNullException.ThrowIfNull(definition);
            return factory.CreateCache<T>(definition.Provider, definition.KeyStrategy, definition.Policy);
        }

        public IHashCache<T> CreateHashCache<T>(string? providerName = null) =>
            new HashCache<T>(factory.CreateHashCache(providerName));

        /// <summary>The hash cache counterpart of <see cref="CreateCache{T}(ICacheFactory, string, ICacheKeyStrategy?, CachePolicy?)"/>, returned as <see cref="IHashCache{T}"/>.</summary>
        public IHashCache<T> CreateHashCache<T>(string providerName, ICacheKeyStrategy? keyStrategy = null)
        {
            ArgumentNullException.ThrowIfNull(factory);
            ArgumentException.ThrowIfNullOrWhiteSpace(providerName);
            return new HashCache<T>(factory.CreateHashCache(providerName), keyStrategy);
        }
    }
}
