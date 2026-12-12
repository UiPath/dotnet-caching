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
