namespace UiPath.Caching;

/// <summary>Blocking forwarders over the <see cref="ISetCache{T}"/> async API; use only from sync call sites that can tolerate blocking the thread.</summary>
[ExcludeFromCodeCoverage]
public static class SetCacheSyncExtensions
{
    extension<T>(ISetCache<T> cache)
    {
        /// <inheritdoc cref="ISetCache{T}.AddAsync(CacheKey, T, CancellationToken)"/>
        public bool Add(CacheKey cacheKey, T item, CancellationToken token = default)
            => cache.AddAsync(cacheKey, item, token).AsTask().GetAwaiter().GetResult();

        /// <inheritdoc cref="ISetCache{T}.AddAsync(CacheKey, T, CancellationToken)"/>
        public long Add(CacheKey cacheKey, IEnumerable<T> items, CancellationToken token = default)
            => cache.AddAsync(cacheKey, items, token).AsTask().GetAwaiter().GetResult();

        /// <inheritdoc cref="ISetCache{T}.AddAsync(CacheKey, T, CancellationToken)"/>
        public long Add(CacheKey cacheKey, IEnumerable<T> items, TimeSpan expiration, CancellationToken token = default)
            => cache.AddAsync(cacheKey, items, expiration, token).AsTask().GetAwaiter().GetResult();

        /// <inheritdoc cref="ISetCache{T}.AddAsync(CacheKey, T, CancellationToken)"/>
        public long Add(CacheKey cacheKey, IEnumerable<T> items, DateTimeOffset expiration, CancellationToken token = default)
            => cache.AddAsync(cacheKey, items, expiration, token).AsTask().GetAwaiter().GetResult();

        /// <inheritdoc cref="ISetCache{T}.PopAsync(CacheKey, CancellationToken)"/>
        public T? Pop(CacheKey cacheKey, CancellationToken token = default)
            => cache.PopAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        /// <inheritdoc cref="ISetCache{T}.PopAsync(CacheKey, long, CancellationToken)"/>
        public IReadOnlyCollection<T?> Pop(CacheKey cacheKey, long count, CancellationToken token = default)
            => cache.PopAsync(cacheKey, count, token).AsTask().GetAwaiter().GetResult();

        public IReadOnlyCollection<T?> Members(CacheKey cacheKey, CancellationToken token = default)
            => cache.MembersAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public bool ContainsItem(CacheKey cacheKey, T item, CancellationToken token = default)
            => cache.ContainsItemAsync(cacheKey, item, token).AsTask().GetAwaiter().GetResult();

        public long Count(CacheKey cacheKey, CancellationToken token = default)
            => cache.CountAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public bool RemoveItem(CacheKey cacheKey, T item, CancellationToken token = default)
            => cache.RemoveItemAsync(cacheKey, item, token).AsTask().GetAwaiter().GetResult();

        public long RemoveItems(CacheKey cacheKey, IEnumerable<T> items, CancellationToken token = default)
            => cache.RemoveItemsAsync(cacheKey, items, token).AsTask().GetAwaiter().GetResult();

        public bool Remove(CacheKey cacheKey, CancellationToken token = default)
            => cache.RemoveAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public bool Contains(CacheKey cacheKey, CancellationToken token = default)
            => cache.ContainsAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();
    }
}
