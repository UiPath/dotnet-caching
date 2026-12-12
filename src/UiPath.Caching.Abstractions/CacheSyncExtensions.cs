namespace UiPath.Caching;

/// <summary>Blocking forwarders over the <see cref="ICache{T}"/> async API; use only from sync call sites that can tolerate blocking the thread.</summary>
[ExcludeFromCodeCoverage]
public static class CacheSyncExtensions
{
    extension<T>(ICache<T> cache)
    {
        public T? Get(CacheKey cacheKey, CancellationToken token = default)
        => cache.GetAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public KeyValuePair<CacheKey, T?>[] Get(CacheKey[] cacheKeys, CancellationToken token = default)
            => cache.GetAsync(cacheKeys, token).AsTask().GetAwaiter().GetResult();

        public T? GetOrAdd(CacheKey cacheKey, Func<T?> generator, CancellationToken token = default)
            => cache.GetOrAddAsync(cacheKey, generator, static (g, _) => Task.FromResult(g()), token).AsTask().GetAwaiter().GetResult();

        public T? GetOrAdd(CacheKey cacheKey, Func<T?> generator, TimeSpan expiration, CancellationToken token = default)
            => cache.GetOrAddAsync(cacheKey, generator, static (g, _) => Task.FromResult(g()), expiration, token).AsTask().GetAwaiter().GetResult();

        public T? GetOrAdd(CacheKey cacheKey, Func<T?> generator, DateTimeOffset expiration, CancellationToken token = default)
            => cache.GetOrAddAsync(cacheKey, generator, static (g, _) => Task.FromResult(g()), expiration, token).AsTask().GetAwaiter().GetResult();

        public KeyValuePair<CacheKey, T?>[] GetOrAdd(CacheKey[] cacheKeys, Func<CacheKey[], KeyValuePair<CacheKey, T?>[]> generator, CancellationToken token = default)
            => cache.GetOrAddAsync(
                    Array.ConvertAll(cacheKeys, k => new KeyValuePair<CacheKey, CacheKey>(k, k)),
                    generator,
                    static (g, keys, _) => Task.FromResult(g(keys)),
                    token)
                .AsTask().GetAwaiter().GetResult();

        public KeyValuePair<CacheKey, T?>[] GetOrAdd(CacheKey[] cacheKeys, Func<CacheKey[], KeyValuePair<CacheKey, T?>[]> generator, TimeSpan expiration, CancellationToken token = default)
            => cache.GetOrAddAsync(
                    Array.ConvertAll(cacheKeys, k => new KeyValuePair<CacheKey, CacheKey>(k, k)),
                    generator,
                    static (g, keys, _) => Task.FromResult(g(keys)),
                    expiration,
                    token)
                .AsTask().GetAwaiter().GetResult();

        public KeyValuePair<CacheKey, T?>[] GetOrAdd(CacheKey[] cacheKeys, Func<CacheKey[], KeyValuePair<CacheKey, T?>[]> generator, DateTimeOffset expiration, CancellationToken token = default)
            => cache.GetOrAddAsync(
                    Array.ConvertAll(cacheKeys, k => new KeyValuePair<CacheKey, CacheKey>(k, k)),
                    generator,
                    static (g, keys, _) => Task.FromResult(g(keys)),
                    expiration,
                    token)
                .AsTask().GetAwaiter().GetResult();

        public bool Remove(CacheKey cacheKey, CancellationToken token = default)
            => cache.RemoveAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public bool Remove(CacheKey[] cacheKeys, CancellationToken token = default)
            => cache.RemoveAsync(cacheKeys, token).AsTask().GetAwaiter().GetResult();

        public bool Set(CacheKey cacheKey, T? value, CancellationToken token = default)
            => cache.SetAsync(cacheKey, value, token).AsTask().GetAwaiter().GetResult();

        public bool Set(CacheKey cacheKey, T? value, TimeSpan expiration, CancellationToken token = default)
            => cache.SetAsync(cacheKey, value, expiration, token).AsTask().GetAwaiter().GetResult();

        public bool Set(CacheKey cacheKey, T? value, DateTimeOffset expiration, CancellationToken token = default)
            => cache.SetAsync(cacheKey, value, expiration, token).AsTask().GetAwaiter().GetResult();

        public bool Set(KeyValuePair<CacheKey, T?>[] keyValues, CancellationToken token = default)
            => cache.SetAsync(keyValues, token).AsTask().GetAwaiter().GetResult();

        public bool Set(KeyValuePair<CacheKey, T?>[] keyValues, TimeSpan expiration, CancellationToken token = default)
            => cache.SetAsync(keyValues, expiration, token).AsTask().GetAwaiter().GetResult();

        public bool Set(KeyValuePair<CacheKey, T?>[] keyValues, DateTimeOffset expiration, CancellationToken token = default)
            => cache.SetAsync(keyValues, expiration, token).AsTask().GetAwaiter().GetResult();

        /// <inheritdoc cref="ICache{T}.TryAddAsync(CacheKey, T, CancellationToken)"/>
        public bool TryAdd(CacheKey cacheKey, T? value, CancellationToken token = default)
            => cache.TryAddAsync(cacheKey, value, token).AsTask().GetAwaiter().GetResult();

        /// <inheritdoc cref="ICache{T}.TryAddAsync(CacheKey, T, TimeSpan, CancellationToken)"/>
        public bool TryAdd(CacheKey cacheKey, T? value, TimeSpan expiration, CancellationToken token = default)
            => cache.TryAddAsync(cacheKey, value, expiration, token).AsTask().GetAwaiter().GetResult();

        /// <inheritdoc cref="ICache{T}.TryAddAsync(CacheKey, T, TimeSpan, CancellationToken)"/>
        public bool TryAdd(CacheKey cacheKey, T? value, DateTimeOffset expiration, CancellationToken token = default)
            => cache.TryAddAsync(cacheKey, value, expiration, token).AsTask().GetAwaiter().GetResult();

        public bool Refresh(CacheKey cacheKey, CancellationToken token = default)
            => cache.RefreshAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public bool Refresh(CacheKey cacheKey, TimeSpan expiration, CancellationToken token = default)
            => cache.RefreshAsync(cacheKey, expiration, token).AsTask().GetAwaiter().GetResult();

        public bool Refresh(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token = default)
            => cache.RefreshAsync(cacheKey, expiration, token).AsTask().GetAwaiter().GetResult();

        public bool Contains(CacheKey cacheKey, CancellationToken token = default)
            => cache.ContainsAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public TimeSpan? TimeToLive(CacheKey cacheKey, CancellationToken token = default)
            => cache.TimeToLiveAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public DateTimeOffset? ExpireTime(CacheKey cacheKey, CancellationToken token = default)
            => cache.ExpireTimeAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();
    }
}
