namespace UiPath.Caching;

/// <summary>Blocking forwarders over the <see cref="IHashCache{T}"/> async API; use only from sync call sites that can tolerate blocking the thread.</summary>
[ExcludeFromCodeCoverage]
public static class HashCacheSyncExtensions
{
    extension<T>(IHashCache<T> cache)
    {
        public T? GetItem(CacheKey cacheKey, string field, CancellationToken token = default)
        => cache.GetItemAsync(cacheKey, field, token).AsTask().GetAwaiter().GetResult();

        public IDictionary<string, T?> Get(CacheKey cacheKey, CancellationToken token = default)
            => cache.GetAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public IDictionary<string, T?> Get(CacheKey cacheKey, string[] fields, CancellationToken token = default)
            => cache.GetAsync(cacheKey, fields, token).AsTask().GetAwaiter().GetResult();

        public IDictionary<string, T?> GetOrAdd(CacheKey cacheKey, Func<IDictionary<string, T?>> generator, CancellationToken token = default)
            => cache.GetOrAddAsync(cacheKey, generator, static (g, _) => Task.FromResult(g()), token).AsTask().GetAwaiter().GetResult();

        public IDictionary<string, T?> GetOrAdd(CacheKey cacheKey, Func<IDictionary<string, T?>> generator, TimeSpan expiration, CancellationToken token = default)
            => cache.GetOrAddAsync(cacheKey, generator, static (g, _) => Task.FromResult(g()), expiration, token).AsTask().GetAwaiter().GetResult();

        public IDictionary<string, T?> GetOrAdd(CacheKey cacheKey, Func<IDictionary<string, T?>> generator, DateTimeOffset expiration, CancellationToken token = default)
            => cache.GetOrAddAsync(cacheKey, generator, static (g, _) => Task.FromResult(g()), expiration, token).AsTask().GetAwaiter().GetResult();

        public ICacheEntry<IDictionary<string, T?>> GetCacheEntry(CacheKey cacheKey, CancellationToken token = default)
            => cache.GetCacheEntryAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public bool Set(CacheKey cacheKey, IDictionary<string, T?> values, CancellationToken token = default)
            => cache.SetAsync(cacheKey, values, token).AsTask().GetAwaiter().GetResult();

        public bool Set(CacheKey cacheKey, IDictionary<string, T?> values, TimeSpan expiration, CancellationToken token = default)
            => cache.SetAsync(cacheKey, values, expiration, token).AsTask().GetAwaiter().GetResult();

        public bool Set(CacheKey cacheKey, IDictionary<string, T?> values, DateTimeOffset expiration, CancellationToken token = default)
            => cache.SetAsync(cacheKey, values, expiration, token).AsTask().GetAwaiter().GetResult();

        public bool Set(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CancellationToken token = default)
            => cache.SetAsync(cacheKey, values, options, token).AsTask().GetAwaiter().GetResult();

        public bool Refresh(CacheKey cacheKey, CancellationToken token = default)
            => cache.RefreshAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public bool Refresh(CacheKey cacheKey, TimeSpan expiration, CancellationToken token = default)
            => cache.RefreshAsync(cacheKey, expiration, token).AsTask().GetAwaiter().GetResult();

        public bool Refresh(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token = default)
            => cache.RefreshAsync(cacheKey, expiration, token).AsTask().GetAwaiter().GetResult();

        public bool Refresh(CacheKey cacheKey, HashCacheEntryOptions options, CancellationToken token = default)
            => cache.RefreshAsync(cacheKey, options, token).AsTask().GetAwaiter().GetResult();

        public bool Remove(CacheKey cacheKey, CancellationToken token = default)
            => cache.RemoveAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public bool Contains(CacheKey cacheKey, CancellationToken token = default)
            => cache.ContainsAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public TimeSpan? TimeToLive(CacheKey cacheKey, CancellationToken token = default)
            => cache.TimeToLiveAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public DateTimeOffset? ExpireTime(CacheKey cacheKey, CancellationToken token = default)
            => cache.ExpireTimeAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public IDictionary<string, string?>? GetMetadata(CacheKey cacheKey, CancellationToken token = default)
            => cache.GetMetadataAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

        public bool SetMetadata(CacheKey cacheKey, IDictionary<string, string?> metadata, CancellationToken token = default)
            => cache.SetMetadataAsync(cacheKey, metadata, token).AsTask().GetAwaiter().GetResult();
    }
}
