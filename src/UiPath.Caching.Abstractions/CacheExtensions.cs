namespace UiPath.Caching;

/// <summary>Source-compatibility overloads for call sites from before <c>CachePolicy</c>; each forwards with <c>policy: null</c>.</summary>
[ExcludeFromCodeCoverage]
public static class CacheExtensions
{
    extension(ICache cache)
    {
        public ValueTask<T?> GetAsync<T>(CacheKey cacheKey, CancellationToken token = default)
        => cache.GetAsync<T>(cacheKey, null, token);

        public ValueTask<KeyValuePair<CacheKey, T?>[]> GetAsync<T>(CacheKey[] cacheKeys, CancellationToken token = default)
            => cache.GetAsync<T>(cacheKeys, null, token);

        public ValueTask<ICacheEntry<T?>> GetCacheEntryAsync<T>(CacheKey cacheKey, CancellationToken token = default)
            => cache.GetCacheEntryAsync<T>(cacheKey, null, token);

        public ValueTask<KeyValuePair<CacheKey, ICacheEntry<T?>>[]> GetCacheEntriesAsync<T>(CacheKey[] cacheKeys, CancellationToken token = default)
            => cache.GetCacheEntriesAsync<T>(cacheKeys, null, token);

        public ValueTask<T?> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, CancellationToken token = default)
            => cache.GetOrAddAsync<T>(cacheKey, generator, (CachePolicy?)null, token);

        public ValueTask<T?> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, TimeSpan expiration, CancellationToken token = default)
            => cache.GetOrAddAsync<T>(cacheKey, generator, expiration, null, token);

        public ValueTask<T?> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<T?>> generator, DateTimeOffset expiration, CancellationToken token = default)
            => cache.GetOrAddAsync<T>(cacheKey, generator, expiration, null, token);

        public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, T? value, CancellationToken token = default)
            => cache.SetAsync<T>(cacheKey, value, (CachePolicy?)null, token);

        public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, T? value, TimeSpan expiration, CancellationToken token = default)
            => cache.SetAsync<T>(cacheKey, value, expiration, null, token);

        public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CancellationToken token = default)
            => cache.SetAsync<T>(cacheKey, value, expiration, null, token);

        public ValueTask<bool> SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, CancellationToken token = default)
            => cache.SetAsync<T>(keyValues, (CachePolicy?)null, token);

        public ValueTask<bool> SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, TimeSpan expiration, CancellationToken token = default)
            => cache.SetAsync<T>(keyValues, expiration, null, token);

        public ValueTask<bool> SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, DateTimeOffset expiration, CancellationToken token = default)
            => cache.SetAsync<T>(keyValues, expiration, null, token);

        /// <inheritdoc cref="ICache.TryFillAsync{T}(CacheKey, T, TimeSpan, CachePolicy, CancellationToken)"/>
        public ValueTask<FillResult<T>> TryFillAsync<T>(CacheKey cacheKey, T? value, TimeSpan expiration, CancellationToken token = default)
            => cache.TryFillAsync<T>(cacheKey, value, expiration, null, token);

        /// <inheritdoc cref="ICache.TryFillAsync{T}(CacheKey, T, TimeSpan, CachePolicy, CancellationToken)"/>
        public ValueTask<FillResult<T>> TryFillAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CancellationToken token = default)
            => cache.TryFillAsync<T>(cacheKey, value, expiration, null, token);

        /// <inheritdoc cref="ICache.SetIfChangedAsync{T}(CacheKey, T, IEqualityComparer{T}, TimeSpan, CachePolicy, CancellationToken)"/>
        public ValueTask<ChangeResult<T>> SetIfChangedAsync<T>(CacheKey cacheKey, T? value, IEqualityComparer<T> comparer, TimeSpan expiration, CancellationToken token = default)
            => cache.SetIfChangedAsync<T>(cacheKey, value, comparer, expiration, null, token);

        /// <inheritdoc cref="ICache.SetIfChangedAsync{T}(CacheKey, T, IEqualityComparer{T}, TimeSpan, CachePolicy, CancellationToken)"/>
        public ValueTask<ChangeResult<T>> SetIfChangedAsync<T>(CacheKey cacheKey, T? value, IEqualityComparer<T> comparer, DateTimeOffset expiration, CancellationToken token = default)
            => cache.SetIfChangedAsync<T>(cacheKey, value, comparer, expiration, null, token);

        /// <summary>Throws <see cref="NotSupportedException"/> when the cache is not an <see cref="IMigrationCache"/>.</summary>
        public IMigrationCache AsMigrationCache() =>
            cache as IMigrationCache
            ?? throw new NotSupportedException($"{cache.GetType().FullName} does not support migration access. Implement {nameof(IMigrationCache)} on it.");

        /// <inheritdoc cref="ICache.TryAddAsync{T}(CacheKey, T, CachePolicy, CancellationToken)"/>
        public ValueTask<bool> TryAddAsync<T>(CacheKey cacheKey, T? value, CancellationToken token = default)
            => cache.TryAddAsync<T>(cacheKey, value, (CachePolicy?)null, token);

        /// <inheritdoc cref="ICache.TryAddAsync{T}(CacheKey, T, TimeSpan, CachePolicy, CancellationToken)"/>
        public ValueTask<bool> TryAddAsync<T>(CacheKey cacheKey, T? value, TimeSpan expiration, CancellationToken token = default)
            => cache.TryAddAsync<T>(cacheKey, value, expiration, null, token);

        /// <inheritdoc cref="ICache.TryAddAsync{T}(CacheKey, T, TimeSpan, CachePolicy, CancellationToken)"/>
        public ValueTask<bool> TryAddAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CancellationToken token = default)
            => cache.TryAddAsync<T>(cacheKey, value, expiration, null, token);

        public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, CancellationToken token = default)
            => cache.RefreshAsync<T>(cacheKey, (CachePolicy?)null, token);

        public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, TimeSpan expiration, CancellationToken token = default)
            => cache.RefreshAsync<T>(cacheKey, expiration, null, token);

        public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token = default)
            => cache.RefreshAsync<T>(cacheKey, expiration, null, token);
    }
}
