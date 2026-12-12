namespace UiPath.Caching;

/// <summary>Source-compatibility overloads for call sites from before <c>CachePolicy</c>; each forwards with <c>policy: null</c>.</summary>
[ExcludeFromCodeCoverage]
public static class SetCacheExtensions
{
    extension(ISetCache cache)
    {
        /// <inheritdoc cref="ISetCache.AddAsync{T}(CacheKey, T, CachePolicy?, CancellationToken)"/>
        public ValueTask<bool> AddAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default)
            => cache.AddAsync<T>(cacheKey, item, (CachePolicy?)null, token);

        /// <inheritdoc cref="ISetCache.AddAsync{T}(CacheKey, T, CachePolicy?, CancellationToken)"/>
        public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CancellationToken token = default)
            => cache.AddAsync<T>(cacheKey, items, (CachePolicy?)null, token);

        /// <inheritdoc cref="ISetCache.AddAsync{T}(CacheKey, T, CachePolicy?, CancellationToken)"/>
        public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, TimeSpan expiration, CancellationToken token = default)
            => cache.AddAsync<T>(cacheKey, items, expiration, null, token);

        /// <inheritdoc cref="ISetCache.AddAsync{T}(CacheKey, T, CachePolicy?, CancellationToken)"/>
        public ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, DateTimeOffset expiration, CancellationToken token = default)
            => cache.AddAsync<T>(cacheKey, items, expiration, null, token);

        /// <inheritdoc cref="ISetCache.PopAsync{T}(CacheKey, CachePolicy?, CancellationToken)"/>
        public ValueTask<T?> PopAsync<T>(CacheKey cacheKey, CancellationToken token = default)
            => cache.PopAsync<T>(cacheKey, (CachePolicy?)null, token);

        /// <inheritdoc cref="ISetCache.PopAsync{T}(CacheKey, long, CachePolicy?, CancellationToken)"/>
        public ValueTask<IReadOnlyCollection<T?>> PopAsync<T>(CacheKey cacheKey, long count, CancellationToken token = default)
            => cache.PopAsync<T>(cacheKey, count, null, token);

        /// <inheritdoc cref="ISetCache.MembersAsync{T}(CacheKey, CachePolicy?, CancellationToken)"/>
        public ValueTask<IReadOnlyCollection<T?>> MembersAsync<T>(CacheKey cacheKey, CancellationToken token = default)
            => cache.MembersAsync<T>(cacheKey, (CachePolicy?)null, token);
    }
}
