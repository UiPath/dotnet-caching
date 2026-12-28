namespace UiPath.Caching;

/// <summary>Source-compatibility overloads for call sites from before <c>CachePolicy</c>; each forwards with <c>policy: null</c>.</summary>
[ExcludeFromCodeCoverage]
public static class HashCacheExtensions
{
    extension(IHashCache cache)
    {
        public ValueTask<T?> GetItemAsync<T>(CacheKey cacheKey, string field, CancellationToken token = default)
        => cache.GetItemAsync<T>(cacheKey, field, null, token);

        public ValueTask<IDictionary<string, T?>> GetAsync<T>(CacheKey cacheKey, CancellationToken token = default)
            => cache.GetAsync<T>(cacheKey, (CachePolicy?)null, token);

        public ValueTask<IDictionary<string, T?>> GetAsync<T>(CacheKey cacheKey, string[] fields, CancellationToken token = default)
            => cache.GetAsync<T>(cacheKey, fields, null, token);

        public ValueTask<ICacheEntry<IDictionary<string, T?>>> GetCacheEntryAsync<T>(CacheKey cacheKey, CancellationToken token = default)
            => cache.GetCacheEntryAsync<T>(cacheKey, null, token);

        public ValueTask<SnapshotRead<IDictionary<string, T?>>> TryGetAsync<T>(CacheKey cacheKey, CancellationToken token = default)
            => cache.TryGetAsync<T>(cacheKey, null, token);

        public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, CancellationToken token = default)
            => cache.GetOrAddAsync<T>(cacheKey, generator, (CachePolicy?)null, token);

        public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, TimeSpan expiration, CancellationToken token = default)
            => cache.GetOrAddAsync<T>(cacheKey, generator, expiration, null, token);

        public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, CancellationToken token = default)
            => cache.GetOrAddAsync<T>(cacheKey, generator, expiration, (CachePolicy?)null, token);

        public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(CacheKey cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, HashCacheSetOption? setOption, CancellationToken token = default)
            => cache.GetOrAddAsync<T>(cacheKey, generator, expiration, setOption, null, token);

        /// <inheritdoc cref="IHashCache.GetOrAddAsync{T, TState}(CacheKey, TState, Func{TState, CancellationToken, Task{IDictionary{string, T}}}, CachePolicy, CancellationToken)"/>
        public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, CancellationToken token = default)
            => cache.GetOrAddAsync(cacheKey, state, generator, (CachePolicy?)null, token);

        /// <inheritdoc cref="IHashCache.GetOrAddAsync{T, TState}(CacheKey, TState, Func{TState, CancellationToken, Task{IDictionary{string, T}}}, CachePolicy, CancellationToken)"/>
        public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, TimeSpan expiration, CancellationToken token = default)
            => cache.GetOrAddAsync(cacheKey, state, generator, expiration, (CachePolicy?)null, token);

        /// <inheritdoc cref="IHashCache.GetOrAddAsync{T, TState}(CacheKey, TState, Func{TState, CancellationToken, Task{IDictionary{string, T}}}, CachePolicy, CancellationToken)"/>
        public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, CancellationToken token = default)
            => cache.GetOrAddAsync(cacheKey, state, generator, expiration, (CachePolicy?)null, token);

        /// <inheritdoc cref="IHashCache.GetOrAddAsync{T, TState}(CacheKey, TState, Func{TState, CancellationToken, Task{IDictionary{string, T}}}, CachePolicy, CancellationToken)"/>
        public ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(CacheKey cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, HashCacheSetOption? setOption, CancellationToken token = default)
            => cache.GetOrAddAsync(cacheKey, state, generator, expiration, setOption, (CachePolicy?)null, token);

        public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, CancellationToken token = default)
            => cache.SetAsync<T>(cacheKey, values, (CachePolicy?)null, token);

        public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, TimeSpan expiration, CancellationToken token = default)
            => cache.SetAsync<T>(cacheKey, values, expiration, null, token);

        public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, DateTimeOffset expiration, CancellationToken token = default)
            => cache.SetAsync<T>(cacheKey, values, expiration, null, token);

        public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CancellationToken token = default)
            => cache.SetAsync<T>(cacheKey, values, options, null, token);

        public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, CancellationToken token = default)
            => cache.RefreshAsync<T>(cacheKey, (CachePolicy?)null, token);

        public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, TimeSpan expiration, CancellationToken token = default)
            => cache.RefreshAsync<T>(cacheKey, expiration, null, token);

        public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token = default)
            => cache.RefreshAsync<T>(cacheKey, expiration, null, token);

        public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, HashCacheEntryOptions options, CancellationToken token = default)
            => cache.RefreshAsync<T>(cacheKey, options, null, token);
    }
}
