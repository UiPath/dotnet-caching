#pragma warning disable S3060 // by design: a cache with the capability interface takes its path, any other (a mock) falls back to the CacheKey members
namespace UiPath.Caching;

public partial interface IHashCache
{
    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<T?> GetItemAsync<T>(ref CacheKeyHandler cacheKey, string field, CachePolicy? policy, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache spanKeyCache)
        {
            return GetItemAsync<T>(cacheKey.ToCacheKey(), field, policy, token);
        }

        try
        {
            return spanKeyCache.GetItemAsync<T>(cacheKey.Written, field, policy, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }

    [OverloadResolutionPriority(1)]
    ValueTask<IDictionary<string, T?>> GetAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default);

    ValueTask<IDictionary<string, T?>> GetAsync<T>(CacheKey cacheKey, string[] fields, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<IDictionary<string, T?>> GetAsync<T>(ref CacheKeyHandler cacheKey, string[] fields, CachePolicy? policy, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache spanKeyCache)
        {
            return GetAsync<T>(cacheKey.ToCacheKey(), fields, policy, token);
        }

        try
        {
            return spanKeyCache.GetAsync<T>(cacheKey.Written, fields, policy, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<IDictionary<string, T?>> GetAsync<T>(ref CacheKeyHandler cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache spanKeyCache)
        {
            return GetAsync<T>(cacheKey.ToCacheKey(), policy, token);
        }

        try
        {
            return spanKeyCache.GetAsync<T>(cacheKey.Written, policy, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }

    ValueTask<ICacheEntry<IDictionary<string, T?>>> GetCacheEntryAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<ICacheEntry<IDictionary<string, T?>>> GetCacheEntryAsync<T>(ref CacheKeyHandler cacheKey, CachePolicy? policy, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache spanKeyCache)
        {
            return GetCacheEntryAsync<T>(cacheKey.ToCacheKey(), policy, token);
        }

        try
        {
            return spanKeyCache.GetCacheEntryAsync<T>(cacheKey.Written, policy, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }

    /// <inheritdoc cref="ISpanKeyHashCache.TryGetAsync{T}(CacheKey, CachePolicy, CancellationToken)"/>
    /// <exception cref="NotSupportedException">The cache does not implement <see cref="ISpanKeyHashCache"/>.</exception>
    sealed ValueTask<SnapshotRead<IDictionary<string, T?>>> TryGetAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default) =>
        this is ISpanKeyHashCache reader
            ? reader.TryGetAsync<T>(cacheKey, policy, token)
            : throw new NotSupportedException($"{GetType().Name} does not tell an absent hash from a failed read.");

    /// <inheritdoc cref="TryGetAsync{T}(CacheKey, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<SnapshotRead<IDictionary<string, T?>>> TryGetAsync<T>(ref CacheKeyHandler cacheKey, CachePolicy? policy, CancellationToken token = default) =>
        TryGetAsync<T>(cacheKey.ToCacheKey(), policy, token);

    /// <remarks>A Redis presence check can report that a tagged hash exists because it does not inspect <c>_tags_</c>.</remarks>
    ValueTask<bool> ContainsAsync<T>(CacheKey cacheKey, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<bool> ContainsAsync<T>(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache spanKeyCache)
        {
            return ContainsAsync<T>(cacheKey.ToCacheKey(), token);
        }

        try
        {
            return spanKeyCache.ContainsAsync<T>(cacheKey.Written, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }

    ValueTask<TimeSpan?> TimeToLiveAsync<T>(CacheKey cacheKey, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<TimeSpan?> TimeToLiveAsync<T>(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache spanKeyCache)
        {
            return TimeToLiveAsync<T>(cacheKey.ToCacheKey(), token);
        }

        try
        {
            return spanKeyCache.TimeToLiveAsync<T>(cacheKey.Written, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }

    ValueTask<DateTimeOffset?> ExpireTimeAsync<T>(CacheKey cacheKey, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<DateTimeOffset?> ExpireTimeAsync<T>(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache spanKeyCache)
        {
            return ExpireTimeAsync<T>(cacheKey.ToCacheKey(), token);
        }

        try
        {
            return spanKeyCache.ExpireTimeAsync<T>(cacheKey.Written, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }

    /// <remarks>A Redis metadata read uses HGET without inspecting <c>_tags_</c>, so it can return metadata from a tagged hash.</remarks>
    ValueTask<IDictionary<string, string?>?> GetMetadataAsync<T>(CacheKey cacheKey, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<IDictionary<string, string?>?> GetMetadataAsync<T>(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache spanKeyCache)
        {
            return GetMetadataAsync<T>(cacheKey.ToCacheKey(), token);
        }

        try
        {
            return spanKeyCache.GetMetadataAsync<T>(cacheKey.Written, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }
}
