#pragma warning disable S3060 // by design: a cache with the capability interface takes its path, any other (a mock) falls back to the CacheKey members
namespace UiPath.Caching;

public partial interface IHashCache<T>
{
    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<T?> GetItemAsync(ref CacheKeyHandler cacheKey, string field, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache<T> spanKeyCache)
        {
            return GetItemAsync(cacheKey.ToCacheKey(), field, token);
        }

        try
        {
            return spanKeyCache.GetItemAsync(cacheKey.Written, field, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }

    [OverloadResolutionPriority(1)]
    ValueTask<IDictionary<string, T?>> GetAsync(CacheKey cacheKey, CancellationToken token = default);

    ValueTask<IDictionary<string, T?>> GetAsync(CacheKey cacheKey, string[] fields, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<IDictionary<string, T?>> GetAsync(ref CacheKeyHandler cacheKey, string[] fields, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache<T> spanKeyCache)
        {
            return GetAsync(cacheKey.ToCacheKey(), fields, token);
        }

        try
        {
            return spanKeyCache.GetAsync(cacheKey.Written, fields, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<IDictionary<string, T?>> GetAsync(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache<T> spanKeyCache)
        {
            return GetAsync(cacheKey.ToCacheKey(), token);
        }

        try
        {
            return spanKeyCache.GetAsync(cacheKey.Written, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }

    ValueTask<ICacheEntry<IDictionary<string, T?>>> GetCacheEntryAsync(CacheKey cacheKey, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<ICacheEntry<IDictionary<string, T?>>> GetCacheEntryAsync(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache<T> spanKeyCache)
        {
            return GetCacheEntryAsync(cacheKey.ToCacheKey(), token);
        }

        try
        {
            return spanKeyCache.GetCacheEntryAsync(cacheKey.Written, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }

    /// <inheritdoc cref="ISpanKeyHashCache.TryGetAsync{T}(CacheKey, CachePolicy, CancellationToken)"/>
    /// <exception cref="NotSupportedException">The cache does not implement <see cref="ISpanKeyHashCache{T}"/>.</exception>
    sealed ValueTask<SnapshotRead<IDictionary<string, T?>>> TryGetAsync(CacheKey cacheKey, CancellationToken token = default) =>
        this is ISpanKeyHashCache<T> reader
            ? reader.TryGetAsync(cacheKey, token)
            : throw new NotSupportedException($"{GetType().Name} does not tell an absent hash from a failed read.");

    /// <inheritdoc cref="TryGetAsync(CacheKey, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<SnapshotRead<IDictionary<string, T?>>> TryGetAsync(ref CacheKeyHandler cacheKey, CancellationToken token = default) =>
        TryGetAsync(cacheKey.ToCacheKey(), token);

    /// <remarks>A Redis presence check can report that a tagged hash exists because it does not inspect <c>_tags_</c>.</remarks>
    ValueTask<bool> ContainsAsync(CacheKey cacheKey, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<bool> ContainsAsync(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache<T> spanKeyCache)
        {
            return ContainsAsync(cacheKey.ToCacheKey(), token);
        }

        try
        {
            return spanKeyCache.ContainsAsync(cacheKey.Written, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }

    ValueTask<TimeSpan?> TimeToLiveAsync(CacheKey cacheKey, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<TimeSpan?> TimeToLiveAsync(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache<T> spanKeyCache)
        {
            return TimeToLiveAsync(cacheKey.ToCacheKey(), token);
        }

        try
        {
            return spanKeyCache.TimeToLiveAsync(cacheKey.Written, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }

    ValueTask<DateTimeOffset?> ExpireTimeAsync(CacheKey cacheKey, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<DateTimeOffset?> ExpireTimeAsync(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache<T> spanKeyCache)
        {
            return ExpireTimeAsync(cacheKey.ToCacheKey(), token);
        }

        try
        {
            return spanKeyCache.ExpireTimeAsync(cacheKey.Written, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }

    /// <remarks>A Redis metadata read uses HGET without inspecting <c>_tags_</c>, so it can return metadata from a tagged hash.</remarks>
    ValueTask<IDictionary<string, string?>?> GetMetadataAsync(CacheKey cacheKey, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    [OverloadResolutionPriority(2)]
    sealed ValueTask<IDictionary<string, string?>?> GetMetadataAsync(ref CacheKeyHandler cacheKey, CancellationToken token = default)
    {
        if (this is not ISpanKeyHashCache<T> spanKeyCache)
        {
            return GetMetadataAsync(cacheKey.ToCacheKey(), token);
        }

        try
        {
            return spanKeyCache.GetMetadataAsync(cacheKey.Written, token);
        }
        finally
        {
            cacheKey.Return();
        }
    }
}
