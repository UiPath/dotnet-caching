namespace UiPath.Caching;

/// <summary>A tier that takes the write anchor of a deadline the layered cache made, so the send counts that deadline's life on both clocks and takes no anchor of its own.</summary>
internal interface IAnchoredTier
{
    /// <summary>Whether the tier frames its writes and so takes the anchor; asked once per layered call, before the call makes or validates its first deadline.</summary>
    bool TakesAnchor { get; }

    ValueTask<bool> SetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token);

    ValueTask<bool> SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token);

    ValueTask<bool> TryAddAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token);

    ValueTask<FillResult<T>> TryFillAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token);

    ValueTask<FillResult<T>> TryFillAfterAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, TimeSpan generatorElapsed, CachePolicy? policy, CancellationToken token);

    ValueTask<FillResult<T>[]> TryFillManyAsync<T>(KeyValuePair<CacheKey, T?>[] entries, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, TimeSpan? generatorElapsed, CancellationToken token);

    ValueTask<ChangeResult<T>> SetIfChangedAsync<T>(CacheKey cacheKey, T? value, IEqualityComparer<T> comparer, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token);

    ValueTask<StampedWrite> WriteIfStampAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, object? stamp, CancellationToken token);
}
