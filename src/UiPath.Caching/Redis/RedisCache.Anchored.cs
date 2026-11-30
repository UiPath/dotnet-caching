namespace UiPath.Caching.Redis;

/// <summary>The anchored writes of <see cref="IAnchoredTier"/>: a layered cache hands the instant and the anchor it took at its origin, and none of these takes another.</summary>
internal sealed partial class RedisCache : IAnchoredTier
{
    bool IAnchoredTier.TakesAnchor => EntryMetadataEnabled;

    ValueTask<bool> IAnchoredTier.SetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
        where T : default =>
        SetCoreAsync(cacheKey, value, CallerDuration(expiration), policy, token, expiration, anchor);

    ValueTask<bool> IAnchoredTier.SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
        where T : default =>
        SetCoreAsync(keyValues, CallerDuration(expiration), policy, token, expiration, anchor);

    ValueTask<bool> IAnchoredTier.TryAddAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
        where T : default =>
        TryAddCoreAsync(cacheKey, value, CallerDuration(expiration), policy, token, expiration, anchor);

    ValueTask<FillResult<T>> IAnchoredTier.TryFillAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
        where T : default =>
        TryFillCoreAsync(cacheKey, value, GetExpiration(expiration), policy, default, token, anchor);

    ValueTask<FillResult<T>> IAnchoredTier.TryFillAfterAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, TimeSpan generatorElapsed, CachePolicy? policy, CancellationToken token)
        where T : default =>
        TryFillCoreAsync(cacheKey, value, GetExpiration(expiration), policy, NewFence(generatorElapsed), token, anchor);

    ValueTask<FillResult<T>[]> IAnchoredTier.TryFillManyAsync<T>(KeyValuePair<CacheKey, T?>[] entries, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, TimeSpan? generatorElapsed, CancellationToken token)
        where T : default =>
        TryFillManyCoreAsync(entries, expiration, policy, generatorElapsed, anchor, token);

    ValueTask<ChangeResult<T>> IAnchoredTier.SetIfChangedAsync<T>(CacheKey cacheKey, T? value, IEqualityComparer<T> comparer, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
        where T : default =>
        SetIfChangedCoreAsync(cacheKey, value, comparer, GetExpiration(expiration), policy, token, anchor);

    ValueTask<StampedWrite> IAnchoredTier.WriteIfStampAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, object? stamp, CancellationToken token)
        where T : default =>
        WriteIfStampAsync(cacheKey, value, expiration, policy, stamp, anchor, token);
}
