namespace UiPath.Caching;

/// <summary>A layered cache over a tier that takes the anchor takes the anchor too, and a layered cache above it hands its own on.</summary>
internal sealed partial class MultilayerCache : IAnchoredTier
{
    /// <summary>Whether the shared tier takes the anchor of a write; asked once per call, right before the call makes or validates its first deadline. A layered tier answers by asking its own.</summary>
    public bool TakesAnchor => _anchoredInner?.TakesAnchor == true;

    ValueTask<bool> IAnchoredTier.SetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
        where T : default =>
        SetCoreAnchoredAsync(cacheKey, value, GetExpirationHanded(expiration), anchor, policy ?? _defaultPolicy, token);

    ValueTask<bool> IAnchoredTier.SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
        where T : default =>
        SetCoreAnchoredAsync(keyValues, GetExpirationHanded(expiration), anchor, policy ?? _defaultPolicy, token);

    ValueTask<bool> IAnchoredTier.TryAddAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
        where T : default =>
        TryAddCoreAnchoredAsync(cacheKey, value, GetExpirationHanded(expiration), anchor, policy ?? _defaultPolicy, token);

    ValueTask<FillResult<T>> IAnchoredTier.TryFillAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
        where T : default =>
        TryFillCoreAnchoredAsync(cacheKey, value, GetExpirationHanded(expiration), anchor, policy ?? _defaultPolicy, token);

    ValueTask<FillResult<T>> IAnchoredTier.TryFillAfterAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, TimeSpan generatorElapsed, CachePolicy? policy, CancellationToken token)
        where T : default =>
        TryFillCoreAnchoredAsync(cacheKey, value, GetExpirationHanded(expiration), anchor, policy ?? _defaultPolicy, token);

    ValueTask<FillResult<T>[]> IAnchoredTier.TryFillManyAsync<T>(KeyValuePair<CacheKey, T?>[] entries, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, TimeSpan? generatorElapsed, CancellationToken token)
        where T : default =>
        throw new NotSupportedException("A layered cache fills the keys of a batch itself and does not take a fill of many keys.");

    ValueTask<ChangeResult<T>> IAnchoredTier.SetIfChangedAsync<T>(CacheKey cacheKey, T? value, IEqualityComparer<T> comparer, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, CancellationToken token)
        where T : default =>
        SetIfChangedCoreAnchoredAsync(cacheKey, value, comparer, GetExpirationHanded(expiration), anchor, policy ?? _defaultPolicy, token);

    ValueTask<StampedWrite> IAnchoredTier.WriteIfStampAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, CachePolicy? policy, object? stamp, CancellationToken token)
        where T : default =>
        throw new NotSupportedException("A layered cache does not compare against a stamp.");

    /// <summary>The instant an outer layered cache hands on is validated as the public overload validates it, with no timestamp and no anchor of its own.</summary>
    private DateTimeOffset GetExpirationHanded(DateTimeOffset expiration) => GetExpiration(expiration);
}
