namespace UiPath.Caching;

internal interface IValidatorWriteTier
{
    ValueTask<bool> SetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, EntryValidators validators, CachePolicy? policy, CancellationToken token);

    ValueTask<FillResult<T>> TryFillAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, EntryValidators validators, TimeSpan? generatorElapsed, CachePolicy? policy, CancellationToken token);

    ValueTask<StampedWrite> WriteIfStampAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, WriteAnchor anchor, EntryValidators validators, CachePolicy? policy, object? stamp, CancellationToken token);
}
