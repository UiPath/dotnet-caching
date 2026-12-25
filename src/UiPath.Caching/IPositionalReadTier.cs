namespace UiPath.Caching;

/// <summary><see cref="IPositionalRead{T}"/> of an <see cref="ICache"/> that names its entries itself, so its caller cannot match them by name.</summary>
internal interface IPositionalReadTier
{
    ValueTask<T?[]> GetByPositionAsync<T>(CacheKey[] keys, CachePolicy? policy, CancellationToken token);
}
