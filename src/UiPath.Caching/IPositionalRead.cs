namespace UiPath.Caching;

/// <summary>A batch read of an <see cref="ICache{T}"/> that answers by position: the value of <c>keys[i]</c> at <c>i</c>, the default for a miss.</summary>
internal interface IPositionalRead<T>
{
    ValueTask<T?[]> GetByPositionAsync(CacheKey[] keys, CancellationToken token);
}
