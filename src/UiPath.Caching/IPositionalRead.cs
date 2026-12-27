namespace UiPath.Caching;

/// <summary>A batch read of an <see cref="ICache{T}"/> that answers by position: the shape of the value of <c>keys[i]</c> at <c>i</c>, the shape of the default for a miss.</summary>
internal interface IPositionalRead<T>
{
    /// <param name="keys">The caller's own array, which the read may overwrite.</param>
    ValueTask<TItem[]> GetByPositionAsync<TShape, TItem>(CacheKey[] keys, CancellationToken token)
        where TShape : struct, IValueShape<T, TItem>;
}
