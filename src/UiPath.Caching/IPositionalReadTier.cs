namespace UiPath.Caching;

/// <summary><see cref="IPositionalRead{T}"/> of an <see cref="ICache"/>: one that names its entries itself, so its caller cannot match them by name, or one that spares its caller the match.</summary>
internal interface IPositionalReadTier
{
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S2436:Types and methods should not have too many generic parameters", Justification = "The struct shape builds the answer in place, with no boxing and no virtual dispatch.")]
    ValueTask<TItem[]> GetByPositionAsync<T, TShape, TItem>(CacheKey[] keys, CachePolicy? policy, CancellationToken token)
        where TShape : struct, IValueShape<T, TItem>;
}
