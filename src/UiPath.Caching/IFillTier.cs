namespace UiPath.Caching;

/// <summary>An inner tier that fills several keys in one call, the keys of a slot in one pipeline, and whose removals may leave a tombstone a fill can compare with its generator's age.</summary>
internal interface IFillTier
{
    /// <summary>Whether removals leave a tombstone, so <see cref="TryFillAfterAsync{T}"/> can be asked.</summary>
    bool IsFenced { get; }

    /// <summary>A tombstone written less than <paramref name="generatorElapsed"/> ago is left in place and the fill is <see cref="FillOutcome.Removed"/>.</summary>
    ValueTask<FillResult<T>> TryFillAfterAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, TimeSpan generatorElapsed, CachePolicy? policy, CancellationToken token);

    /// <summary>Each key is filled as <see cref="ICache.TryFillAsync{T}(CacheKey, T, DateTimeOffset, CachePolicy?, CancellationToken)"/> does, independently of the others; the results are in the order of <paramref name="entries"/>.</summary>
    ValueTask<FillResult<T>[]> TryFillManyAsync<T>(KeyValuePair<CacheKey, T?>[] entries, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token, TimeSpan? generatorElapsed = null);
}
