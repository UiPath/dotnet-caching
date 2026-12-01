namespace UiPath.Caching;

/// <summary>
/// An <see cref="ICache{T}"/> that answers two blocking reads itself, within a time it bounds: <see cref="CacheSyncExtensions"/>
/// calls it for <c>Get(CacheKey)</c> and <c>GetOrAdd(CacheKey, Func)</c> without an expiration. Every other blocking forwarder
/// blocks on the async member with no bound of its own: <c>GetOrAdd</c> with a <see cref="TimeSpan"/> or <see cref="DateTimeOffset"/>
/// expiration, <c>Get</c> of a key array, the batch <c>GetOrAdd</c>, and the writes, removes and queries.
/// </summary>
internal interface ISyncReadCache<T>
{
    T? Get(CacheKey cacheKey, CancellationToken token);

    T? GetOrAdd(CacheKey cacheKey, Func<T?> generator, CancellationToken token);
}
