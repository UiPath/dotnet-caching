namespace UiPath.Caching;

/// <summary>The two blocking reads a cache may answer itself; any other cache blocks on its async member, as before.</summary>
internal static class SyncReads
{
    public static T? Get<T>(ICache<T> cache, CacheKey cacheKey, CancellationToken token)
        => cache is ISyncReadCache<T> sync ? sync.Get(cacheKey, token) : cache.GetAsync(cacheKey, token).AsTask().GetAwaiter().GetResult();

    public static T? GetOrAdd<T>(ICache<T> cache, CacheKey cacheKey, Func<T?> generator, CancellationToken token)
        => cache is ISyncReadCache<T> sync ? sync.GetOrAdd(cacheKey, generator, token) : cache.GetOrAddAsync(cacheKey, generator, static (g, _) => Task.FromResult(g()), token).AsTask().GetAwaiter().GetResult();
}
