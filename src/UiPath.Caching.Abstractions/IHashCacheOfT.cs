#pragma warning disable S3060 // by design: a cache with the capability interface takes its path, any other (a mock) falls back to the CacheKey members
namespace UiPath.Caching;

public partial interface IHashCache<T>
{
    string Name { get; }

    /// <remarks>A Redis single-field read uses HGET without inspecting <c>_tags_</c>, so it can return a field from a tagged hash.</remarks>
    [OverloadResolutionPriority(1)]
    ValueTask<T?> GetItemAsync(CacheKey cacheKey, string field, CancellationToken token = default);
}
