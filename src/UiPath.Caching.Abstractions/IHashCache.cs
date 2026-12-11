#pragma warning disable S3060 // by design: a cache with the capability interface takes its path, any other (a mock) falls back to the CacheKey members
namespace UiPath.Caching;

/// <remarks>
/// The <c>expiration</c> parameter is not nullable: a caller with no opinion uses the overload without it and gets <see cref="CachePolicy.DistributedExpiration"/>, then the cache default.
/// A duration that is not positive, or a deadline already passed, is rejected with <see cref="ArgumentOutOfRangeException"/>; the no-op implementations in this package enforce nothing.
/// </remarks>
public partial interface IHashCache : IDisposable
{
    string Name { get; }

    /// <remarks>A Redis single-field read uses HGET without inspecting <c>_tags_</c>, so it can return a field from a tagged hash.</remarks>
    [OverloadResolutionPriority(1)]
    ValueTask<T?> GetItemAsync<T>(CacheKey cacheKey, string field, CachePolicy? policy, CancellationToken token = default);
}
