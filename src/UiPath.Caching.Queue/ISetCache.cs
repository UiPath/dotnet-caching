namespace UiPath.Caching;

/// <summary>A distributed cache backed by a Redis set: an unordered collection of unique members. Despite the package name this is not a FIFO or LIFO queue; PopAsync removes a random member (Redis SPOP).</summary>
/// <remarks>
/// The <c>expiration</c> parameter is not nullable: a caller with no opinion uses the overload without it and gets <see cref="CachePolicy.DistributedExpiration"/>, then the cache default.
/// A duration that is not positive, or a deadline already passed, is rejected with <see cref="ArgumentOutOfRangeException"/>; the no-op implementations in this package enforce nothing.
/// </remarks>
public interface ISetCache : IDisposable
{
    string Name { get; }

    /// <remarks>Expiration applies to the whole key, not to individual members (Redis sets have no per-member TTL); every AddAsync call re-applies it, so adding any member resets the TTL of the entire set.</remarks>
    ValueTask<bool> AddAsync<T>(CacheKey cacheKey, T item, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="AddAsync{T}(CacheKey, T, CachePolicy?, CancellationToken)"/>
    ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="AddAsync{T}(CacheKey, T, CachePolicy?, CancellationToken)"/>
    ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="AddAsync{T}(CacheKey, T, CachePolicy?, CancellationToken)"/>
    ValueTask<long> AddAsync<T>(CacheKey cacheKey, IEnumerable<T> items, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default);

    /// <summary>Removes and returns a random member of the set (Redis SPOP); the set is unordered, so assume no FIFO or LIFO order.</summary>
    ValueTask<T?> PopAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default);

    /// <summary>Removes and returns up to count random members of the set (Redis SPOP); the set is unordered, so assume no FIFO or LIFO order.</summary>
    ValueTask<IReadOnlyCollection<T?>> PopAsync<T>(CacheKey cacheKey, long count, CachePolicy? policy, CancellationToken token = default);

    ValueTask<IReadOnlyCollection<T?>> MembersAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default);

    ValueTask<bool> ContainsItemAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default);

    ValueTask<long> CountAsync<T>(CacheKey cacheKey, CancellationToken token = default);

    ValueTask<bool> RemoveItemAsync<T>(CacheKey cacheKey, T item, CancellationToken token = default);

    ValueTask<long> RemoveItemsAsync<T>(CacheKey cacheKey, IEnumerable<T> items, CancellationToken token = default);

    ValueTask<bool> RemoveAsync<T>(CacheKey cacheKey, CancellationToken token = default);

    ValueTask<bool> ContainsAsync<T>(CacheKey cacheKey, CancellationToken token = default);
}
