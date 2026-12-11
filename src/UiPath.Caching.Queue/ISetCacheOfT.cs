namespace UiPath.Caching;

/// <summary>A strongly-typed distributed cache backed by a Redis set: an unordered collection of unique members. Despite the package name this is not a FIFO or LIFO queue; PopAsync removes a random member (Redis SPOP).</summary>
public interface ISetCache<T>
{
    string Name { get; }

    /// <remarks>Expiration applies to the whole key, not to individual members (Redis sets have no per-member TTL); every AddAsync call re-applies it, so adding any member resets the TTL of the entire set.</remarks>
    ValueTask<bool> AddAsync(CacheKey cacheKey, T item, CancellationToken token = default);

    /// <inheritdoc cref="AddAsync(CacheKey, T, CancellationToken)"/>
    ValueTask<long> AddAsync(CacheKey cacheKey, IEnumerable<T> items, CancellationToken token = default);

    /// <inheritdoc cref="AddAsync(CacheKey, T, CancellationToken)"/>
    ValueTask<long> AddAsync(CacheKey cacheKey, IEnumerable<T> items, TimeSpan expiration, CancellationToken token = default);

    /// <inheritdoc cref="AddAsync(CacheKey, T, CancellationToken)"/>
    ValueTask<long> AddAsync(CacheKey cacheKey, IEnumerable<T> items, DateTimeOffset expiration, CancellationToken token = default);

    /// <summary>Removes and returns a random member of the set (Redis SPOP); the set is unordered, so assume no FIFO or LIFO order.</summary>
    ValueTask<T?> PopAsync(CacheKey cacheKey, CancellationToken token = default);

    /// <summary>Removes and returns up to count random members of the set (Redis SPOP); the set is unordered, so assume no FIFO or LIFO order.</summary>
    ValueTask<IReadOnlyCollection<T?>> PopAsync(CacheKey cacheKey, long count, CancellationToken token = default);

    ValueTask<IReadOnlyCollection<T?>> MembersAsync(CacheKey cacheKey, CancellationToken token = default);

    ValueTask<bool> ContainsItemAsync(CacheKey cacheKey, T item, CancellationToken token = default);

    ValueTask<long> CountAsync(CacheKey cacheKey, CancellationToken token = default);

    ValueTask<bool> RemoveItemAsync(CacheKey cacheKey, T item, CancellationToken token = default);

    ValueTask<long> RemoveItemsAsync(CacheKey cacheKey, IEnumerable<T> items, CancellationToken token = default);

    ValueTask<bool> RemoveAsync(CacheKey cacheKey, CancellationToken token = default);

    ValueTask<bool> ContainsAsync(CacheKey cacheKey, CancellationToken token = default);
}
