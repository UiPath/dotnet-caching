namespace UiPath.Caching;

/// <summary>A cache whose keys are values of <typeparamref name="TKey"/>, formatted by its definition.</summary>
public interface ICache<TKey, TValue>
{
    /// <summary>The name of the provider behind the cache.</summary>
    string Name { get; }

    ValueTask<CacheValue<TValue>> TryGetAsync(TKey key, CancellationToken token = default);

    /// <summary>Reads the values of several keys, in the order of <paramref name="keys"/>.</summary>
    ValueTask<CacheValue<TValue>[]> TryGetAsync(TKey[] keys, CancellationToken token = default);

    ValueTask<bool> ContainsAsync(TKey key, CancellationToken token = default);

    ValueTask<TimeSpan?> TimeToLiveAsync(TKey key, CancellationToken token = default);

    ValueTask<DateTimeOffset?> ExpireTimeAsync(TKey key, CancellationToken token = default);

    ValueTask<TValue?> GetOrAddAsync(TKey key, Func<TKey, CancellationToken, Task<TValue?>> generator, CancellationToken token = default);

    ValueTask<TValue?> GetOrAddAsync(TKey key, Func<TKey, CancellationToken, Task<TValue?>> generator, TimeSpan expiration, CancellationToken token = default);

    ValueTask<TValue?> GetOrAddAsync(TKey key, Func<TKey, CancellationToken, Task<TValue?>> generator, DateTimeOffset expiration, CancellationToken token = default);

    /// <summary>Reads the values of several keys, in the order of <paramref name="keys"/>, or generates and stores the missing ones.</summary>
    ValueTask<CacheValue<TValue>[]> GetOrAddAsync(TKey[] keys, Func<TKey[], CancellationToken, Task<KeyValuePair<TKey, TValue?>[]>> generator, CancellationToken token = default);

    /// <inheritdoc cref="GetOrAddAsync(TKey[], Func{TKey[], CancellationToken, Task{KeyValuePair{TKey, TValue}[]}}, CancellationToken)"/>
    ValueTask<CacheValue<TValue>[]> GetOrAddAsync(TKey[] keys, Func<TKey[], CancellationToken, Task<KeyValuePair<TKey, TValue?>[]>> generator, TimeSpan expiration, CancellationToken token = default);

    /// <inheritdoc cref="GetOrAddAsync(TKey[], Func{TKey[], CancellationToken, Task{KeyValuePair{TKey, TValue}[]}}, CancellationToken)"/>
    ValueTask<CacheValue<TValue>[]> GetOrAddAsync(TKey[] keys, Func<TKey[], CancellationToken, Task<KeyValuePair<TKey, TValue?>[]>> generator, DateTimeOffset expiration, CancellationToken token = default);

    /// <summary>Reads the value of a key, or generates it from the previous one.</summary>
    ValueTask<TValue?> GetOrAddAsync(TKey key, Func<TKey, GeneratorContext<TValue>, CancellationToken, Task<GeneratorResult<TValue>>> generator, CancellationToken token = default);

    ValueTask<TValue?> GetOrAddWithExpirationAsync(TKey key, Func<TKey, CancellationToken, Task<GeneratedValue<TValue>>> generator, CancellationToken token = default);

    ValueTask<bool> SetAsync(TKey key, TValue value, CancellationToken token = default);

    ValueTask<bool> SetAsync(TKey key, TValue value, TimeSpan expiration, CancellationToken token = default);

    ValueTask<bool> SetAsync(TKey key, TValue value, DateTimeOffset expiration, CancellationToken token = default);

    ValueTask<bool> SetAsync(KeyValuePair<TKey, TValue>[] values, CancellationToken token = default);

    ValueTask<bool> SetAsync(KeyValuePair<TKey, TValue>[] values, TimeSpan expiration, CancellationToken token = default);

    ValueTask<bool> SetAsync(KeyValuePair<TKey, TValue>[] values, DateTimeOffset expiration, CancellationToken token = default);

    /// <summary>Stores the value of a key that is not in the cache.</summary>
    ValueTask<bool> TryAddAsync(TKey key, TValue value, CancellationToken token = default);

    /// <inheritdoc cref="TryAddAsync(TKey, TValue, CancellationToken)"/>
    ValueTask<bool> TryAddAsync(TKey key, TValue value, TimeSpan expiration, CancellationToken token = default);

    /// <inheritdoc cref="TryAddAsync(TKey, TValue, CancellationToken)"/>
    ValueTask<bool> TryAddAsync(TKey key, TValue value, DateTimeOffset expiration, CancellationToken token = default);

    /// <summary>Restarts the lifetime of a key. A cache with no distributed tier keeps the old lifetime and answers false.</summary>
    ValueTask<bool> RefreshAsync(TKey key, CancellationToken token = default);

    /// <summary>Gives a key a new lifetime. A cache with no distributed tier keeps the old lifetime and answers false.</summary>
    ValueTask<bool> RefreshAsync(TKey key, TimeSpan expiration, CancellationToken token = default);

    /// <summary>Gives a key a new expiry time. A cache with no distributed tier keeps the old expiry time and answers false.</summary>
    ValueTask<bool> RefreshAsync(TKey key, DateTimeOffset expiration, CancellationToken token = default);

    ValueTask<bool> RemoveAsync(TKey key, CancellationToken token = default);

    ValueTask<bool> RemoveAsync(TKey[] keys, CancellationToken token = default);

    /// <summary>Removes every key of this cache.</summary>
    ValueTask ClearAsync(CancellationToken token = default);

    /// <summary>Stores the value of a key unless it already has one, with a lifetime.</summary>
    ValueTask<FillResult<TValue>> TryFillAsync(TKey key, TValue value, TimeSpan expiration, CancellationToken token = default);

    /// <summary>Stores the value of a key unless it already has one, until a time.</summary>
    ValueTask<FillResult<TValue>> TryFillAsync(TKey key, TValue value, DateTimeOffset expiration, CancellationToken token = default);

    /// <summary>Stores the value of a key if it differs from the stored one, with a lifetime.</summary>
    ValueTask<ChangeResult<TValue>> SetIfChangedAsync(TKey key, TValue value, IEqualityComparer<TValue> comparer, TimeSpan expiration, CancellationToken token = default);

    /// <summary>Stores the value of a key if it differs from the stored one, until a time.</summary>
    ValueTask<ChangeResult<TValue>> SetIfChangedAsync(TKey key, TValue value, IEqualityComparer<TValue> comparer, DateTimeOffset expiration, CancellationToken token = default);
}
