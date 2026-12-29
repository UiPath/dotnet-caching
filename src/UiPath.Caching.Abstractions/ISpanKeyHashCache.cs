#pragma warning disable S3060 // by design: the default body serves a cache through its CacheKey members
namespace UiPath.Caching;

/// <summary>An <see cref="IHashCache"/> that reads by the key's text without building a <see cref="CacheKey"/>; the <c>Span&lt;char&gt;</c> members of <see cref="IHashCache"/> prefer it, and its batch and field-removal members too.</summary>
/// <remarks>The key span is valid only until the call returns; an implementation copies it before any await.</remarks>
public interface ISpanKeyHashCache
{
    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    ValueTask<T?> GetItemAsync<T>(Span<char> cacheKey, string field, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    ValueTask<IDictionary<string, T?>> GetAsync<T>(Span<char> cacheKey, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    ValueTask<IDictionary<string, T?>> GetAsync<T>(Span<char> cacheKey, string[] fields, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    ValueTask<ICacheEntry<IDictionary<string, T?>>> GetCacheEntryAsync<T>(Span<char> cacheKey, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetOrAddAsync{T}(Span{char}, Func{CancellationToken, Task{T}}, CachePolicy, CancellationToken)"/>
    ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetOrAddAsync{T}(Span{char}, Func{CancellationToken, Task{T}}, CachePolicy, CancellationToken)"/>
    ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetOrAddAsync{T}(Span{char}, Func{CancellationToken, Task{T}}, CachePolicy, CancellationToken)"/>
    ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetOrAddAsync{T}(Span{char}, Func{CancellationToken, Task{T}}, CachePolicy, CancellationToken)"/>
    ValueTask<IDictionary<string, T?>> GetOrAddAsync<T>(Span<char> cacheKey, Func<CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, HashCacheSetOption? setOption, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="IHashCache.GetOrAddAsync{T, TState}(CacheKey, TState, Func{TState, CancellationToken, Task{IDictionary{string, T}}}, CachePolicy, CancellationToken)"/>
    ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="IHashCache.GetOrAddAsync{T, TState}(CacheKey, TState, Func{TState, CancellationToken, Task{IDictionary{string, T}}}, CachePolicy, CancellationToken)"/>
    ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="IHashCache.GetOrAddAsync{T, TState}(CacheKey, TState, Func{TState, CancellationToken, Task{IDictionary{string, T}}}, CachePolicy, CancellationToken)"/>
    ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="IHashCache.GetOrAddAsync{T, TState}(CacheKey, TState, Func{TState, CancellationToken, Task{IDictionary{string, T}}}, CachePolicy, CancellationToken)"/>
    ValueTask<IDictionary<string, T?>> GetOrAddAsync<T, TState>(Span<char> cacheKey, TState state, Func<TState, CancellationToken, Task<IDictionary<string, T?>>> generator, DateTimeOffset expiration, HashCacheSetOption? setOption, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    ValueTask<bool> ContainsAsync<T>(Span<char> cacheKey, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    ValueTask<TimeSpan?> TimeToLiveAsync<T>(Span<char> cacheKey, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    ValueTask<DateTimeOffset?> ExpireTimeAsync<T>(Span<char> cacheKey, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.GetAsync{T}(Span{char}, CachePolicy, CancellationToken)"/>
    ValueTask<IDictionary<string, string?>?> GetMetadataAsync<T>(Span<char> cacheKey, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.SetAsync{T}(Span{char}, T, CachePolicy, CancellationToken)"/>
    ValueTask<bool> SetAsync<T>(Span<char> cacheKey, IDictionary<string, T?> values, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.SetAsync{T}(Span{char}, T, CachePolicy, CancellationToken)"/>
    ValueTask<bool> SetAsync<T>(Span<char> cacheKey, IDictionary<string, T?> values, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.SetAsync{T}(Span{char}, T, CachePolicy, CancellationToken)"/>
    ValueTask<bool> SetAsync<T>(Span<char> cacheKey, IDictionary<string, T?> values, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default);

    /// <inheritdoc cref="ISpanKeyCache.SetAsync{T}(Span{char}, T, CachePolicy, CancellationToken)"/>
    ValueTask<bool> SetAsync<T>(Span<char> cacheKey, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token = default);

    /// <summary>Reads the whole hash as <c>GetCacheEntryAsync</c> does, and says why there is none: that read returns an empty hash both when the key is absent and when the read failed.</summary>
    /// <returns>
    /// <see cref="SnapshotOutcome.Found"/>: the hash is in <see cref="SnapshotRead{T}.Entry"/>, and is empty when it was cached empty.
    /// <see cref="SnapshotOutcome.Absent"/>: the store answered that the key holds no hash.
    /// <see cref="SnapshotOutcome.Unreadable"/>: the key holds a hash that this cache cannot read or deserialize.
    /// <see cref="SnapshotOutcome.Failed"/>: the read failed or was not sent, so the hash may be there.
    /// </returns>
    /// <remarks>A local copy answers as it does for the other reads, and a cancelled read throws.</remarks>
    /// <exception cref="NotSupportedException">The cache cannot tell an absent hash from a failed read.</exception>
    ValueTask<SnapshotRead<IDictionary<string, T?>>> TryGetAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default) =>
        throw new NotSupportedException($"{GetType().Name} does not tell an absent hash from a failed read.");

    /// <summary>Removes the fields from the hash and invalidates the hash on every node; a hash left without fields is gone.</summary>
    /// <exception cref="NotSupportedException">The cache does not remove single fields of a hash.</exception>
    ValueTask<bool> RemoveFieldsAsync<T>(CacheKey cacheKey, string[] fields, CancellationToken token = default) =>
        throw new NotSupportedException($"{GetType().Name} does not remove single fields of a hash.");

    /// <summary>Merges <paramref name="fields"/> into the hash in one atomic step, only while <paramref name="guardField"/> of the stored hash holds the bytes <paramref name="guardValue"/> is written as. Supported by the Redis hash cache and by the router's hash cache over it; a hash cache with a local memory tier, and a memory-only one, does not write conditionally.</summary>
    /// <param name="guardField">The field that is compared. It is written only when <paramref name="fields"/> names it too.</param>
    /// <param name="guardValue">Encoded with the writer the cache uses for a field value of that type under <paramref name="policy"/>, which is the encoding a field write stores; the stored bytes of the field are compared with the result, byte for byte. It matches only while the field holds exactly those bytes, so a value that another writer stored in another encoding does not match, and the encoding of the type has to be deterministic.</param>
    /// <param name="options">Only <see cref="HashCacheEntryOptions.ExpireTime"/> and <see cref="HashCacheEntryOptions.TimeToLive"/> are used; the metadata and the set option are ignored. With neither, the lifetime of the hash is left as it is, and the default expiry of the cache or of its registration does not apply. With one, the hash takes it: a time to live counts from the write (through the router, from the send, once the write fence and the key lock are held), a time to live of <see cref="TimeSpan.MaxValue"/> or an <see cref="HashCacheEntryOptions.ExpireTime"/> of <see cref="DateTimeOffset.MaxValue"/> removes the expiry, and a deadline that has passed deletes the hash, as the write does when the guard matches.</param>
    /// <returns>
    /// <see cref="ConditionalWriteResult.Applied"/>: the guard matched and the fields are stored.
    /// <see cref="ConditionalWriteResult.ConditionNotMet"/>: the guard did not match, or the hash or the guard field is missing; nothing changed.
    /// <see cref="ConditionalWriteResult.Unavailable"/>: nothing was sent (the cache is not connected or the token was cancelled before the command was handed to the connection; the call never throws for a cancelled token, and one cancelled after that answers <see cref="ConditionalWriteResult.Unknown"/> if the command may have run), or the keys are in a state of a move that does not support conditional writes; nothing changed, so try again later.
    /// <see cref="ConditionalWriteResult.Unknown"/>: the command may have run and its reply was lost, so the fields may have been stored; read the hash again before acting.
    /// </returns>
    /// <exception cref="NotSupportedException">The cache has no conditional write.</exception>
    /// <exception cref="ArgumentOutOfRangeException">The time to live is not positive.</exception>
    ValueTask<ConditionalWriteResult> SetFieldsIfFieldEqualsAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, IDictionary<string, T?> fields, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token = default) =>
        throw new NotSupportedException($"{GetType().Name} does not write fields of a hash conditionally.");

    /// <summary>Deletes the hash in one atomic step, only while <paramref name="guardField"/> of the stored hash holds the bytes <paramref name="guardValue"/> is written as. Supported where <see cref="SetFieldsIfFieldEqualsAsync{T}(CacheKey, string, T, IDictionary{string, T}, HashCacheEntryOptions, CachePolicy, CancellationToken)"/> is.</summary>
    /// <param name="guardField">The field that is compared.</param>
    /// <param name="guardValue">Compared as in <see cref="SetFieldsIfFieldEqualsAsync{T}(CacheKey, string, T, IDictionary{string, T}, HashCacheEntryOptions, CachePolicy, CancellationToken)"/>.</param>
    /// <returns>
    /// <see cref="ConditionalWriteResult.Applied"/>: the guard matched and the hash is deleted.
    /// <see cref="ConditionalWriteResult.ConditionNotMet"/>: the guard did not match, or the hash or the guard field is missing; nothing changed.
    /// <see cref="ConditionalWriteResult.Unavailable"/>: nothing was sent, or the keys are in a state of a move that does not support conditional writes; nothing changed, so try again later.
    /// <see cref="ConditionalWriteResult.Unknown"/>: the command may have run and its reply was lost, so the hash may have been deleted; read it again before acting.
    /// </returns>
    /// <exception cref="NotSupportedException">The cache has no conditional delete.</exception>
    ValueTask<ConditionalWriteResult> RemoveIfFieldEqualsAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, CachePolicy? policy, CancellationToken token = default) =>
        throw new NotSupportedException($"{GetType().Name} does not delete a hash conditionally.");
    /// <inheritdoc cref="ISpanKeyCache.RemoveManyAsync{T}(IEnumerable{CacheKey}, CancellationToken)"/>
    ValueTask<IReadOnlyList<CacheKey>> RemoveManyAsync<T>(IEnumerable<CacheKey> cacheKeys, CancellationToken token = default) =>
        this is IHashCache cache
            ? MultiKeyFallback.RunAsync(cacheKeys, (Cache: cache, Token: token), static k => k, static (s, k) => s.Cache.RemoveAsync<T>(k, s.Token))
            : throw new NotSupportedException($"{GetType().Name} is not a cache.");

    /// <inheritdoc cref="ISpanKeyCache.SetManyAsync{T}(IEnumerable{KeyValuePair{CacheKey, T}}, CachePolicy, CancellationToken)"/>
    ValueTask<IReadOnlyList<CacheKey>> SetManyAsync<T>(IEnumerable<KeyValuePair<CacheKey, IDictionary<string, T?>>> keyValues, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token = default) =>
        this is IHashCache cache
            ? MultiKeyFallback.RunAsync(keyValues, (Cache: cache, Options: options, Policy: policy, Token: token), static kv => kv.Key, static (s, kv) => s.Cache.SetAsync<T>(kv.Key, kv.Value, s.Options, s.Policy, s.Token))
            : throw new NotSupportedException($"{GetType().Name} is not a cache.");
}
