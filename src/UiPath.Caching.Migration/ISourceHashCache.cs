namespace UiPath.Caching.Migration;

/// <summary>The application adapter over its older Redis client for one hash cache. It builds its own Redis key from the caller key.</summary>
public interface ISourceHashCache<T>
    where T : class
{
    /// <param name="fields">The fields to return, or null for the whole hash.</param>
    ValueTask<SourceRead<IDictionary<string, T?>>> GetAsync(string key, string[]? fields, CancellationToken cancellationToken);

    /// <param name="mode">Replace the whole key, or merge the fields into the hash it holds.</param>
    /// <param name="expiry">An absolute deadline from the router; <see cref="DateTimeOffset.MaxValue"/> means to store the hash without an expiry, including on a merge.</param>
    ValueTask<WriteResult> SetAsync(string key, IDictionary<string, T?> fields, HashCacheSetOption mode, CacheExpiry expiry, CancellationToken cancellationToken);

    /// <summary>Writes the whole hash and its expiry in one atomic step, only when the key is absent.</summary>
    /// <remarks>A get-or-add fill uses it, so a newer hash that another client wrote while the generator ran is kept.</remarks>
    /// <param name="expiry">An absolute deadline from the router; <see cref="DateTimeOffset.MaxValue"/> means to store the hash without an expiry.</param>
    ValueTask<AddResult> TryAddAsync(string key, IDictionary<string, T?> fields, CacheExpiry expiry, CancellationToken cancellationToken);

    ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken);

    /// <summary>Merges <paramref name="fields"/> into the hash only while <paramref name="guardField"/> holds <paramref name="guardValue"/>, in one atomic step on the source.</summary>
    /// <param name="guardValue">The value the guard field must hold, as the application's own client reads it back. The adapter compares it in the format it stores, which for an older client that keeps raw values is the raw bytes; a missing hash or field never matches.</param>
    /// <param name="expiry">An absolute deadline from the router, which has not passed when the call is made; <see cref="DateTimeOffset.MaxValue"/> means to take the expiry off the hash. <c>default</c> (<see cref="CacheExpiry.Default"/>) keeps the lifetime the hash already has.</param>
    /// <returns>Committed when the condition held and the fields were written; a result with <see cref="WriteResult.ConditionNotMet"/> set when the condition did not hold and nothing was written.</returns>
    ValueTask<WriteResult> SetFieldsIfFieldEqualsAsync(string key, string guardField, T? guardValue, IDictionary<string, T?> fields, CacheExpiry expiry, CancellationToken cancellationToken);

    /// <summary>Removes the whole hash only while <paramref name="guardField"/> holds <paramref name="guardValue"/>, in one atomic step on the source.</summary>
    /// <returns>Committed when the condition held and the hash was removed; a result with <see cref="WriteResult.ConditionNotMet"/> set when it did not hold and nothing was removed.</returns>
    ValueTask<WriteResult> RemoveIfFieldEqualsAsync(string key, string guardField, T? guardValue, CancellationToken cancellationToken);

    ValueTask<WriteResult> RemoveFieldsAsync(string key, string[] fields, CancellationToken cancellationToken);

    /// <summary>Removes every hash of the cache; the scan stays with the source.</summary>
    ValueTask ClearAsync(CancellationToken cancellationToken);
}
