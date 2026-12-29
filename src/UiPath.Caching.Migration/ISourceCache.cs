namespace UiPath.Caching.Migration;

/// <summary>The application adapter over its older Redis client for one cache. It builds its own Redis key from the caller key.</summary>
public interface ISourceCache<T>
    where T : class
{
    ValueTask<SourceRead<T>> GetAsync(string key, CancellationToken cancellationToken);

    /// <summary>Reads many keys in one call: one result per key, in input order, repeated keys included.</summary>
    /// <remarks>Optional: the default answers null, and the router then reads each key by itself and does not ask this source for a batch again. Return <see cref="SourceRead{T}.Unreadable"/> for one bad value and <see cref="SourceRead{T}.Unavailable"/> for a key without an answer. An exception or a reply of another length also falls back to single reads. The router does not call it on an <see cref="IInPlaceSourceCache{T}"/>.</remarks>
    ValueTask<SourceRead<T>[]?> ReadManyAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken) => new((SourceRead<T>[]?)null);

    /// <param name="expiry">A deadline, or <see cref="CacheExpiry.Default"/> for no expiry.</param>
    ValueTask<WriteResult> SetAsync(string key, T value, CacheExpiry expiry, CancellationToken cancellationToken);

    /// <summary>Atomically writes the value and expiry if the key is absent.</summary>
    /// <remarks>A get-or-add stores the value its generator made with this method, so a source that does not support it stores none. An in-place source must also treat a logically expired row as absent and replace it atomically, even while the row is still physically present. A still-valid row is protected even if its value is unreadable.</remarks>
    /// <param name="expiry">A deadline, or <see cref="CacheExpiry.Default"/> for no expiry.</param>
    ValueTask<AddResult> TryAddAsync(string key, T value, CacheExpiry expiry, CancellationToken cancellationToken);

    ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken);

    /// <summary>Removes every entry of the cache; the scan stays with the source.</summary>
    ValueTask ClearAsync(CancellationToken cancellationToken);
}
