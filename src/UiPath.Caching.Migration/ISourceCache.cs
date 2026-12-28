namespace UiPath.Caching.Migration;

/// <summary>The application adapter over its older Redis client for one cache. It builds its own Redis key from the caller key.</summary>
public interface ISourceCache<T>
    where T : class
{
    ValueTask<SourceRead<T>> GetAsync(string key, CancellationToken cancellationToken);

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
