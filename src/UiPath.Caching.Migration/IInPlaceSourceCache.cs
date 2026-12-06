namespace UiPath.Caching.Migration;

/// <summary>Lets the router use the source's layout on both routes while the keys stay in place.</summary>
public interface IInPlaceSourceCache<T> : ISourceCache<T>
    where T : class
{
    /// <summary>Enable only after ownership is verified and all writers and readers honor the clear protocol.</summary>
    bool CanClear => false;

    /// <summary>Acquires the layout's shared writer fence and drains admitted writes, including commands that can still land.</summary>
    /// <remarks>Return null when authorization or a shared fence is unavailable. Every writer must honor the same fence. Honor cancellation and relinquish any fence acquired without returning a lease.</remarks>
    ValueTask<ISourceClearLease?> AcquireClearAsync(CancellationToken cancellationToken) => ValueTask.FromResult<ISourceClearLease?>(null);

    /// <summary>Refreshes the current entry and its storage expiry atomically while it is still valid. A read followed by a rewrite must compare the captured entry.</summary>
    ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken);

    /// <summary>Reads the value and optional validity in one source snapshot.</summary>
    /// <remarks>A source enabling fail-safe must read from the primary so a stale candidate reflects the current stored entry.</remarks>
    ValueTask<SourceSnapshot<T>> ReadSnapshotAsync(string key, CancellationToken cancellationToken);

    /// <summary>Returns a snapshot result for each caller key in input order, including repeated keys.</summary>
    ValueTask<SourceSnapshot<T>[]> GetManyAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken);

    /// <summary>Writes values or removes keys with null values. Returns one outcome per input in order, even after partial success.</summary>
    /// <remarks>Record sends before dispatch and outcomes as learned. If the call fails, is cancelled, or returns an invalid reply, every key is considered uncertain for the default pending window when no progress was recorded. With progress recorded, unreported commands are treated as unsent.</remarks>
    ValueTask<WriteResult[]> WriteManyAsync(IReadOnlyList<KeyValuePair<string, T?>> entries, CacheExpiry expiry, SourceBatchProgress progress, CancellationToken cancellationToken);
}
