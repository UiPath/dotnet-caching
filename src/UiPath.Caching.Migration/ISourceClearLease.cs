namespace UiPath.Caching.Migration;

/// <summary>Exclusive authorization to clear a source layout after its writers have drained.</summary>
/// <remarks>The source owns the shared fence until release is confirmed. Keep the layout fenced if release stalls or fails, even after the router stops waiting.</remarks>
public interface ISourceClearLease : IAsyncDisposable
{
    /// <summary>Clears the layout under the shared authorization and returns false if authorization is revoked.</summary>
    /// <remarks>The router flushes local tiers and publishes peer invalidation before this call confirms authorization. Check authorization at scan start and prevent further deletes after revocation. Honor cancellation promptly and hold the shared writer fence until the scan stops. Cancellation, timeout or failure can leave some rows deleted and others intact. The router publishes another invalidation when the scan stops.</remarks>
    ValueTask<bool> TryClearAsync(CancellationToken cancellationToken);
}
