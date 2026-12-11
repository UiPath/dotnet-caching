namespace UiPath.Caching.Locking;

public interface IDistributedLock
{
    ValueTask<IAsyncDisposable> AcquireAsync(string key, TimeSpan expiry, TimeSpan waitTimeout, CancellationToken token);

    /// <summary>Non-blocking try-acquire: the lease on success, or <c>null</c> when the lock was not acquired (held, or backend unavailable). Use it, not <see cref="AcquireAsync"/> whose no-op sentinel conflates the two, when "not acquired" matters; the default returns <c>null</c>, so a real distributed lock should override it.</summary>
    ValueTask<IAsyncDisposable?> TryAcquireAsync(string key, TimeSpan expiry, CancellationToken token) =>
        new(default(IAsyncDisposable));
}
