namespace UiPath.Caching.Migration;

/// <summary>A move source whose shared Clear fence also admits library-managed mutations.</summary>
/// <remarks>Every node using the layout must implement this interface and honor the same fence before enabling
/// <see cref="IInPlaceSourceCache{T}.CanClear"/>. Writers acquire an admission even while this node cannot start Clear.</remarks>
public interface IClearableKeyMoveSource<T> : IKeyMoveSource<T>
    where T : class
{
    /// <summary>Admits a managed mutation through the same shared fence as <see cref="IInPlaceSourceCache{T}.AcquireClearAsync"/>.</summary>
    /// <remarks>A null result refuses the mutation. Return promptly with a pending operation if the grant requires
    /// waiting. Read-through promotion only proceeds when admission is immediately available. Honor cancellation
    /// and relinquish any admission acquired without returning it.</remarks>
    ValueTask<IAsyncDisposable?> AcquireMoveWriteAsync(CancellationToken cancellationToken);
}
