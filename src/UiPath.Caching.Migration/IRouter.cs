namespace UiPath.Caching.Migration;

public interface IRouter
{
    /// <summary>Raised after a transition has drained, with the mode now in force.</summary>
    event Action<RouterMode, RouterModeReason>? ModeChanged;

    /// <summary>The mode new calls start in; a call that started before a change finishes in the mode it started in.</summary>
    RouterMode Mode { get; }

    RouterModeReason ModeReason { get; }

    /// <summary>The routed cache as the library's own <see cref="ICache{T}"/>. A source route or in-place adapter refuses the public <c>ICache.TryAdd</c>, <c>TryFill</c>, <c>SetIfChanged</c>, <c>TimeToLive</c> and <c>ExpireTime</c>. The returned cache's <c>ClearAsync</c> runs the same clear as <see cref="ClearAsync"/>. In-place adapters support <c>Refresh</c> and use <see cref="ISourceCache{T}.TryAddAsync"/> for internal conditional creates. In-place batch <c>GetOrAdd</c> follows the point path for unreadable keys and for unavailable reads on the source route. Fills preserve valid unreadable rows. Other source routes refuse refresh. While a group's keys move, <c>Refresh</c> answers false and <c>SetIfChanged</c> reports <c>Failed</c>, and a call that gets no answer is a miss, the factory's value or false, never an exception.</summary>
    ICache<T> Get<T>(string cacheName)
        where T : class;

    /// <summary>The routed hash cache as the library's own <see cref="IHashCache{T}"/>. A metadata write throws <see cref="NotSupportedException"/> on every path. While the source serves the group, <c>Refresh</c>, <c>TimeToLive</c> and <c>ExpireTime</c> throw it too, as the source has none, and a write that carries metadata is refused; every other member works on every path. While a group's keys move, a write or refresh whose metadata the in-place format cannot hold answers false.</summary>
    IHashCache<T> GetHash<T>(string cacheName)
        where T : class;

    /// <summary>The routed set cache. While its group moves, adds go to one side after a check of the other, reads take both sides, and a member is never copied.</summary>
    ISetCache GetSet(string cacheName);

    /// <summary>Clears one routed cache by name. A group whose keys are moving has its own clear.</summary>
    /// <remarks>An in-place clear blocks local writers while draining and scanning, bounded by the router source timeout and the cache scan timeout. The shared source fence stays held until the scan stops and the lease is released.</remarks>
    /// <exception cref="NotSupportedException">The cache is registered with no source, which is the only way the router clears keys.</exception>
    Task ClearAsync(string cacheName, CancellationToken cancellationToken = default);

    /// <summary>Puts every call on the source path and returns once calls started in library mode have ended, or the source timeout has passed.</summary>
    Task EnterBypassAsync(CancellationToken cancellationToken = default);

    /// <summary>Withdraws the explicit request and leaves bypass once nothing else asks for it; throws TimeoutException if the prerequisites do not settle in time.</summary>
    Task LeaveBypassAsync(CancellationToken cancellationToken = default);
}
