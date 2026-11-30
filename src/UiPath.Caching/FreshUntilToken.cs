using Microsoft.Extensions.Primitives;

namespace UiPath.Caching;

/// <summary>Ends a local copy of an observed value at its freshness bound on the monotonic clock: the store asks it on a lookup and on a scan, and drops the entry once it has changed. It carries no safety; every hit tests the entry it got back.</summary>
internal sealed class FreshUntilToken(TimeProvider clock, long freshUntil) : IChangeToken
{
    public bool HasChanged => clock.GetTimestamp() >= freshUntil;

    public bool ActiveChangeCallbacks => false;

    public IDisposable RegisterChangeCallback(Action<object?> callback, object? state) => Disposable.Empty;
}
