using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

internal static class FactoryTimeout
{
    public const string SourceForeground = "foreground";
    public const string SourceRehydrateLock = "rehydrate-lock";

    private const string EventName = "uipath.caching.factory.timed_out";
    private const string TagCacheName = "cache.name";
    private const string TagCacheKey = "cache.key";
    private const string TagSource = "source";

    public static Task<T> RunAsync<T>(
        Func<CancellationToken, Task<T>> factory,
        TimeSpan? factoryTimeout,
        CacheKey cacheKey,
        string cacheName,
        ICachingTelemetryProvider telemetry,
        CancellationToken token,
        string source = SourceForeground,
        TimeProvider? clock = null) =>
        RunAsync(factory, static (f, ct) => f(ct), factoryTimeout, cacheKey, cacheName, telemetry, token, source, clock);

    /// <summary>As the overload above, with the factory's state passed to it rather than bound into a closure.</summary>
    public static Task<T> RunAsync<TState, T>(
        TState state,
        Func<TState, CancellationToken, Task<T>> factory,
        TimeSpan? factoryTimeout,
        CacheKey cacheKey,
        string cacheName,
        ICachingTelemetryProvider telemetry,
        CancellationToken token,
        string source = SourceForeground,
        TimeProvider? clock = null)
    {
        if (factoryTimeout is not null && factoryTimeout.Value > TimeSpan.Zero)
        {
            return RunWithTimeoutAsync(state, factory, factoryTimeout.Value, cacheKey, cacheName, telemetry, source, clock ?? TimeProvider.System, token);
        }

        // Nothing to time, so the factory's own task is handed back: an async wrapper would allocate a second one per run. A throw before it yields stays on the task, as the wrapper reported it.
        try
        {
            return factory(state, token);
        }
        catch (Exception ex)
        {
            return Task.FromException<T>(ex);
        }
    }

    private static async Task<T> RunWithTimeoutAsync<TState, T>(
        TState state,
        Func<TState, CancellationToken, Task<T>> factory,
        TimeSpan factoryTimeout,
        CacheKey cacheKey,
        string cacheName,
        ICachingTelemetryProvider telemetry,
        string source,
        TimeProvider clock,
        CancellationToken token)
    {
        // CancelAfter throws when the delay exceeds Int32.MaxValue ms; clamp so misconfigured values degrade gracefully.
        var clampedTimeout = factoryTimeout.TotalMilliseconds > int.MaxValue
            ? TimeSpan.FromMilliseconds(int.MaxValue)
            : factoryTimeout;

        // The system clock keeps the single linked source; only an injected clock needs its own timer source.
        using var timeout = ReferenceEquals(clock, TimeProvider.System) ? null : new CancellationTokenSource(clampedTimeout, clock);
        using var linkedCts = timeout is null
            ? CancellationTokenSource.CreateLinkedTokenSource(token)
            : CancellationTokenSource.CreateLinkedTokenSource(token, timeout.Token);
        if (timeout is null)
        {
#pragma warning disable RS0030 // The system clock's timer is the linked source's own: no second source per factory run.
            linkedCts.CancelAfter(clampedTimeout);
#pragma warning restore RS0030
        }
        try
        {
            return await factory(state, linkedCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (linkedCts.IsCancellationRequested && !token.IsCancellationRequested)
        {
            telemetry.TryTrackEvent(EventName,
            [
                new(TagCacheName, cacheName),
                new(TagCacheKey, cacheKey.Name),
                new(TagSource, source),
            ]);
            throw new TimeoutException($"Cache factory for key '{cacheKey.Name}' exceeded {clampedTimeout}.");
        }
    }
}
