using Microsoft.Extensions.Logging;

namespace UiPath.Caching.Migration;

/// <summary>The router's side of the bridge: no adapter failure reaches a caller or the host, at most <see cref="MaxPending"/> publishes are in flight, and a received message only evicts.</summary>
internal sealed partial class BridgeHost(IChannelBridge bridge, string origin, RouterCore core, ILogger logger)
{
    public const int DefaultMaxPending = 16;

    private static readonly TimeSpan FirstRetry = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan LastRetry = TimeSpan.FromMinutes(1);

    private IDisposable? _subscription;
    private TaskCompletionSource? _capacityChanged;
    private int _pending;
    private int _waiters;
    private int _publishFailureLogged;
    private int _detached;

    public string Origin { get; } = origin;

    /// <summary>Adapter calls that may be running, including ones a caller stopped waiting for; publishes beyond it are dropped.</summary>
    public int MaxPending { get; init; } = DefaultMaxPending;

    /// <summary>Subscribes off the start path, so an adapter that blocks never holds the router's start; a failure is retried with backoff until it works or the router stops.</summary>
    public void Attach(Func<string, IRouterParticipant?> find, Action clearAll)
    {
        void OnMessage(BridgeMessage message) => Receive(message, find, clearAll);
        _ = Task.Run(() => SubscribeAsync(OnMessage), CancellationToken.None);
    }

    /// <summary>A subscription that fails to dispose is counted and logged; the router's stop carries on.</summary>
    public void Detach()
    {
        Volatile.Write(ref _detached, 1);
        try
        {
            Interlocked.Exchange(ref _subscription, null)?.Dispose();
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            RouterTelemetry.CountBridge("detach_failed", BridgeMessageKind.Clear);
            LogSubscriptionDisposeFailed(ex);
        }
    }

    public ValueTask PublishAsync(BridgeMessageKind kind, string cacheName, string? key, long? batchStarted = null)
    {
        if (batchStarted is { } started)
        {
            return PublishBatchAsync(kind, cacheName, key, started);
        }

        return TryTakeSlot() ? SendAsync(kind, cacheName, key, core.SourceTimeout) : DropPublish(kind);
    }

    private ValueTask DropPublish(BridgeMessageKind kind)
    {
        RouterTelemetry.CountBridge("publish_dropped", kind);
        if (FirstPublishFailure())
        {
            LogPublishDropped();
        }

        return ValueTask.CompletedTask;
    }

    private bool TryTakeSlot()
    {
        var pending = Volatile.Read(ref _pending);
        while (pending < MaxPending)
        {
            var held = Interlocked.CompareExchange(ref _pending, pending + 1, pending);
            if (held == pending)
            {
                return true;
            }

            pending = held;
        }

        return false;
    }

    private void ReleaseSlot()
    {
        Interlocked.Decrement(ref _pending);
        if (Volatile.Read(ref _waiters) != 0)
        {
            Interlocked.Exchange(ref _capacityChanged, null)?.TrySetResult();
        }
    }

    private ValueTask PublishBatchAsync(BridgeMessageKind kind, string cacheName, string? key, long started)
    {
        if (TryTakeSlot())
        {
            return SendAsync(kind, cacheName, key, core.SourceTimeout);
        }

        var remaining = core.SourceTimeout - core.Clock.GetElapsedTime(started);
        return remaining <= TimeSpan.Zero ? DropPublish(kind) : WaitAndSendAsync(kind, cacheName, key, started, remaining);
    }

    private async ValueTask WaitAndSendAsync(BridgeMessageKind kind, string cacheName, string? key, long started, TimeSpan budget)
    {
        using var deadline = new CancellationTokenSource(budget, core.Clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token, core.StopToken);
        if (!await WaitForSlotAsync(linked.Token).ConfigureAwait(false))
        {
            await DropPublish(kind).ConfigureAwait(false);
            return;
        }

        if (linked.IsCancellationRequested || core.Clock.GetElapsedTime(started) >= core.SourceTimeout)
        {
            ReleaseSlot();
            await DropPublish(kind).ConfigureAwait(false);
            return;
        }

        await SendAsync(kind, cacheName, key, core.SourceTimeout).ConfigureAwait(false);
    }

    private async ValueTask<bool> WaitForSlotAsync(CancellationToken token)
    {
        Interlocked.Increment(ref _waiters);
        try
        {
            return await WaitForSlotCoreAsync(token).ConfigureAwait(false);
        }
        finally
        {
            if (Interlocked.Decrement(ref _waiters) == 0)
            {
                Interlocked.Exchange(ref _capacityChanged, null)?.TrySetResult();
            }
        }
    }

    private async ValueTask<bool> WaitForSlotCoreAsync(CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            var signal = Volatile.Read(ref _capacityChanged);
            if (signal is null)
            {
                var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                signal = Interlocked.CompareExchange(ref _capacityChanged, ready, null) ?? ready;
            }

            // Close the race with a release that happened before the waiter registered.
            if (TryTakeSlot())
            {
                return true;
            }

            try
            {
                await signal.Task.WaitAsync(token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                return false;
            }
        }

        return false;
    }

    private async ValueTask SendAsync(BridgeMessageKind kind, string cacheName, string? key, TimeSpan budget)
    {
        CancellationTokenSource? deadline = null;
        CancellationTokenSource? linked = null;
        Task call;
        CancellationToken token;
        try
        {
            deadline = new CancellationTokenSource(budget, core.Clock);
            linked = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token, core.StopToken);
            var message = new BridgeMessage(kind, cacheName, key, Origin: Origin);
            token = linked.Token;

            // On the thread pool, so an adapter that blocks before it returns cannot hold the caller past the deadline.
            call = Task.Run(() => bridge.PublishAsync(message, token).AsTask(), CancellationToken.None);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            linked?.Dispose();
            deadline?.Dispose();
            ReleaseSlot();
            RouterTelemetry.CountBridge("publish_failed", kind);
            if (FirstPublishFailure())
            {
                LogPublishNotStarted(ex);
            }

            return;
        }

        var cleanup = call.ContinueWith(
            (finished, state) =>
            {
                // Observed even when the caller stopped waiting first.
                _ = finished.Exception;
                var (sources, owner) = ((CancellationTokenSource[], BridgeHost))state!;
                foreach (var source in sources)
                {
                    source.Dispose();
                }

                owner.ReleaseSlot();
            },
            (new[] { linked, deadline }, this),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        try
        {
            await call.WaitAsync(token).ConfigureAwait(false);

            // Logged again after the next failure, so an outage that comes back is seen.
            Volatile.Write(ref _publishFailureLogged, 0);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            RouterTelemetry.CountBridge("publish_failed", kind);
            if (FirstPublishFailure())
            {
                LogPublishFailed(ex);
            }
        }
        finally
        {
            // Return a completed send's slot before the next batch slice can start.
            if (call.IsCompleted)
            {
                await cleanup.ConfigureAwait(false);
            }
        }
    }

    private bool FirstPublishFailure() => Interlocked.Exchange(ref _publishFailureLogged, 1) == 0;

    private bool TrySubscribe(Action<BridgeMessage> onMessage)
    {
        try
        {
            Volatile.Write(ref _subscription, bridge.Subscribe(onMessage));

            // A stop that ran while Subscribe was still blocked found nothing to dispose; this one is disposed here instead.
            if (Volatile.Read(ref _detached) == 1)
            {
                Detach();
            }

            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            RouterTelemetry.CountBridge("subscribe_failed", BridgeMessageKind.Clear);
            LogSubscribeFailed(ex);
            return false;
        }
    }

    private async Task SubscribeAsync(Action<BridgeMessage> onMessage)
    {
        if (Volatile.Read(ref _detached) == 1 || TrySubscribe(onMessage))
        {
            return;
        }

        var delay = FirstRetry;
        while (Volatile.Read(ref _detached) == 0 && !core.StopToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(delay, core.Clock, core.StopToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            if (Volatile.Read(ref _detached) == 1 || TrySubscribe(onMessage))
            {
                return;
            }

            delay = delay * 2 < LastRetry ? delay * 2 : LastRetry;
        }
    }

    private void Receive(BridgeMessage message, Func<string, IRouterParticipant?> find, Action clearAll)
    {
        if (Volatile.Read(ref _detached) == 1)
        {
            return;
        }

        try
        {
            if (string.Equals(message.Origin, Origin, StringComparison.Ordinal))
            {
                RouterTelemetry.CountBridge("own", message.Kind);
                return;
            }

            switch (message.Kind)
            {
                case BridgeMessageKind.Key when message.CacheName is { } name && message.Key is { Length: > 0 } key && find(name) is { } cache:
                    cache.EvictLocal(key);
                    break;
                case BridgeMessageKind.Clear when message.CacheName is { } name && find(name) is { } cache:
                    cache.ResetLocal();
                    break;
                case BridgeMessageKind.Tag when message.Tag is { Length: > 0 }:
                    clearAll();
                    break;
                default:
                    RouterTelemetry.CountBridge("unknown", message.Kind);
                    return;
            }

            RouterTelemetry.CountBridge("evicted", message.Kind);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            RouterTelemetry.CountBridge("receive_failed", message.Kind);
            LogMessageNotApplied(ex);
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "The bridge subscription could not be disposed.")]
    private partial void LogSubscriptionDisposeFailed(Exception exception);

    [LoggerMessage(Level = LogLevel.Warning, Message = "A bridge publish was dropped: the adapter already has the most calls in flight. Later failures are counted only.")]
    private partial void LogPublishDropped();

    [LoggerMessage(Level = LogLevel.Warning, Message = "A bridge publish could not start.")]
    private partial void LogPublishNotStarted(Exception exception);

    [LoggerMessage(Level = LogLevel.Warning, Message = "A bridge publish failed; peers on the older client may serve their copy up to the local cap. Later failures are counted only.")]
    private partial void LogPublishFailed(Exception exception);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The bridge could not subscribe; retrying in the background.")]
    private partial void LogSubscribeFailed(Exception exception);

    [LoggerMessage(Level = LogLevel.Debug, Message = "A bridge message could not be applied.")]
    private partial void LogMessageNotApplied(Exception exception);
}
