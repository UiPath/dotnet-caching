using System.Net;

namespace UiPath.Caching.Broadcast.Redis;

internal sealed partial class RedisStreamNotifyChannel : IDisposable
{
    /// <summary>Test seam run between the entry guard and the interlock in <c>Subscribe</c>.</summary>
    internal Action? AfterEntryGuardForTests;

    private static readonly TimeSpan DisposeDrainTimeout = TimeSpan.FromSeconds(5);
    // StackExchange.Redis's default timeout, until the connection is up and can tell its own.
    private static readonly TimeSpan DefaultPeriod = TimeSpan.FromSeconds(5);

    private readonly Func<Exception, bool>? _onRefused;
    private readonly IRedisConnector _redis;
    private readonly SignalingFetchWaiter _waiter;
    private readonly ILogger _logger;
    private readonly TimeProvider _clock;
    // _waiter ownership lives with the topic; this class only signals it and never disposes it.
    private readonly Action<RedisChannel, RedisValue> _handler;
    private readonly ITimer _subscribeTimer;
    private readonly TimeSpan _timerDueTime;
    private readonly ManualResetEventSlim _subscribingDone = new(initialState: true);
    private readonly Lock _liveGate = new();
    // Under _liveGate: the subscription connections reported down, and a failure that named no connection.
    private readonly HashSet<EndPoint?> _subscriptionsDown = [];
    // Under _liveGate: failures handled once their connection was back; their restores wake the reader again (null: a failure that named none).
    private readonly HashSet<EndPoint?> _restoresToWake = [];
    // Swapped by UseChannel, read under _liveGate: a struct is not read atomically.
    private RedisChannel _channelValue;
    // The multiplexer's timeout, read once the connection is up, unless configured.
    private TimeSpan _timerPeriod;
    private bool _periodKnown;
    private Action? _unsubscribe;
    private int _subscribing;
    private int _resubscribeRequested;
    private int _failures;
    // The server refuses the subscription for good (ACL, command disabled): this topic polls only.
    private volatile bool _denied;
    // ConnectAsync threw ObjectDisposedException: a tick already queued on the pool must not connect again.
    private volatile bool _connectorGone;
    private volatile bool _disposed;
    // Live for the waiter's long interval only while subscribed, connected and not denied.
    private volatile bool _subscribed;
    private bool _unnamedFailure;
    // Under _liveGate: the connector's multiplexer as of the last reconnect; events from any other one no longer count.
    private IConnectionMultiplexer? _current;
    // Bumped by every subscription failure, so a subscribe that a failure overtook does not read as up.
    private long _connectionFailures;

    public RedisStreamNotifyChannel(
        RedisChannel channel,
        IRedisConnector redis,
        ILogger logger,
        SignalingFetchWaiter waiter,
        TimeSpan? subscriberTimeout,
        TimeSpan? subscriberDueTime,
        RedisValue self,
        TimeProvider clock,
        Func<Exception, bool>? onRefused = null)
    {
        _clock = clock;
        _channelValue = channel;
        _onRefused = onRefused;
        _redis = redis;
        _logger = logger;
        _waiter = waiter;
        _redis.OnReconnected += OnReconnected;
        _redis.OnConnectionFailed += OnConnectionFailed;
        _redis.OnConnectionRestored += OnConnectionRestored;
        // Skip our own ring: this node never dispatches its own entries; the poll acknowledges them.
        _handler = (_, publisher) =>
        {
            if (publisher != self)
            {
                _waiter.Ring();
            }
        };
        _periodKnown = subscriberTimeout > TimeSpan.Zero;
        _timerPeriod = _periodKnown ? subscriberTimeout!.Value : DefaultPeriod;
        _timerDueTime = subscriberDueTime ?? _timerPeriod.Multiply(0.5);
        _subscribeTimer = _clock.CreateTimer(Subscribe, null, _timerDueTime, _timerPeriod);
    }

    private RedisChannel Channel
    {
        get
        {
            lock (_liveGate)
            {
                return _channelValue;
            }
        }
    }

    private bool Stopped => _disposed || _denied || _connectorGone;

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }
        _disposed = true;
        _redis.OnReconnected -= OnReconnected;
        _redis.OnConnectionFailed -= OnConnectionFailed;
        _redis.OnConnectionRestored -= OnConnectionRestored;
        _subscribed = false;
        PublishLive();
        _subscribeTimer.Dispose();
        using var drain = new CancellationTokenSource(DisposeDrainTimeout, _clock);
        try
        {
            _subscribingDone.Wait(drain.Token);
        }
        catch (OperationCanceledException) when (drain.IsCancellationRequested)
        {
            // A late subscription is retired when it completes.
        }
        Unsubscribe();
        _subscribingDone.Dispose();
    }

    /// <summary>Moves the doorbell to <paramref name="channel"/>: drops the subscription to the old one and takes one to the new, as after a reconnect.</summary>
    public void UseChannel(RedisChannel channel)
    {
        if (_disposed)
        {
            return;
        }

        lock (_liveGate)
        {
            _channelValue = channel;
            _subscribed = false;
            PublishLiveLocked();
        }

        Unsubscribe();
        _denied = false;
        // Asked for first, so a subscribe in flight reads it and re-arms in its finally.
        Volatile.Write(ref _resubscribeRequested, 1);

        Reschedule(_timerDueTime);
    }

    private void Subscribe(object? state)
    {
        if (Stopped)
        {
            return;
        }
        AfterEntryGuardForTests?.Invoke();
        if (Interlocked.CompareExchange(ref _subscribing, 1, 0) != 0)
        {
            // The attempt already in flight re-arms the timer for whoever asked, so this one can drop out.
            return;
        }
        if (Stopped)
        {
            // A flag was set between the guard and the interlock.
            Interlocked.Exchange(ref _subscribing, 0);
            return;
        }
        Volatile.Write(ref _resubscribeRequested, 0);
        try
        {
            _subscribingDone.Reset();
        }
        catch (ObjectDisposedException)
        {
            // Dispose ran between the _disposed check and here; release the interlock and bail.
            Interlocked.Exchange(ref _subscribing, 0);
            return;
        }
        _ = SubscribeAsync();
    }

    // Off the timer's pool thread: a slow server or a cold connection holds no thread for the subscribe's round trip.
    private async Task SubscribeAsync()
    {
        try
        {
            Unsubscribe();
            // Awaited first: asked for before the connection is up, the subscriber would block this thread until it is.
            await ConnectOrMarkGoneAsync().ConfigureAwait(false);
            var subscriber = _redis.Subscriber;
            if (!_periodKnown)
            {
                _periodKnown = true;
                _timerPeriod = TimeSpan.FromMilliseconds(subscriber.Multiplexer.TimeoutMilliseconds);
            }

            var failuresBefore = Interlocked.Read(ref _connectionFailures);
            // Taken once: the closure must undo this subscription even after UseChannel has moved on.
            var channel = Channel;
            await SubscribeOrUndoAsync(subscriber, channel).ConfigureAwait(false);
            _unsubscribe = () => subscriber.Unsubscribe(channel, _handler, CommandFlags.FireAndForget);
            if (_disposed)
            {
                Unsubscribe();
                return;
            }
            // Idle until something asks for another attempt. A reconnect that raced this one is
            // honored below, once the interlock is free and a fresh callback can get through.
            Reschedule(Timeout.InfiniteTimeSpan);
            _failures = 0;
            MarkSubscribed(failuresBefore);
            LogSubscribed(Channel);
            _waiter.Signal();
        }
        catch (Exception ex) when ((RedisUtils.IsDenied(ex) || RedisUtils.IsUnsupportedCommand(ex)) && _onRefused?.Invoke(ex) == true)
        {
            // The topic moved the doorbell to another channel, through UseChannel, which armed the resubscribe.
        }
        catch (Exception ex) when (RedisUtils.IsDenied(ex) || RedisUtils.IsUnsupportedCommand(ex))
        {
            _denied = true;
            Reschedule(Timeout.InfiniteTimeSpan);
            LogSubscribeDenied(ex, Channel);
        }
        catch (ObjectDisposedException)
        {
            // The connector is gone for good: retrying would only throw again every period.
            Reschedule(Timeout.InfiniteTimeSpan);
        }
        catch (Exception ex)
        {
            // A disposed connector that throws from Subscriber or Multiplexer does not set _connectorGone; the next ConnectAsync does, at most one extra attempt.
            // The first failure of a streak is worth a warning; the retries, one per timer period, are not.
            LogSubscribeError(++_failures == 1 ? LogLevel.Warning : LogLevel.Debug, ex, Channel);
            Reschedule(_timerPeriod);
        }
        finally
        {
            Interlocked.Exchange(ref _subscribing, 0);
            // Only now can a scheduled callback get past the contention check, so a reconnect that
            // arrived during this attempt — or one whose own callback bailed on it — is armed here.
            if (Volatile.Read(ref _resubscribeRequested) != 0 && !_denied && !_connectorGone)
            {
                Reschedule(_timerDueTime);
            }
            try
            {
                _subscribingDone.Set();
            }
            catch (ObjectDisposedException)
            {
                // Dispose timed out waiting for this callback and disposed the gate; nothing to signal.
            }
        }
    }

    // StackExchange.Redis registers the handler before the round trip; one left behind would be added again by the retry and keep the subscription alive.
    private async Task SubscribeOrUndoAsync(ISubscriber subscriber, RedisChannel channel)
    {
        try
        {
            await subscriber.SubscribeAsync(channel, _handler).ConfigureAwait(false);
        }
        catch
        {
            try
            {
                await subscriber.UnsubscribeAsync(channel, _handler, CommandFlags.FireAndForget).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                LogUnsubscribeError(ex, channel);
            }

            throw;
        }
    }

    private async Task ConnectOrMarkGoneAsync()
    {
        try
        {
            await _redis.ConnectAsync().ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            // Only the connector's own disposal is final; one from the subscribe step may be a retired multiplexer.
            _connectorGone = true;
            throw;
        }
    }

    private void MarkSubscribed(long failuresBefore)
    {
        lock (_liveGate)
        {
            if (Interlocked.Read(ref _connectionFailures) == failuresBefore)
            {
                // Subscribed on a connection that is up: the failures before it are over.
                _subscriptionsDown.Clear();
                _unnamedFailure = false;
            }
            // A reconnect that landed meanwhile may have dropped this subscription with the old connection; the retry makes it live.
            _subscribed = Volatile.Read(ref _resubscribeRequested) == 0;
            PublishLiveLocked();
        }
    }

    // Taken and cleared in one step: a subscription landing between the two would stay registered.
    private void Unsubscribe() => Release(Interlocked.Exchange(ref _unsubscribe, null));

    private void Release(Action? unsubscribe)
    {
        try
        {
            unsubscribe?.Invoke();
        }
        catch (Exception ex)
        {
            LogUnsubscribeError(ex, Channel);
        }
    }

    private void Reschedule(TimeSpan dueTime)
    {
        try
        {
            _subscribeTimer.Change(dueTime, _timerPeriod);
        }
        catch (ObjectDisposedException)
        {
            // Disposed concurrently; nothing left to reschedule.
        }
    }

    private void OnReconnected(object? sender, EventArgs e)
    {
        if (_disposed || _denied || _connectorGone)
        {
            return;
        }
        // Asked for first: a subscribe completing meanwhile then reads it and stays not live.
        Volatile.Write(ref _resubscribeRequested, 1);
        lock (_liveGate)
        {
            // The retired connection will not report its restores; the resubscribe covers what it dropped.
            _subscriptionsDown.Clear();
            _restoresToWake.Clear();
            _unnamedFailure = false;
            // Swapped in before this event, so a subscribe already on it is not mistaken for the retired one; read under the lock, so a later reconnect's wins.
            _current = CurrentMultiplexer();
            _subscribed = false;
            PublishLiveLocked();
        }
        Reschedule(_timerDueTime);
    }

    // Null, which counts every sender as current, when the connector cannot say: the resubscribe must still be armed.
    private IConnectionMultiplexer? CurrentMultiplexer()
    {
        try
        {
            return _redis.Subscriber.Multiplexer;
        }
        catch (Exception ex)
        {
            LogSubscribeError(LogLevel.Warning, ex, Channel);
            return null;
        }
    }

    private void OnConnectionFailed(object? sender, EventArgs e)
    {
        bool over;
        lock (_liveGate)
        {
            if (IsRetired(sender))
            {
                return;
            }
            // Only the subscription connection carries the doorbell; a failed command connection loses none of it.
            if (e is ConnectionFailedEventArgs { ConnectionType: not ConnectionType.Subscription })
            {
                return;
            }
            Interlocked.Increment(ref _connectionFailures);
            // StackExchange.Redis reconnects before it reports the failure and raises both events on the pool, so the restore
            // can come first and find nothing to clear: a failure whose connection is up again would keep the doorbell down for good.
            var failed = e as ConnectionFailedEventArgs;
            // Over also for another server than the channel's, once that one answers: only the server that serves the channel
            // carries the doorbell. The failed server is asked as well, as in a cluster any connected primary answers for a channel
            // that has no current server.
            over = UpAgain(sender, failed is null ? [] : [failed.EndPoint]);
            if (over)
            {
                // The connection can read as up before the subscription is taken again on it: its restore wakes the reader once more.
                _restoresToWake.Add(failed?.EndPoint);
            }
            else
            {
                if (failed is not null)
                {
                    _subscriptionsDown.Add(failed.EndPoint);
                }
                else
                {
                    _unnamedFailure = true;
                }
                PublishLiveLocked();
            }
        }

        // A ring published while the connection was down is lost: one read covers it, as on a restore.
        if (over)
        {
            _waiter.Signal();
        }
    }

    /// <summary>
    /// Whether the channel's subscription connection is up and so is each server a failure named. The channel alone is not enough:
    /// in a cluster a channel with no current server is answered for by any connected primary.
    /// </summary>
    /// <remarks>Asked of the multiplexer that raised the event, never of the connector, whose subscriber can block until it connects.</remarks>
    private bool UpAgain(object? sender, IEnumerable<EndPoint?> endPoints)
    {
        if (sender is not IConnectionMultiplexer multiplexer)
        {
            return false;
        }

        try
        {
            return multiplexer.GetSubscriber().IsConnected(_channelValue)
                && endPoints.All(endPoint => endPoint is not null && multiplexer.GetServer(endPoint).IsConnected);
        }
        catch (Exception)
        {
            // A multiplexer that cannot say (no pub/sub, disposed, a wrapper's own error): down until a restore says otherwise.
            return false;
        }
    }

    private void OnConnectionRestored(object? sender, EventArgs e)
    {
        bool woke;
        lock (_liveGate)
        {
            if (IsRetired(sender))
            {
                return;
            }
            var wasLive = IsLiveLocked();
            var owed = TakeRestoreToWakeLocked(e);
            if (RestoreEndsFailuresLocked(sender, e))
            {
                _unnamedFailure = false;
                _subscriptionsDown.Clear();
                PublishLiveLocked();
            }
            woke = owed || (!wasLive && IsLiveLocked());
        }

        // A ring published before the subscription was taken again on the restored connection is lost: one read covers it.
        if (woke)
        {
            _waiter.Signal();
        }
    }

    // Under _liveGate. Whether this restore answers a failure handled once its connection was already back.
    private bool TakeRestoreToWakeLocked(EventArgs e)
    {
        switch (e)
        {
            case ConnectionFailedEventArgs { ConnectionType: ConnectionType.Subscription } restored:
                return _restoresToWake.Remove(restored.EndPoint);
            case ConnectionFailedEventArgs:
                return false;
            default:
                var owed = _restoresToWake.Count > 0;
                _restoresToWake.Clear();
                return owed;
        }
    }

    // Under _liveGate. Up again once the last subscription connection that went down is back, not on an unrelated restore.
    private bool RestoreEndsFailuresLocked(object? sender, EventArgs e)
    {
        if (e is not ConnectionFailedEventArgs restored)
        {
            return true;
        }

        if (restored.ConnectionType == ConnectionType.Subscription
            && (_subscriptionsDown.Remove(restored.EndPoint) || _unnamedFailure)
            && _subscriptionsDown.Count == 0)
        {
            return true;
        }

        // The subscription restore may have been handled before the failure it answers, while the server's command connection was
        // still down; any later restore then finds the failures it recorded over, or none is left to end them.
        return (_unnamedFailure || _subscriptionsDown.Count > 0) && UpAgain(sender, _subscriptionsDown);
    }

    private void PublishLive()
    {
        lock (_liveGate)
        {
            PublishLiveLocked();
        }
    }

    private void PublishLiveLocked() => _waiter.SetNotifyLive(IsLiveLocked());

    private bool IsRetired(object? sender) => _current is not null && sender is IConnectionMultiplexer multiplexer && !ReferenceEquals(multiplexer, _current);

    private bool IsLiveLocked() => _subscribed && !_unnamedFailure && _subscriptionsDown.Count == 0 && !_disposed;

    [LoggerMessage(Level = LogLevel.Debug, Message = "Stream notify subscribed: {Channel}")]
    private partial void LogSubscribed(RedisChannel channel);

    [LoggerMessage(Message = "Stream notify subscribe error: {Channel}; retrying")]
    private partial void LogSubscribeError(LogLevel level, Exception ex, RedisChannel channel);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Stream notify subscription refused by the server for {Channel}; this topic polls only. Grant the connection user SUBSCRIBE and the channel (ACL &pattern), or set NotifyEnabled: false.")]
    private partial void LogSubscribeDenied(Exception ex, RedisChannel channel);

    [LoggerMessage(Level = LogLevel.Error, Message = "Stream notify unsubscribe error: {Channel}")]
    private partial void LogUnsubscribeError(Exception ex, RedisChannel channel);
}
