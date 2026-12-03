using System.Net;

namespace UiPath.Caching.Broadcast.Redis;

internal sealed partial class RedisStreamNotifyChannel : IDisposable
{
    /// <summary>Test seam run between the entry guard and the interlock in <c>Subscribe</c>.</summary>
    internal Action? AfterEntryGuardForTests;

    private static readonly TimeSpan DisposeDrainTimeout = TimeSpan.FromSeconds(5);
    // StackExchange.Redis's default timeout, until the connection is up and can tell its own.
    private static readonly TimeSpan DefaultPeriod = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan MaxResubscribeGap = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan MinResubscribeGap = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MinRearmDelay = TimeSpan.FromMilliseconds(1);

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
    // Swapped by UseChannel, read under _liveGate: a struct is not read atomically.
    private RedisChannel _channelValue;
    // The multiplexer's timeout, read once the connection is up, unless configured.
    private TimeSpan _timerPeriod;
    private bool _periodKnown;
    private Action? _unsubscribe;
    private int _subscribing;
    private int _resubscribeRequested;
    private int _failures;
    // Under _liveGate: when the last move was requested, and how long refusals must wait before the next one; doubles while they keep coming.
    private long _lastMoveRequest;
    private TimeSpan _moveGap;
    private bool _moveRequestedBefore;
    // Under _liveGate: the pending request is a move the backoff holds until _lastMoveRequest.
    private bool _moveHeld;
    // Under _liveGate: bumped with each write of _moveHeld, so a delay computed before one is known to be old.
    private int _moveHeldVersion;
    // Under _liveGate: the next attempt checks that its subscription left the replica.
    private bool _verifyMove;
    // Read and written only by the attempt that holds _subscribing.
    private bool _pinWarned;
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
        // Asked for first, so a subscribe in flight reads it and re-arms in its finally. Together with the held mark,
        // so a refusal during the unsubscribe cannot hold this prompt request back to its deadline.
        lock (_liveGate)
        {
            HoldMoveLocked(false);
            Volatile.Write(ref _resubscribeRequested, 1);
        }

        Reschedule(_timerDueTime);
    }

    /// <summary>Takes the subscription again on the node that owns the channel's slot now, off a node that became a replica; repeated refusals back off.</summary>
    public void Resubscribe()
    {
        if (_disposed || Stopped || Volatile.Read(ref _resubscribeRequested) != 0)
        {
            return;
        }

        Action? release;
        lock (_liveGate)
        {
            if (Volatile.Read(ref _resubscribeRequested) != 0)
            {
                return;
            }

            HoldMoveLocked(NextMoveDelayLocked() > TimeSpan.Zero);
            // Taken under the gate, so it is never the subscription of the attempt that consumes this request.
            release = Interlocked.Exchange(ref _unsubscribe, null);
            RequestMoveLocked();
        }

        // Let go now, also when the backoff holds the move: the subscription of a shared channel moves only once no topic holds it.
        Release(release);
        lock (_liveGate)
        {
            // A timer callback that came before the release subscribed while the old handler still held the subscription, so it moved nothing.
            if (release is not null && Volatile.Read(ref _resubscribeRequested) == 0)
            {
                RequestMoveLocked();
            }
        }

        // A move held back by the backoff still runs when the gap ends: nothing else would move a subscription left on the replica.
        Rearm(_timerDueTime);
    }

    /// <summary>How long the next move waits: none after a quiet spell, else the rest of a gap that doubles while refusals keep coming.</summary>
    private TimeSpan NextMoveDelayLocked()
    {
        var now = _clock.GetTimestamp();
        var minGap = _timerDueTime > MinResubscribeGap ? _timerDueTime : MinResubscribeGap;
        var since = _moveRequestedBefore ? _clock.GetElapsedTime(_lastMoveRequest, now) : TimeSpan.MaxValue;
        var delay = TimeSpan.Zero;
        if (since >= _moveGap.Multiply(2))
        {
            _moveRequestedBefore = true;
            _moveGap = minGap;
        }
        else
        {
            if (since < _moveGap)
            {
                delay = _moveGap - (since > TimeSpan.Zero ? since : TimeSpan.Zero);
            }

            _moveGap = TimeSpan.FromTicks(Math.Min(_moveGap.Ticks * 2, Math.Max(MaxResubscribeGap.Ticks, minGap.Ticks)));
        }

        _lastMoveRequest = now + (long)(delay.TotalSeconds * _clock.TimestampFrequency);
        return delay;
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
        // Cleared together: a Resubscribe between the two would lose its held deadline.
        bool early;
        var verifyMove = false;
        lock (_liveGate)
        {
            // A callback already running when a refusal held its move back must not take the move before the deadline.
            early = _moveHeld && _clock.GetElapsedTime(_lastMoveRequest) < TimeSpan.Zero;
            if (!early)
            {
                Volatile.Write(ref _resubscribeRequested, 0);
                HoldMoveLocked(false);
                verifyMove = _verifyMove;
                _verifyMove = false;
            }
        }

        if (early)
        {
            Interlocked.Exchange(ref _subscribing, 0);
            // Only the time left: a timer can fire a moment early, and the due time on top would make the move late.
            Rearm(MinRearmDelay);
            return;
        }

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
        _ = SubscribeAsync(verifyMove);
    }

    // Off the timer's pool thread: a slow server or a cold connection holds no thread for the subscribe's round trip.
    private async Task SubscribeAsync(bool verifyMove)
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
            WarnWhenPinnedToReplica(verifyMove, subscriber, channel);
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
            KeepVerifyMove(verifyMove);
            Reschedule(_timerPeriod);
        }
        finally
        {
            Interlocked.Exchange(ref _subscribing, 0);
            // Only now can a scheduled callback get past the contention check, so a reconnect that
            // arrived during this attempt — or one whose own callback bailed on it — is armed here.
            if (Volatile.Read(ref _resubscribeRequested) != 0 && !_denied && !_connectorGone)
            {
                Rearm(_timerDueTime);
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

    // Another handler on the same channel keeps the multiplexer's subscription where it is, so a move that did not happen shows only here.
    private void WarnWhenPinnedToReplica(bool verifyMove, ISubscriber subscriber, RedisChannel channel)
    {
        if (!verifyMove)
        {
            return;
        }

        try
        {
            if (!_pinWarned && subscriber.SubscribedEndpoint(channel) is { } endpoint && subscriber.Multiplexer.GetServer(endpoint).IsReplica)
            {
                _pinWarned = true;
                LogSubscriptionPinnedToReplica(channel);
            }
        }
        catch (Exception ex)
        {
            LogSubscribeError(LogLevel.Debug, ex, channel);
        }
    }

    // The retry of an attempt that failed does its check.
    private void KeepVerifyMove(bool verifyMove)
    {
        lock (_liveGate)
        {
            _verifyMove |= verifyMove;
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

    private void RequestMoveLocked()
    {
        _verifyMove = true;
        Volatile.Write(ref _resubscribeRequested, 1);
        _subscribed = false;
        PublishLiveLocked();
    }

    private void HoldMoveLocked(bool held)
    {
        _moveHeld = held;
        _moveHeldVersion++;
    }

    /// <summary>Arms the timer for the pending request. A held move waits for its deadline, and at least <paramref name="floor"/>.</summary>
    private void Rearm(TimeSpan floor)
    {
        TimeSpan delay;
        int version;
        bool stale;
        do
        {
            lock (_liveGate)
            {
                version = _moveHeldVersion;
                delay = RearmDelayLocked(floor);
            }

            // Outside the gate: a clock may run the callback inside this call. So a prompt request can come between the two
            // and have its shorter delay overwritten; then arm again. A delay that is too short needs no check, the callback returns early.
            Reschedule(delay);
            lock (_liveGate)
            {
                stale = version != _moveHeldVersion;
            }
        }
        while (stale && delay > _timerDueTime);
    }

    private TimeSpan RearmDelayLocked(TimeSpan floor)
    {
        if (!_moveHeld)
        {
            return _timerDueTime;
        }

        var left = -_clock.GetElapsedTime(_lastMoveRequest);
        return left > floor ? left : floor;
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
            _unnamedFailure = false;
            // Swapped in before this event, so a subscribe already on it is not mistaken for the retired one; read under the lock, so a later reconnect's wins.
            _current = CurrentMultiplexer();
            HoldMoveLocked(false);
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
        lock (_liveGate)
        {
            if (IsRetired(sender))
            {
                return;
            }
            // Only the subscription connection carries the doorbell; a failed command connection loses none of it.
            if (e is ConnectionFailedEventArgs failed)
            {
                if (failed.ConnectionType != ConnectionType.Subscription)
                {
                    return;
                }
                _subscriptionsDown.Add(failed.EndPoint);
            }
            else
            {
                _unnamedFailure = true;
            }
            Interlocked.Increment(ref _connectionFailures);
            PublishLiveLocked();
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
            if (e is ConnectionFailedEventArgs restored)
            {
                // Up again once the last subscription connection that went down is back, not on an unrelated restore.
                if (restored.ConnectionType != ConnectionType.Subscription
                    || !(_subscriptionsDown.Remove(restored.EndPoint) || _unnamedFailure)
                    || _subscriptionsDown.Count > 0)
                {
                    return;
                }
                _unnamedFailure = false;
            }
            else
            {
                _unnamedFailure = false;
                _subscriptionsDown.Clear();
            }
            PublishLiveLocked();
            woke = !wasLive && IsLiveLocked();
        }

        // A ring published before the subscription was taken again on the restored connection is lost: one read covers it.
        if (woke)
        {
            _waiter.Signal();
        }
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

    [LoggerMessage(Level = LogLevel.Warning, Message = "Stream notify subscription for {Channel} is still on a replica after it was taken again, so the doorbell publish keeps being refused and the topic polls. Another handler on the same channel may be holding it there.")]
    private partial void LogSubscriptionPinnedToReplica(RedisChannel channel);

    [LoggerMessage(Level = LogLevel.Error, Message = "Stream notify unsubscribe error: {Channel}")]
    private partial void LogUnsubscribeError(Exception ex, RedisChannel channel);
}
