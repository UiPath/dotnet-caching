namespace UiPath.Caching.Broadcast.Redis;

internal sealed class SignalingFetchWaiter(TimeSpan pollInterval, TimeSpan? notifiedPollInterval = null, TimeProvider? timeProvider = null, TimeSpan? idlePollInterval = null, TimeSpan? minReadInterval = null, Random? spread = null) : IFetchWaiter
{
    /// <summary>The least share of its interval that a poll wait or a hold lasts; the rest is random. A burst of reads spreads over the interval within a few reads, for about a tenth more of them.</summary>
    internal const double LeastShare = 0.8;

    // One late entry may be a doorbell that raced the poll; two in a row, with no doorbell delivering between them, are not.
    private const int MissesToShorten = 2;
    // Notified intervals without an unannounced entry before a delivering doorbell lengthens the waits again.
    private const int QuietIntervalsToRecover = 12;

    private readonly SemaphoreSlim _semaphore = new(0, 1);
    private readonly TimeProvider _clock = timeProvider ?? TimeProvider.System;
    // The doorbell's health: the reader observes it and the connection events reset it, each under this gate.
    private readonly Lock _health = new();
    private volatile bool _disposed;
    private volatile bool _notifyLive;
    // A doorbell of another node arrived since the last observed read.
    private int _rang;
    // A signal that is no doorbell came since the last read began: no wait is held for the least time between two reads.
    private int _prompt;
    // A doorbell is held until the least time has passed; the ones that follow it need no wake-up of their own.
    private volatile bool _holding;
    // Entries of other nodes arrived unannounced while the doorbell read as live: the waits are the poll interval.
    private volatile bool _shortened;
    // A new subscription ended a fallback; the next observed read reports it.
    private bool _resetWhileShortened;
    // Bumped by every new subscription, so a wait that ran under the old one is not counted against it.
    private int _subscription;
    private int _waitSubscription;
    // The reader's own: when its last read of new entries began; null before the first.
    private long? _readStarted;
    // The reader's own: whether its last idle wait ran its whole interval, and the unannounced entries it has seen.
    private bool _timedOut;
    private int _misses;
    private long _lastMiss;
    // The reader's own: the wait while the doorbell is live. It doubles while the stream stays idle and starts over when anything happens.
    private TimeSpan _liveWait = notifiedPollInterval ?? pollInterval;

    /// <summary>Raised when the doorbell turns live.</summary>
    internal event Action? BecameLive;

    // A live doorbell lengthens the wait past the poll interval, at once or once the stream stays idle.
    public bool ObservesReads => _notifyLive && notifiedPollInterval is { } notified && (notified > pollInterval || idlePollInterval > notified);

    public bool DoorbellLive => _notifyLive && !_shortened;

    public bool PollRanOut { get; private set; }

    /// <summary>Whether the doorbell is live, so a wait lasts the notified interval.</summary>
    internal bool NotifyLive => _notifyLive;

    /// <summary>Whether a live doorbell missed entries, so a wait lasts the poll interval all the same.</summary>
    internal bool Shortened => _shortened;

    public void ReadStarting()
    {
        if (minReadInterval > TimeSpan.Zero)
        {
            _readStarted = _clock.GetTimestamp();
            // This read answers every signal before it.
            Interlocked.Exchange(ref _prompt, 0);
        }
    }

    public async Task WaitAsync(CancellationToken cancellationToken)
    {
        _timedOut = false;
        _waitSubscription = Volatile.Read(ref _subscription);
        // Only a wait that began with the doorbell live counts: one that began before could not have been woken by it.
        var live = _notifyLive && notifiedPollInterval is not null;
        var interval = live && !_shortened ? _liveWait : pollInterval;
        var share = NextShare();
        var wait = Least(WholeMilliseconds(interval * share), interval);
        var woken = await WaitCoreAsync(wait, cancellationToken).ConfigureAwait(false);
        PollRanOut = !woken;
        _timedOut = live && !woken;
        if (woken && minReadInterval is { } least && _readStarted is { } started)
        {
            // Never past the wait in force, so a doorbell does not bring a read later than no doorbell would.
            await HoldAsync(started, Least(least * share, wait), cancellationToken).ConfigureAwait(false);
        }

        if (!_timedOut)
        {
            // Woken, or not under a live doorbell: the stream is not known to be idle.
            _liveWait = notifiedPollInterval ?? pollInterval;
        }
    }

    public Task WaitAsync(TimeSpan timeout, CancellationToken cancellationToken)
    {
        // A retry or a disconnected wait: what the next read finds says nothing about the doorbell, or about an idle stream.
        PollRanOut = false;
        _timedOut = false;
        _liveWait = notifiedPollInterval ?? pollInterval;
        return WaitCoreAsync(timeout, cancellationToken);
    }

    /// <summary>While live, a wait lasts the notified interval; losing it wakes the wait in progress so the next one is the short one.</summary>
    public void SetNotifyLive(bool live)
    {
        if (_notifyLive == live)
        {
            return;
        }

        if (live)
        {
            // A subscription taken again has missed nothing yet.
            lock (_health)
            {
                _subscription++;
                _misses = 0;
                if (_shortened)
                {
                    _shortened = false;
                    _resetWhileShortened = true;
                }
            }
        }

        _notifyLive = live;
        if (live)
        {
            BecameLive?.Invoke();
        }
        else
        {
            Signal();
        }
    }

    /// <summary>A doorbell of another node: ends the wait once the least time between two reads has passed, and shows that doorbells arrive.</summary>
    public void Ring()
    {
        Volatile.Write(ref _rang, 1);
        // The read at the end of the hold begins after this doorbell's entry was added, so it finds it.
        if (!_holding)
        {
            Wake();
        }
    }

    public DoorbellHealth ObserveRead(bool fromOthers)
    {
        var timedOut = _timedOut;
        _timedOut = false;
        var rang = Interlocked.Exchange(ref _rang, 0) != 0;
        // Only an idle wait, found below, lengthens the next one; everything else starts over from the notified interval.
        var waited = _liveWait;
        _liveWait = notifiedPollInterval ?? pollInterval;
        lock (_health)
        {
            if (_resetWhileShortened)
            {
                _resetWhileShortened = false;
                return DoorbellHealth.Recovered;
            }

            if (!ObservesReads)
            {
                return DoorbellHealth.Unchanged;
            }

            // A doorbell arrived, whatever its read found: doorbells reach this node.
            if (rang)
            {
                return Rang();
            }

            if (!timedOut || _waitSubscription != _subscription)
            {
                return DoorbellHealth.Unchanged;
            }

            if (!fromOthers)
            {
                // The wait ran its whole interval under this subscription, nothing rang and no other node wrote: the stream is idle.
                if (!_shortened)
                {
                    _liveWait = Longer(waited);
                }

                return DoorbellHealth.Unchanged;
            }

            // The wait ran its whole interval under this subscription and nothing rang, yet another node's entry was there.
            _lastMiss = _clock.GetTimestamp();
            if (_shortened || ++_misses < MissesToShorten)
            {
                return DoorbellHealth.Unchanged;
            }

            _shortened = true;
            return DoorbellHealth.Missed;
        }
    }

    public void Signal()
    {
        // Fenced ahead of the look at the semaphore: a wait that a doorbell already woke must see it.
        Interlocked.Exchange(ref _prompt, 1);
        Wake();
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }
        _disposed = true;
        _semaphore.Dispose();
    }

    /// <summary>Rounded up: the semaphore drops the rest, so a short wait would end at once and the last part of a hold would spin.</summary>
    private static TimeSpan WholeMilliseconds(TimeSpan time) => TimeSpan.FromMilliseconds(Math.Ceiling(time.TotalMilliseconds));

    private static TimeSpan Least(TimeSpan one, TimeSpan other) => one < other ? one : other;

    private void Wake()
    {
        // A pending wake-up is the common case under churn; returning here avoids a thrown SemaphoreFullException per signal.
        if (_disposed || _semaphore.CurrentCount != 0)
        {
            return;
        }
        try
        {
            _semaphore.Release();
        }
        catch (SemaphoreFullException)
        {
            // Another signal raced in after the check; collapsing to one is the desired behavior.
        }
        catch (ObjectDisposedException)
        {
            // Disposed concurrently with Signal — nothing to wake up.
        }
    }

    /// <summary>A random 80 to 100%: readers that one event started together, such as a reconnect of every node, drift apart again.</summary>
    private double NextShare() => spread is null ? 1 : 1 - ((1 - LeastShare) * spread.NextDouble());

    /// <summary>Waits until <paramref name="least"/> has passed since <paramref name="started"/>; only a signal that is no doorbell ends it sooner.</summary>
    private async Task HoldAsync(long started, TimeSpan least, CancellationToken cancellationToken)
    {
        _holding = true;
        try
        {
            while (!_disposed && Volatile.Read(ref _prompt) == 0 && least - _clock.GetElapsedTime(started) is var left && left > TimeSpan.Zero)
            {
                await WaitCoreAsync(WholeMilliseconds(left), cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            _holding = false;
        }
    }

    /// <summary>Twice the wait an idle stream just ran, up to the idle interval; the wait itself when no idle interval is longer.</summary>
    private TimeSpan Longer(TimeSpan waited)
    {
        if (idlePollInterval is not { } longest || waited >= longest)
        {
            return waited;
        }

        return waited < longest - waited ? waited + waited : longest;
    }

    /// <summary>Under <see cref="_health"/>: a doorbell arrived, so the count restarts, and a fallback ends once no entry came unannounced for a while.</summary>
    private DoorbellHealth Rang()
    {
        if (!_shortened)
        {
            _misses = 0;
            return DoorbellHealth.Unchanged;
        }

        if (_clock.GetElapsedTime(_lastMiss) < notifiedPollInterval!.Value * QuietIntervalsToRecover)
        {
            return DoorbellHealth.Unchanged;
        }

        _misses = 0;
        _shortened = false;
        return DoorbellHealth.Recovered;
    }

    /// <summary>Whether the wait was woken rather than run to its end.</summary>
    private async Task<bool> WaitCoreAsync(TimeSpan timeout, CancellationToken cancellationToken)
    {
        if (_disposed)
        {
            return true;
        }
        try
        {
            if (timeProvider is null || timeProvider == TimeProvider.System)
            {
                return await _semaphore.WaitAsync(timeout, cancellationToken).ConfigureAwait(false);
            }

            if (await _semaphore.WaitAsync(0, cancellationToken).ConfigureAwait(false))
            {
                return true;
            }
            return await WaitOnClockAsync(timeout, timeProvider, cancellationToken).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            // Disposed concurrently with Wait — treat as a normal wake-up so the fetch loop can observe disposal.
            return true;
        }
    }

    private async Task<bool> WaitOnClockAsync(TimeSpan timeout, TimeProvider clock, CancellationToken cancellationToken)
    {
        if (timeout == TimeSpan.Zero)
        {
            return await _semaphore.WaitAsync(0, cancellationToken).ConfigureAwait(false);
        }

        using var timeoutCts = new CancellationTokenSource(timeout, clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);
        try
        {
            await _semaphore.WaitAsync(linked.Token).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException) when (timeoutCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            // The clock-driven timeout elapsed, which is a normal return.
            return false;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }
    }
}
