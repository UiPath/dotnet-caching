using System.Runtime.CompilerServices;

namespace UiPath.Caching.Migration;

/// <summary>The time one blocking call may spend on Redis, the retry on the other client included. It stops while a generator runs; its clock's timer or the waiting thread itself ends it.</summary>
internal sealed class SyncBudget : IDisposable
{
    /// <summary>The longest the waiting thread sleeps before it checks the budget itself, so a timer that cannot run (every pool thread held) never holds a call past its budget by more than this.</summary>
    public static readonly TimeSpan DefaultSliceCap = TimeSpan.FromSeconds(1);

#if NET9_0_OR_GREATER
    private readonly Lock _gate = new();
#else
    private readonly object _gate = new();
#endif
    private readonly TimeProvider _clock;
    private readonly TimeSpan _sliceCap;
    private readonly CancellationToken _caller;
    private TimeSpan _left;
    private long _since;
    private int _stops;
    private bool _ranOut;
    private bool _disposed;
    private CancellationTokenSource? _source;
    private ITimer? _timer;
    private ManualResetEventSlim? _wake;
    private object? _made;
    private bool _hasMade;

    public SyncBudget(TimeProvider clock, TimeSpan budget, CancellationToken caller)
        : this(clock, budget, DefaultSliceCap, caller)
    {
    }

    /// <summary>A budget whose waiting thread sleeps at most <paramref name="sliceCap"/> at a time.</summary>
    /// <param name="sliceCap">The longest single sleep of the waiting thread; tests lengthen it to show what wakes the thread early.</param>
    public SyncBudget(TimeProvider clock, TimeSpan budget, TimeSpan sliceCap, CancellationToken caller)
    {
        _clock = clock;
        _left = budget;
        _caller = caller;
        _sliceCap = sliceCap;
    }

    /// <summary>The route the call was admitted on; set when the budget starts.</summary>
    public Route Route { get; private set; }

    public RoutePath Path => Route.Path;

    /// <summary>The budget ended the call, and the caller's own token did not.</summary>
    public bool RanOut
    {
        get
        {
            lock (_gate)
            {
                return _ranOut && !_caller.IsCancellationRequested;
            }
        }
    }

    /// <summary>Test seam: called each time the waiting thread goes to sleep.</summary>
    internal Action? Sleeping { get; set; }

    private CancellationToken Token => _source?.Token ?? _caller;

    /// <summary>Starts the budget once the local tier has missed, and gives the token the call's Redis work runs under.</summary>
    public CancellationToken Start(Route route)
    {
        Route = route;
        _source = _caller.CanBeCanceled ? CancellationTokenSource.CreateLinkedTokenSource(_caller) : new CancellationTokenSource();
        lock (_gate)
        {
            _since = _clock.GetTimestamp();
            _timer = _clock.CreateTimer(static state => ((SyncBudget)state!).Expire(), this, _left, Timeout.InfiniteTimeSpan);
        }

        return _source.Token;
    }

    /// <summary>Takes the generator for the call's own load and stops the budget while it runs; false once the caller is no longer waiting (the budget ran out, its token was cancelled, or it returned), as nobody would take the value.</summary>
    public bool TryClaim()
    {
        lock (_gate)
        {
            if (_ranOut || _disposed || _caller.IsCancellationRequested)
            {
                return false;
            }

            StopLocked();
            return true;
        }
    }

    /// <summary>Keeps the value the generator made, the answer if the write after it runs out of time.</summary>
    public void Made(object? value)
    {
        lock (_gate)
        {
            _made = value;
            _hasMade = true;
        }
    }

    /// <summary>The value made under this budget, when the budget then ran out on the write.</summary>
    public bool TryTakeMade(out object? value)
    {
        lock (_gate)
        {
            value = _made;
            return _hasMade && _ranOut && !_caller.IsCancellationRequested;
        }
    }

    public void Stop()
    {
        lock (_gate)
        {
            StopLocked();
        }
    }

    public void Resume()
    {
        bool spent;
        lock (_gate)
        {
            if (--_stops > 0 || _disposed || _timer is null)
            {
                return;
            }

            _since = _clock.GetTimestamp();
            spent = _left <= TimeSpan.Zero;
            if (!spent)
            {
                _timer.Change(_left, Timeout.InfiniteTimeSpan);
            }

            // The waiting thread slept as long as a stopped budget lets it: it wakes to measure what is left now.
            _wake?.Set();
        }

        if (spent)
        {
            Expire();
        }
    }

    /// <summary>Blocks for the call's result; past the budget it throws <see cref="OperationCanceledException"/>, and <see cref="RanOut"/> says why.</summary>
    /// <remarks>The value task is touched once, for its awaiter, with no context captured; a call that has completed allocates nothing.</remarks>
    public TResult Wait<TResult>(ValueTask<TResult> pending)
    {
        var awaiter = pending.ConfigureAwait(false).GetAwaiter();
        return awaiter.IsCompleted ? awaiter.GetResult() : Wait(new Blocked<TResult>(awaiter, this));
    }

    public void Dispose()
    {
        ManualResetEventSlim? wake;
        lock (_gate)
        {
            _disposed = true;
            wake = _wake;
            _wake = null;
        }

        _timer?.Dispose();
        _source?.Dispose();
        wake?.Dispose();
    }

    /// <summary>How long the thread sleeps before it checks the budget itself: what is left on the clock, at most the cap, and the cap while the budget is stopped.</summary>
    internal TimeSpan Slice()
    {
        lock (_gate)
        {
            if (_stops > 0)
            {
                return _sliceCap;
            }

            var remaining = _left - _clock.GetElapsedTime(_since);
            if (remaining <= TimeSpan.Zero)
            {
                return TimeSpan.Zero;
            }

            return remaining < _sliceCap ? remaining : _sliceCap;
        }
    }

    private TResult Wait<TResult>(Blocked<TResult> blocked)
    {
        var wake = new ManualResetEventSlim();
        lock (_gate)
        {
            _wake = wake;
        }

        blocked.Watch();
        while (true)
        {
            wake.Reset();
            if (blocked.HasEnded)
            {
                return blocked.Result();
            }

            if (Token.IsCancellationRequested)
            {
                // A call that ended as the caller gave up is answered; one still running is left to the end to read.
                return blocked.TryLeave() ? throw new OperationCanceledException(Token) : blocked.Result();
            }

            Sleeping?.Invoke();
            Sleep(wake, Slice());
            Spend();
        }
    }

    private void StopLocked()
    {
        if (_stops++ == 0 && !_disposed && _timer is not null)
        {
            _left -= _clock.GetElapsedTime(_since);
            _timer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        }
    }

    private void WakeUp()
    {
        lock (_gate)
        {
            _wake?.Set();
        }
    }

    /// <summary>The timer's callback: ends the budget once spent, and otherwise sets the timer again for what is left.</summary>
    private void Expire()
    {
        if (TrySpend(out var remaining))
        {
            Cancel();
            return;
        }

        lock (_gate)
        {
            if (remaining > TimeSpan.Zero && !_disposed)
            {
                _timer?.Change(remaining, Timeout.InfiniteTimeSpan);
            }
        }
    }

    /// <summary>The waiting thread's own check: it ends a spent budget and leaves the timer alone.</summary>
    private void Spend()
    {
        if (TrySpend(out _))
        {
            Cancel();
        }
    }

    private bool TrySpend(out TimeSpan remaining)
    {
        lock (_gate)
        {
            remaining = TimeSpan.Zero;
            if (_stops > 0 || _ranOut || _disposed)
            {
                return false;
            }

            remaining = _left - _clock.GetElapsedTime(_since);
            if (remaining > TimeSpan.Zero)
            {
                return false;
            }

            _left = TimeSpan.Zero;
            _ranOut = true;
            return true;
        }
    }

    private void Cancel()
    {
        try
        {
            _source?.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // The caller has returned already.
        }
    }

    private void Sleep(ManualResetEventSlim wake, TimeSpan slice)
    {
        try
        {
            wake.Wait(slice, Token);
        }
        catch (OperationCanceledException) when (Token.IsCancellationRequested)
        {
            // The budget or the caller ended the call: the loop throws.
        }
    }

    /// <summary>A call the caller blocks on. Its result is read exactly once: by the caller, or by its end once the caller has left, which also observes a fault.</summary>
    private sealed class Blocked<TResult>(ConfiguredValueTaskAwaitable<TResult>.ConfiguredValueTaskAwaiter awaiter, SyncBudget budget)
    {
        private const int Waiting = 0;
        private const int Ended = 1;
        private const int Left = 2;
        private int _state;

        public bool HasEnded => Volatile.Read(ref _state) == Ended;

        // Runs on the thread that ends the call, so the end needs no pool thread to wake the caller.
        public void Watch() => awaiter.UnsafeOnCompleted(End);

        public TResult Result() => awaiter.GetResult();

        /// <summary>The caller gives up; false when the call has ended first, so the caller reads it after all.</summary>
        public bool TryLeave() => Interlocked.CompareExchange(ref _state, Left, Waiting) == Waiting;

        private void End()
        {
            if (Interlocked.CompareExchange(ref _state, Ended, Waiting) == Waiting)
            {
                budget.WakeUp();
                return;
            }

            try
            {
                _ = awaiter.GetResult();
            }
            catch (Exception)
            {
                // The caller has left: the fault is observed here, and nobody waits for it.
            }
        }
    }
}
