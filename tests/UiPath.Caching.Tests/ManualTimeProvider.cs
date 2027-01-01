using System.Threading.Channels;

namespace UiPath.Caching.Tests;

/// <summary>A <see cref="TimeProvider"/> that moves only when a test advances it, firing the timers that fall due.</summary>
public sealed partial class ManualTimeProvider(DateTimeOffset start, Action<TimeSpan>? timerCreated = null) : TimeProvider
{
    private const string ReadsSpent = "The clock was read more often than the test allows: a loop spins on it while time stands still.";

    /// <summary>The longest a test waits for a timer, so a regression fails instead of hanging.</summary>
    private static readonly TimeSpan WaitBound = TimeSpan.FromSeconds(30);

    private readonly Lock _gate = new();
    private readonly List<ManualTimer> _timers = [];
    private readonly Fakes.TestSignal _timerCreated = new();
    private readonly List<(int Count, TaskCompletionSource Done)> _timerWaiters = [];
    private readonly List<(Func<bool> Condition, TaskCompletionSource Done)> _conditions = [];
    private readonly Channel<TimeSpan> _scheduled = Channel.CreateUnbounded<TimeSpan>();
    private TimeSpan _elapsed;
    private TimeSpan _wallJump;
    private int _created;
    private Action? _afterNextRead;
    private Action? _beforeNextRead;
    private Action? _beforeNextTimestamp;
    private int _limited;
    private int _readsLeft;
    private TaskCompletionSource _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public ManualTimeProvider() : this(DateTimeOffset.UnixEpoch) { }

    public event Action? TimerScheduled;

    public event Action? TimersChanged;

    /// <summary>Raised in the flow that creates a timer, with the timer and its due time.</summary>
    public event Action<ITimer, TimeSpan>? TimerCreated;

    public override long TimestampFrequency => TimeSpan.TicksPerSecond;

    /// <summary>How many timers were ever created, so a test can tell a new timer from one that already existed.</summary>
    public int TimersCreated => Volatile.Read(ref _created);

    /// <summary>How many timers are waiting to fire.</summary>
    public int TimerCount
    {
        get
        {
            lock (_gate)
            {
                return _timers.Count;
            }
        }
    }

    /// <summary>Whether a timer is waiting to fire.</summary>
    public bool HasTimers
    {
        get
        {
            lock (_gate)
            {
                return _timers.Count > 0;
            }
        }
    }

    public TimeSpan NextTimerDueIn
    {
        get
        {
            lock (_gate)
            {
                return _timers.Min(timer => timer.Due) - _elapsed;
            }
        }
    }

    public async Task WaitForTimerAsync(CancellationToken token)
    {
        var scheduled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        void OnTimerScheduled() => scheduled.TrySetResult();
        TimerScheduled += OnTimerScheduled;
        try
        {
            if (!HasTimers)
            {
                await scheduled.Task.WaitAsync(WaitBound, token);
            }
        }
        finally
        {
            TimerScheduled -= OnTimerScheduled;
        }
    }

    public override DateTimeOffset GetUtcNow()
    {
        Interlocked.Exchange(ref _beforeNextRead, null)?.Invoke();
        DateTimeOffset now;
        lock (_gate)
        {
            now = start + _elapsed + _wallJump;
        }

        Interlocked.Exchange(ref _afterNextRead, null)?.Invoke();
        return now;
    }

    /// <summary>Runs <paramref name="action"/> once, right after the next read of the wall clock, which still returns the time before it.</summary>
    public void AfterNextRead(Action action) => Volatile.Write(ref _afterNextRead, action);

    /// <summary>Runs <paramref name="action"/> once, right before the next read of the wall clock, which returns the time after it.</summary>
    public void BeforeNextRead(Action action) => Volatile.Write(ref _beforeNextRead, action);

    /// <summary>Runs <paramref name="action"/> once, right before the next timestamp is taken.</summary>
    public void BeforeNextTimestamp(Action action) => Volatile.Write(ref _beforeNextTimestamp, action);

    /// <summary>Moves the wall clock alone, as a clock correction does; timestamps and timers stay where they are.</summary>
    public void JumpWall(TimeSpan by)
    {
        lock (_gate)
        {
            _wallJump += by;
        }
    }

    /// <summary>Moves the UTC clock alone, forward or back; the timestamp stays and no timer fires. <see cref="Advance"/> moves both.</summary>
    public void StepUtc(TimeSpan by) => JumpWall(by);

    /// <summary>Fails each timestamp read past <paramref name="reads"/> until the returned scope ends, so a loop that spins on the clock fails instead of running on.</summary>
    public IDisposable LimitTimestampReads(int reads)
    {
        Volatile.Write(ref _readsLeft, reads);
        Volatile.Write(ref _limited, 1);
        return new ReadLimit(this);
    }

    public override long GetTimestamp()
    {
        if (Volatile.Read(ref _limited) == 1 && Interlocked.Decrement(ref _readsLeft) < 0)
        {
            throw new InvalidOperationException(ReadsSpent);
        }

        Interlocked.Exchange(ref _beforeNextTimestamp, null)?.Invoke();
        lock (_gate)
        {
            return _elapsed.Ticks;
        }
    }

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var timer = new ManualTimer(this, callback, state);
        lock (_gate)
        {
            // Counted before it is armed: arming wakes a waiter for a timer, which then reads the count without the lock.
            Interlocked.Increment(ref _created);
            timer.Schedule(dueTime, period);
        }

        TimersChanged?.Invoke();
        _scheduled.Writer.TryWrite(dueTime);
        timerCreated?.Invoke(dueTime);
        TimerCreated?.Invoke(timer, dueTime);
        Armed();
        return timer;
    }

    /// <summary>The due time of the next timer created, in creation order.</summary>
    public ValueTask<TimeSpan> NextTimerAsync(CancellationToken token) => _scheduled.Reader.ReadAsync(token);

    /// <summary>Waits until more than <paramref name="count"/> timers were ever created.</summary>
    public Task WhenTimersCreatedAsync(int count) =>
        _timerCreated.UntilAsync(() => TimersCreated > count, TestContext.Current.CancellationToken).WaitAsync(WaitBound, TestContext.Current.CancellationToken);

    public Task WhenTimerScheduledAsync() =>
        _timerCreated.UntilAsync(() => HasTimers, TestContext.Current.CancellationToken).WaitAsync(WaitBound, TestContext.Current.CancellationToken);

    public bool HasTimerDueIn(TimeSpan remaining)
    {
        lock (_gate)
        {
            return _timers.Any(timer => timer.Due - _elapsed == remaining);
        }
    }

    public bool HasTimerDueBetween(TimeSpan least, TimeSpan most)
    {
        lock (_gate)
        {
            return _timers.Any(timer => timer.Due - _elapsed >= least && timer.Due - _elapsed <= most);
        }
    }

    /// <summary>How many timers fire exactly <paramref name="remaining"/> from now.</summary>
    public int TimersDueIn(TimeSpan remaining)
    {
        lock (_gate)
        {
            return _timers.Count(timer => timer.Due - _elapsed == remaining);
        }
    }

    /// <summary>How many timers that repeat every <paramref name="period"/> are still waiting to fire; a disposed timer is not.</summary>
    public int PeriodicTimerCount(TimeSpan period)
    {
        lock (_gate)
        {
            return _timers.Count(timer => timer.Period == period);
        }
    }

    /// <summary>How long until <paramref name="timer"/>, one of this clock's timers, fires; null when it is not armed.</summary>
    public TimeSpan? DueIn(ITimer timer)
    {
        lock (_gate)
        {
            return timer is ManualTimer { Due: var due } && due != TimeSpan.MaxValue ? due - _elapsed : null;
        }
    }

    public Task WhenTimerAsync(Func<bool> condition)
    {
        lock (_gate)
        {
            if (condition())
            {
                return Task.CompletedTask;
            }
            var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _conditions.Add((condition, done));
            return done.Task.WaitAsync(WaitBound, TestContext.Current.CancellationToken);
        }
    }

    public Task WaitForTimersAsync(int count)
    {
        lock (_gate)
        {
            if (_created >= count)
            {
                return Task.CompletedTask;
            }

            var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _timerWaiters.Add((count, done));
            return done.Task.WaitAsync(WaitBound, TestContext.Current.CancellationToken);
        }
    }

    public async Task WaitForTimersAsync(Func<bool> condition)
    {
        while (true)
        {
            Task changed;
            lock (_gate)
            {
                if (condition())
                {
                    return;
                }

                changed = _changed.Task;
            }

            await changed.WaitAsync(WaitBound, TestContext.Current.CancellationToken);
        }
    }

    /// <summary>Advances to the earliest pending timer; <c>false</c> when none is pending.</summary>
    public bool TryAdvanceToNextTimer()
    {
        TimeSpan by;
        lock (_gate)
        {
            if (_timers.Count == 0)
            {
                return false;
            }

            by = _timers.Min(timer => timer.Due) - _elapsed;
        }

        Advance(by);
        return true;
    }

    public void Advance(TimeSpan by)
    {
        ManualTimer[] due;
        lock (_gate)
        {
            _elapsed += by;
            due = [.. _timers.Where(t => t.Due <= _elapsed)];
            foreach (var timer in due)
            {
                timer.Fired(_elapsed);
            }
        }

        TimersChanged?.Invoke();
        foreach (var timer in due)
        {
            timer.Run();
        }
    }

    // The library tests wake their operation signals here; the router tests link this clock without them.
    static partial void OnArmed();

    private void Armed()
    {
        TimerScheduled?.Invoke();
        _timerCreated.Pulse();
        OnArmed();
    }

    private void WakeWaiters()
    {
        for (var i = _conditions.Count - 1; i >= 0; i--)
        {
            if (_conditions[i].Condition())
            {
                _conditions[i].Done.TrySetResult();
                _conditions.RemoveAt(i);
            }
        }
        for (var i = _timerWaiters.Count - 1; i >= 0; i--)
        {
            if (_timerWaiters[i].Count <= _created)
            {
                _timerWaiters[i].Done.TrySetResult();
                _timerWaiters.RemoveAt(i);
            }
        }
    }

    private void Changed()
    {
        WakeWaiters();
        var previous = _changed;
        _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        previous.TrySetResult();
    }

    private sealed class ManualTimer(ManualTimeProvider owner, TimerCallback callback, object? state) : ITimer
    {
        public TimeSpan Due { get; private set; } = TimeSpan.MaxValue;

        public TimeSpan Period { get; private set; }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            Schedule(dueTime, period);
            owner.TimersChanged?.Invoke();
            if (dueTime != Timeout.InfiniteTimeSpan)
            {
                owner.Armed();
            }
            return true;
        }

        /// <summary>Arms the timer under the provider's lock and wakes the waiters that check state, not creation.</summary>
        public void Schedule(TimeSpan dueTime, TimeSpan period)
        {
            lock (owner._gate)
            {
                owner._timers.Remove(this);
                Period = period;
                if (dueTime == Timeout.InfiniteTimeSpan)
                {
                    Due = TimeSpan.MaxValue;
                }
                else
                {
                    Due = owner._elapsed + dueTime;
                    owner._timers.Add(this);
                }

                owner.Changed();
            }
        }

        /// <summary>Under the provider's lock: reschedules a periodic timer, retires a one-shot one.</summary>
        public void Fired(TimeSpan now)
        {
            owner._timers.Remove(this);
            if (Period > TimeSpan.Zero)
            {
                Due = now + Period;
                owner._timers.Add(this);
            }
            else
            {
                Due = TimeSpan.MaxValue;
            }
        }

        public void Run() => callback(state);

        public void Dispose()
        {
            lock (owner._gate)
            {
                owner._timers.Remove(this);
                Due = TimeSpan.MaxValue;
                owner.Changed();
            }

            owner.TimersChanged?.Invoke();
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class ReadLimit(ManualTimeProvider clock) : IDisposable
    {
        public void Dispose() => Volatile.Write(ref clock._limited, 0);
    }
}
