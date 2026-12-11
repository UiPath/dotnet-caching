namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>A <see cref="TimeProvider"/> that moves only when a test advances it, firing the timers that fall due.</summary>
internal sealed class ManualTimeProvider(DateTimeOffset start, Action<TimeSpan>? timerCreated = null) : TimeProvider
{
    private const string ReadsSpent = "The clock was read more often than the test allows: a loop spins on it while time stands still.";

    private readonly object _gate = new();
    private readonly List<ManualTimer> _timers = [];
    private readonly global::System.Threading.Channels.Channel<TimeSpan> _scheduled = global::System.Threading.Channels.Channel.CreateUnbounded<TimeSpan>();
    private TimeSpan _elapsed;
    private TimeSpan _wallJump;
    private Action? _afterNextRead;
    private int _limited;
    private int _readsLeft;

    public event Action? TimersChanged;

    public override long TimestampFrequency => TimeSpan.TicksPerSecond;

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

    /// <summary>Whether a timer is due after the given delay relative to now.</summary>
    public bool HasTimerDueIn(TimeSpan delay)
    {
        lock (_gate)
        {
            return _timers.Exists(timer => timer.Due == _elapsed + delay);
        }
    }

    /// <summary>How many timers that repeat every <paramref name="period"/> are still waiting to fire; a disposed timer is not.</summary>
    public int PeriodicTimerCount(TimeSpan period)
    {
        lock (_gate)
        {
            return _timers.Count(t => t.Period == period);
        }
    }

    public override DateTimeOffset GetUtcNow()
    {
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

    /// <summary>Moves the wall clock alone, as a clock correction does; timestamps and timers stay where they are.</summary>
    public void JumpWall(TimeSpan by)
    {
        lock (_gate)
        {
            _wallJump += by;
        }
    }

    /// <summary>Moves the UTC clock alone, forward or back: the timestamp stays and no timer fires.</summary>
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

        lock (_gate)
        {
            return _elapsed.Ticks;
        }
    }

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var timer = new ManualTimer(this, callback, state);
        timer.Change(dueTime, period);
        _scheduled.Writer.TryWrite(dueTime);
        timerCreated?.Invoke(dueTime);
        return timer;
    }

    public ValueTask<TimeSpan> NextTimerAsync(CancellationToken token) => _scheduled.Reader.ReadAsync(token);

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

    private sealed class ManualTimer(ManualTimeProvider owner, TimerCallback callback, object? state) : ITimer
    {
        private TimeSpan _period;

        public TimeSpan Due { get; private set; } = TimeSpan.MaxValue;

        public TimeSpan Period => _period;

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            lock (owner._gate)
            {
                owner._timers.Remove(this);
                _period = period;
                if (dueTime == Timeout.InfiniteTimeSpan)
                {
                    Due = TimeSpan.MaxValue;
                }
                else
                {
                    Due = owner._elapsed + dueTime;
                    owner._timers.Add(this);
                }
            }

            owner.TimersChanged?.Invoke();
            return true;
        }

        /// <summary>Under the provider's lock: reschedules a periodic timer, retires a one-shot one.</summary>
        public void Fired(TimeSpan now)
        {
            owner._timers.Remove(this);
            if (_period > TimeSpan.Zero)
            {
                Due = now + _period;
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
