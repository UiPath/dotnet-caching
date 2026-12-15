using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A pace that holds the first continuing page of each scan for a while on the test clock and counts the scans by their tokens.
// It also tells when a count is parked on the clock, so a row moves the clock only while no count runs on real time.
internal sealed class SlowScanStart(TimeProvider time, TimeSpan delay) : IScanPace
{
    private readonly Lock _sync = new();
    private readonly HashSet<CancellationToken> _seen = [];
    private int _parked;
    private TaskCompletionSource _changed = NewSignal();

    public int Scans
    {
        get
        {
            lock (_sync)
            {
                return _seen.Count;
            }
        }
    }

    public bool Parked => Volatile.Read(ref _parked) > 0;

    // Completes at the next park or release.
    public Task Changed
    {
        get
        {
            lock (_sync)
            {
                return _changed.Task;
            }
        }
    }

    public ValueTask WaitAsync(CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            if (!_seen.Add(cancellationToken))
            {
                return ValueTask.CompletedTask;
            }
        }

        return new ValueTask(HoldAsync(delay, cancellationToken));
    }

    // Parked from the call until the test clock fires the hold; the release is counted inside the clock's advance.
    public async Task HoldAsync(TimeSpan hold, CancellationToken cancellationToken)
    {
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var left = 0;
        Interlocked.Increment(ref _parked);
        Signal();
        using var timer = time.CreateTimer(_ => Leave(done.TrySetResult), null, hold, Timeout.InfiniteTimeSpan);
        using var registration = cancellationToken.Register(() => Leave(() => done.TrySetCanceled(cancellationToken)));
        await done.Task;

        void Leave(Func<bool> end)
        {
            if (Interlocked.Exchange(ref left, 1) == 0)
            {
                Interlocked.Decrement(ref _parked);
                Signal();
            }

            end();
        }
    }

    private static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private void Signal()
    {
        TaskCompletionSource fired;
        lock (_sync)
        {
            fired = _changed;
            _changed = NewSignal();
        }

        fired.TrySetResult();
    }
}
