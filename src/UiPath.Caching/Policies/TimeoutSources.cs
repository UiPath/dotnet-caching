namespace UiPath.Caching.Policies;

/// <summary>The cancellation sources of the attempts, reused so a call that ends in time allocates none.</summary>
internal sealed class TimeoutSources(TimeProvider clock)
{
    /// <summary>The longest due time a timer takes.</summary>
    private static readonly TimeSpan MaxDue = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    // A source keeps the clock it was made with, so only those of the system clock are shared.
    private static readonly Redis.AttemptPool<CancellationTokenSource> Shared = new();

    [ThreadStatic]
    private static CancellationTokenSource? ThreadSlot;

    private readonly bool _pooled = clock == TimeProvider.System;

    /// <summary>A source with no timer running.</summary>
    public CancellationTokenSource Rent() =>
        _pooled ? RentShared() : new CancellationTokenSource(Timeout.InfiniteTimeSpan, clock);

    /// <summary>Cancels <paramref name="source"/> once <paramref name="timeout"/> has passed since <paramref name="start"/>, at once when it already has.</summary>
    public void Arm(CancellationTokenSource source, TimeSpan timeout, long start)
    {
        var due = timeout - clock.GetElapsedTime(start);
        if (due <= TimeSpan.Zero)
        {
            source.Cancel();
            return;
        }

#pragma warning disable RS0030 // The source runs on the clock it was made with, here the injected one.
        source.CancelAfter(due < MaxDue ? due : MaxDue);
#pragma warning restore RS0030
    }

    /// <summary>Takes back the source of an attempt whose callback has ended or was abandoned; nothing else may still cancel it.</summary>
    public void Return(CancellationTokenSource source)
    {
        // An abandoned callback still holds the token of a cancelled source, whose own cancellation released the timer.
        if (source.IsCancellationRequested)
        {
            return;
        }

        // False when the timer may still fire, so such a source is never handed out again.
        if (!_pooled || !source.TryReset())
        {
            source.Dispose();
            return;
        }

        ReturnShared(source);
    }

    private static CancellationTokenSource RentShared()
    {
        var local = ThreadSlot;
        if (local is null)
        {
            return Shared.Rent();
        }

        ThreadSlot = null;
        return local;
    }

    private static void ReturnShared(CancellationTokenSource source)
    {
        if (ThreadSlot is null)
        {
            ThreadSlot = source;
        }
        else
        {
            Shared.Return(source);
        }
    }
}
