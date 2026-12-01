namespace UiPath.Caching.Migration;

/// <summary>The load a routed cache shares between the callers that miss one key: its own completion source, with the token of the caller that started it.</summary>
internal sealed class SharedLoad<TResult>(CancellationToken leaderToken) : TaskCompletionSource<TResult>(TaskCreationOptions.RunContinuationsAsynchronously)
{
    private int _generating;
    private SyncWaiters? _sync;

    public CancellationToken LeaderToken { get; } = leaderToken;

    /// <summary>Test seam: whether a blocking caller has joined, the only case that allocates the waiters' state.</summary>
    internal bool HasSyncWaiters => Volatile.Read(ref _sync) is not null;

    /// <summary>The load's generator starts: a blocking caller waiting on the load stops its budget until it ends.</summary>
    public void GeneratorStarted() => Mark(true);

    public void GeneratorEnded() => Mark(false);

    /// <summary>A blocking caller waits on the load; its budget stops while the load generates. An async caller has no budget.</summary>
    public void Join(SyncBudget? budget)
    {
        if (budget is null)
        {
            return;
        }

        var sync = Volatile.Read(ref _sync);
        if (sync is null)
        {
            // A full fence, as the leader's mark is: either the leader then sees the waiters, or this joiner sees the mark.
            var created = new SyncWaiters();
            sync = Interlocked.CompareExchange(ref _sync, created, null) ?? created;
        }

        lock (sync)
        {
            sync.Members.Add(budget);
            if (sync.Stopped)
            {
                budget.Stop();
            }

            ReconcileLocked(sync);
        }
    }

    public void Leave(SyncBudget? budget)
    {
        if (budget is null || Volatile.Read(ref _sync) is not { } sync)
        {
            return;
        }

        lock (sync)
        {
            if (sync.Members.Remove(budget) && sync.Stopped)
            {
                budget.Resume();
            }
        }
    }

    // A full fence between the mark and the read of the waiters, so a joiner that installs itself at the same time is never missed.
    // An async-only flight has no waiters' state: the read finds nothing.
    private void Mark(bool generating)
    {
        Interlocked.Exchange(ref _generating, generating ? 1 : 0);
        if (Volatile.Read(ref _sync) is { } sync)
        {
            lock (sync)
            {
                ReconcileLocked(sync);
            }
        }
    }

    private void ReconcileLocked(SyncWaiters sync)
    {
        var generating = Volatile.Read(ref _generating) == 1;
        if (generating == sync.Stopped)
        {
            return;
        }

        sync.Stopped = generating;
        foreach (var member in sync.Members.ToArray())
        {
            if (generating)
            {
                member.Stop();
            }
            else
            {
                member.Resume();
            }
        }
    }

    private sealed class SyncWaiters
    {
        public List<SyncBudget> Members { get; } = [];

        public bool Stopped { get; set; }
    }
}
