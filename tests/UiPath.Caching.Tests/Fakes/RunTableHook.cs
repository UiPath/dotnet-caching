namespace UiPath.Caching.Tests.Fakes;

/// <summary>Lets a test start a load of its own at the moment a waiting caller looks its key up again, so the caller joins that load and never starts one.</summary>
internal sealed class RunTableHook
{
    private Action? _takeOver;
    private TaskCompletionSource? _joined;
    private int _lookups;
    private int _matches;

    /// <summary>The comparer to build the table with.</summary>
    public IEqualityComparer<TKey> Comparer<TKey>()
        where TKey : notnull => new HookedComparer<TKey>(this);

    /// <summary>Runs <paramref name="takeOver"/> at the second lookup from now: the first is the ended load leaving the table. The task completes once the caller has found the new load, after <paramref name="matches"/> key matches.</summary>
    public Task TakeOver(Action takeOver, int matches = 1)
    {
        _joined = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _matches = matches;
        _lookups = 2;
        Volatile.Write(ref _takeOver, takeOver);
        return _joined.Task;
    }

    private void Hashing()
    {
        if (Volatile.Read(ref _takeOver) is { } takeOver && Interlocked.Decrement(ref _lookups) == 0)
        {
            Volatile.Write(ref _takeOver, null);
            takeOver();
        }
    }

    private void Matched()
    {
        if (Volatile.Read(ref _takeOver) is null && Interlocked.Decrement(ref _matches) == 0)
        {
            _joined?.TrySetResult();
        }
    }

    private sealed class HookedComparer<TKey>(RunTableHook hook) : IEqualityComparer<TKey>
        where TKey : notnull
    {
        public bool Equals(TKey? x, TKey? y)
        {
            var same = EqualityComparer<TKey>.Default.Equals(x, y);
            if (same)
            {
                hook.Matched();
            }

            return same;
        }

        public int GetHashCode(TKey obj)
        {
            hook.Hashing();
            return obj.GetHashCode();
        }
    }
}
