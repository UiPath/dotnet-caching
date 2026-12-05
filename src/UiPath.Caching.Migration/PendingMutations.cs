using System.Diagnostics.CodeAnalysis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>Keys of one cache whose last write has an unknown outcome: off the local tier until the late commit can no longer land, then evicted and announced again. One timer per key, and a key's retirement and replacement never interleave.</summary>
internal sealed class PendingMutations(RouterCore core, string cache, Func<string, ValueTask> announceRemoval, Action<string> detach)
{
    private static readonly TimeSpan MaxDelay = TimeSpan.FromDays(30);

    private readonly Lock _gate = new();
    private readonly Dictionary<string, Entry> _entries = new(StringComparer.Ordinal);
    private TaskCompletionSource? _empty;
    private int _announcing;

    public int Count
    {
        get
        {
            lock (_gate)
            {
                return _entries.Count;
            }
        }
    }

    /// <summary>Test seam: runs, and is awaited, just before a waiter looks at the key's current hold.</summary>
    internal Func<string, Task>? BeforeWaiterLooks { get; set; }

    /// <summary>Test seam: signals which retry hold the pending waiter will await.</summary>
    internal Action<Task>? AwaitingHold { get; set; }

    /// <param name="hold">A task that completes when the client has no retry of the key left: the final eviction waits for it, then for one more window, because a retry changes Redis until it ends.</param>
    public void Begin(string key, TimeSpan window, Task? hold = null, AdmittedUnit? admission = null)
    {
        var until = core.Clock.After(window);
        Entry entry;
        lock (_gate)
        {
            if (_entries.TryGetValue(key, out var existing))
            {
                existing.Until = existing.Until > until ? existing.Until : until;
                existing.Hold = hold ?? existing.Hold;
                existing.AddAdmission(admission);
                return;
            }

            entry = new Entry { Until = until, Window = window, Hold = hold };
            entry.AddAdmission(admission);
            _entries[key] = entry;
            core.Tier.BeginPending(new LocalKey(cache, key));
        }

        core.Run(ct => WaitAsync(key, entry, ct));
    }

    /// <summary>The keys still pending and the time each window ends.</summary>
    public IReadOnlyList<(string Key, DateTimeOffset Until)> Snapshot()
    {
        lock (_gate)
        {
            var now = core.Clock.GetUtcNow();
            return [.. _entries.Where(e => !e.Value.Done).Select(e => (e.Key, now + core.Clock.Until(e.Value.Until)))];
        }
    }

    /// <summary>Completes when no key is pending and every final announcement, with the retry it may have registered, is done.</summary>
    public Task WhenEmptyAsync()
    {
        lock (_gate)
        {
            if (_entries.Count == 0 && _announcing == 0)
            {
                return Task.CompletedTask;
            }

            _empty ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            return _empty.Task;
        }
    }

    /// <summary>The final eviction and announcement of every key still pending, once and best effort.</summary>
    public async Task FlushAsync()
    {
        string[] keys;
        lock (_gate)
        {
            keys = [.. _entries.Keys];
            foreach (var key in keys)
            {
                var entry = _entries[key];
                entry.Done = true;
                Retire(key, entry);
            }
        }

        foreach (var key in keys)
        {
            await AnnounceAsync(key).ConfigureAwait(false);
        }
    }

    internal static async Task ReleaseAdmissionAsync(AdmittedUnit admission, TimeProvider clock, long until)
    {
        using var held = admission;
        while (clock.Until(until) is { Ticks: > 0 } left)
        {
            await Task.Delay(left < MaxDelay ? left : MaxDelay, clock, CancellationToken.None).ConfigureAwait(false);
        }
    }

    /// <summary>Under the gate: evicts, detaches the key's loads, ends the pending protection and removes the entry, so no replacement and no load validated in between can write. Takes the key gates' lock inside the gate and never the other way round.</summary>
    private void Retire(string key, Entry entry)
    {
        if (entry.Admissions is { } admissions)
        {
            foreach (var admission in admissions)
            {
                // A forced shutdown flush evicts immediately, while the write keeps its settlement bound.
                ReleaseAdmissionAsync(admission, core.Clock, entry.Until).Forget();
            }
        }

        var local = new LocalKey(cache, key);
        core.Tier.Evict(local);
        detach(key);
        core.Tier.EndPending(local);
        _entries.Remove(key);
        _announcing++;
    }

    private async Task WaitAsync(string key, Entry entry, CancellationToken stopping)
    {
        while (true)
        {
            if (BeforeWaiterLooks is { } seam)
            {
                await seam(key).ConfigureAwait(false);
            }

            TimeSpan left;
            Task? awaited;
            lock (_gate)
            {
                if (entry.Done)
                {
                    return;
                }

                var holding = TryGetActiveHold(entry, out awaited);
                left = core.Clock.Until(entry.Until);
                if (!holding && left <= TimeSpan.Zero)
                {
                    entry.Done = true;
                    Retire(key, entry);
                    break;
                }
            }

            try
            {
                if (awaited is not null)
                {
                    // The retry of a trailing step is still under way: the key stays off the tier until it ends, and then for one window more.
                    AwaitingHold?.Invoke(awaited);
                    await awaited.WaitAsync(stopping).ConfigureAwait(false);
                    FinishHold(entry, awaited);
                    continue;
                }

                await Task.Delay(left < MaxDelay ? left : MaxDelay, core.Clock, stopping).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }

        await AnnounceAsync(key).ConfigureAwait(false);
    }

    // Called under the gate. Even an already completed retry extends the protection window.
    private bool TryGetActiveHold(Entry entry, [NotNullWhen(true)] out Task? hold)
    {
        hold = entry.Hold;
        if (hold is null)
        {
            return false;
        }

        if (!hold.IsCompleted)
        {
            return true;
        }

        entry.Hold = null;
        ExtendWindow(entry);
        hold = null;
        return false;
    }

    private void FinishHold(Entry entry, Task awaited)
    {
        lock (_gate)
        {
            // A concurrent write may have installed a different hold.
            if (ReferenceEquals(entry.Hold, awaited))
            {
                entry.Hold = null;
            }

            ExtendWindow(entry);
        }
    }

    private void ExtendWindow(Entry entry)
    {
        var until = core.Clock.After(entry.Window);
        if (entry.Until <= until)
        {
            entry.Until = until;
        }
    }

    private async Task AnnounceAsync(string key)
    {
        try
        {
            await announceRemoval(key).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // The announcement is best effort here; a failed one is already queued for retry by the caller of announceRemoval.
        }
        finally
        {
            lock (_gate)
            {
                _announcing--;
                if (_entries.Count == 0 && _announcing == 0)
                {
                    _empty?.TrySetResult();
                    _empty = null;
                }
            }
        }
    }

    private sealed class Entry
    {
        public long Until { get; set; }

        public TimeSpan Window { get; init; }

        public Task? Hold { get; set; }

        public bool Done { get; set; }

        public List<AdmittedUnit>? Admissions { get; private set; }

        public void AddAdmission(AdmittedUnit? admission)
        {
            if (admission is not null)
            {
                (Admissions ??= []).Add(admission);
            }
        }
    }
}
