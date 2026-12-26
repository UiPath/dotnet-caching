using System.Collections.Concurrent;

namespace UiPath.Caching.Migration;

/// <summary>The bounded set of <c>migration.move.retry</c>: a trailing step that failed is retried with backoff until it succeeds, its write's life has passed, or the node stops.</summary>
internal sealed class MoveRetrySet(TimeProvider clock, KeyMoveOptions options, Action<string> exhausted, bool background = true, Action<string>? dropped = null) : IDisposable
{
    private readonly Lock _gate = new();
    private readonly ConcurrentDictionary<Slot, Entry> _entries = new();
    private readonly Dictionary<string, KeyGroup> _groups = [with(StringComparer.Ordinal)];
    private readonly CancellationTokenSource _stop = new();
    private TaskCompletionSource? _idle;
    private Task? _loop;
    private TaskCompletionSource? _shutdown;
    private int _active;

    private enum Registration
    {
        Accepted,
        Stopped,
        Full,
    }

    public int Count => _entries.Count;

    /// <summary>The keys with an attempt that has not returned or been dropped.</summary>
    public IReadOnlyCollection<string> GetOutstandingKeys()
    {
        lock (_gate)
        {
            return [.. _groups.Keys];
        }
    }

    public bool IsPending(string key) => _entries.ContainsKey(new Slot(key, DeletesSource: false)) || _entries.ContainsKey(new Slot(key, DeletesSource: true));

    /// <summary>Completes when every attempt of the key has returned or been dropped, including one a newer write superseded while it ran; null when none is outstanding.</summary>
    public Task? SettledAsync(string key)
    {
        lock (_gate)
        {
            return _groups.TryGetValue(key, out var group) ? group.Done.Task : null;
        }
    }

    /// <summary>Adds a retry in place of the one that waits for the key. A delete of the older copy waits beside it, and no write ends it.</summary>
    public void Add(string key, DateTimeOffset giveUpAt, Func<CancellationToken, Task<bool>> attempt, WriteLease lease = default, bool deletesSource = false)
    {
        var entry = new Entry(new Slot(key, deletesSource), clock.After(giveUpAt - clock.GetUtcNow()), attempt, options.RetryInitial, clock.GetTimestamp() + Ticks(options.RetryInitial)) { Lease = lease };
        switch (Register(entry))
        {
            case Registration.Stopped:
                lease.Dispose();
                Drop(key);
                return;
            case Registration.Full:
                lease.Dispose();
                Exhaust(key);
                return;
        }
    }

    /// <summary>A newer write of the key on this node does every step again, so the old trailing step must not run after it; one already in flight runs to its end.</summary>
    public void Supersede(string key) => Remove(new Slot(key, DeletesSource: false));

    public void Clear()
    {
        foreach (var slot in _entries.Keys)
        {
            Remove(slot);
        }
    }

    /// <summary>One attempt for every entry that is due, or past its life; tests call it directly.</summary>
    public async Task RunDueAsync(bool all = false)
    {
        foreach (var entry in _entries.Values)
        {
            if (!TryBeginAttempt(entry, all, out var token))
            {
                continue;
            }

            var done = false;
            try
            {
                done = await entry.Attempt(token).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                done = false;
            }
            finally
            {
                Finish(entry, done);
            }
        }
    }

    /// <summary>No attempt is scheduled any more: what is waiting is dropped and counted as superseded, so the write stays Unknown, which is allowed. An attempt already running is not abandoned: its key settles when it returns.</summary>
    public void Stop() => _ = StopAsync();

    /// <summary>Stops scheduling retries and waits for in-flight attempts and cancellation callbacks before disposing the token source.</summary>
    public Task StopAsync()
    {
        if (!TryBeginStop(out var loop, out var attempts, out var shutdown))
        {
            return shutdown.Task;
        }

        var cancellation = _stop.CancelAsync();
        DropWaiting();
        _ = DisposeWhenDoneAsync(loop, attempts, cancellation, shutdown);
        return shutdown.Task;
    }

    public void Dispose() => Stop();

    private void Remove(Slot slot)
    {
        lock (_gate)
        {
            if (_entries.TryRemove(slot, out var entry))
            {
                Retire(entry);
            }
        }
    }

    private bool TryBeginStop(out Task loop, out Task attempts, out TaskCompletionSource shutdown)
    {
        lock (_gate)
        {
            loop = _loop ?? Task.CompletedTask;
            attempts = Task.CompletedTask;
            if (_shutdown is { } started)
            {
                shutdown = started;
                return false;
            }

            shutdown = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _shutdown = shutdown;
            if (_active > 0)
            {
                _idle ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                attempts = _idle.Task;
            }

            return true;
        }
    }

    private async Task DisposeWhenDoneAsync(Task loop, Task attempts, Task cancellation, TaskCompletionSource shutdown)
    {
        try
        {
            await Task.WhenAll(loop, attempts, cancellation).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // The loop was detached. Only a cancellation callback's failure belongs to the stop caller.
        }
        finally
        {
            _stop.Dispose();
            if (cancellation.Exception is { } failure)
            {
                shutdown.TrySetException(failure.InnerExceptions);
            }
            else
            {
                shutdown.TrySetResult();
            }
        }
    }

    private void DropWaiting()
    {
        foreach (var slot in _entries.Keys)
        {
            lock (_gate)
            {
                if (_entries.TryGetValue(slot, out var entry) && !entry.Active && _entries.TryRemove(slot, out _))
                {
                    Retire(entry);
                    Drop(entry.Key);
                }
            }
        }
    }

    private Registration Register(Entry entry)
    {
        // Reserve capacity and insert under the same lock.
        lock (_gate)
        {
            if (_shutdown is not null)
            {
                return Registration.Stopped;
            }

            _entries.TryGetValue(entry.Slot, out var replaced);
            if (replaced is null && _entries.Count >= options.RetryCapacity)
            {
                return Registration.Full;
            }

            _entries[entry.Slot] = entry;
            Enter(entry);
            if (replaced is not null)
            {
                Retire(replaced);
            }

            if (background && _loop is null or { IsCompleted: true })
            {
                var token = _stop.Token;
                _loop = Task.Run(() => LoopAsync(token), CancellationToken.None);
            }

            return Registration.Accepted;
        }
    }

    private bool TryBeginAttempt(Entry entry, bool all, out CancellationToken token)
    {
        token = default;
        if (clock.GetTimestamp() >= entry.GiveUpAt)
        {
            Expire(entry);
            return false;
        }

        if (!all && clock.GetTimestamp() < entry.Due)
        {
            return false;
        }

        lock (_gate)
        {
            if (_shutdown is not null || entry.Removed || entry.Active)
            {
                return false;
            }

            token = _stop.Token;
            entry.Active = true;
            _active++;
            return true;
        }
    }

    private void Expire(Entry entry)
    {
        lock (_gate)
        {
            if (!entry.Active && _entries.TryRemove(new KeyValuePair<Slot, Entry>(entry.Slot, entry)))
            {
                Retire(entry);
                Exhaust(entry.Key);
            }
        }
    }

    // Under the gate: the entry is out of the set; its key stops waiting for it now, or when its running attempt returns.
    private void Retire(Entry entry)
    {
        entry.Removed = true;
        if (!entry.Active)
        {
            Leave(entry);
        }
    }

    private void Enter(Entry entry)
    {
        if (!_groups.TryGetValue(entry.Key, out var group))
        {
            group = new KeyGroup();
            _groups[entry.Key] = group;
        }

        group.Outstanding++;
        entry.Group = group;
    }

    private void Leave(Entry entry)
    {
        if (entry.Group is not { } group)
        {
            return;
        }

        entry.Group = null;
        entry.Lease.Dispose();
        if (--group.Outstanding == 0)
        {
            group.Done.TrySetResult();
            if (_groups.TryGetValue(entry.Key, out var held) && ReferenceEquals(held, group))
            {
                _groups.Remove(entry.Key);
            }
        }
    }

    private void Finish(Entry entry, bool done)
    {
        lock (_gate)
        {
            entry.Active = false;
            _active--;
            if (done || _shutdown is not null || entry.Removed)
            {
                _entries.TryRemove(new KeyValuePair<Slot, Entry>(entry.Slot, entry));
                entry.Removed = true;
                Leave(entry);
                if (!done && _shutdown is not null)
                {
                    Drop(entry.Key);
                }
            }
            else
            {
                entry.Backoff = TimeSpan.FromTicks(Math.Min(entry.Backoff.Ticks * 2, options.RetryMax.Ticks));
                entry.Due = clock.GetTimestamp() + Ticks(entry.Backoff);
            }

            if (_active == 0)
            {
                _idle?.TrySetResult();
                _idle = null;
            }
        }
    }

    private long Ticks(TimeSpan span) => (long)(span.TotalSeconds * clock.TimestampFrequency);

    private void Drop(string key)
    {
        try
        {
            dropped?.Invoke(key);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            _ = ex;
        }
    }

    // The callback belongs to the app: its failure is swallowed so it cannot end the loop.
    private void Exhaust(string key)
    {
        try
        {
            exhausted(key);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            _ = ex;
        }
    }

    private async Task LoopAsync(CancellationToken token)
    {
        try
        {
            while (!token.IsCancellationRequested)
            {
                await Task.Delay(options.RetryInitial, clock, token).ConfigureAwait(false);
                try
                {
                    await RunDueAsync().ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException && ex is not OutOfMemoryException)
                {
                    // Whatever one pass threw, the next one runs.
                    _ = ex;
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Stopped: what is left is the residue of a given-up step.
        }
    }

    /// <summary>What waits: the later steps of a write of the key, or the delete of its older copy.</summary>
    private readonly record struct Slot(string Key, bool DeletesSource);

    private sealed class KeyGroup
    {
        public int Outstanding { get; set; }

        public TaskCompletionSource Done { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class Entry(Slot slot, long giveUpAt, Func<CancellationToken, Task<bool>> attempt, TimeSpan backoff, long due)
    {
        public Slot Slot { get; } = slot;

        public string Key => Slot.Key;

        public KeyGroup? Group { get; set; }

        public WriteLease Lease { get; init; }

        public long GiveUpAt { get; } = giveUpAt;

        public Func<CancellationToken, Task<bool>> Attempt { get; } = attempt;

        public TimeSpan Backoff { get; set; } = backoff;

        public long Due { get; set; } = due;

        public bool Active { get; set; }

        public bool Removed { get; set; }
    }
}
