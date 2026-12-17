namespace UiPath.Caching.Migration;

/// <summary>Merges the removals of one cache that wait for the same send into one entry, so a burst costs one entry and not one per key.</summary>
internal sealed class RemovalMerger(Func<IReadOnlyCollection<string>, ValueTask<bool>> publish)
{
    /// <summary>The property of a merged entry that names its keys. A node that does not know it clears the cache's local entries, which is always safe.</summary>
    internal const string KeysProperty = "_removedKeys_";

    internal const int MaxKeys = 128;
    internal const int MaxKeyChars = 16 * 1024;
    internal const int MaxWaitingEntries = 8;

    private static readonly Task<bool> FalseTask = Task.FromResult(false);

    private readonly Lock _gate = new();
    private readonly Queue<Entry> _full = new();
    private Entry? _open;
    private bool _draining;

    /// <summary>The keys that wait for a send, not counting the entry being sent.</summary>
    internal int Waiting
    {
        get
        {
            lock (_gate)
            {
                return _full.Sum(entry => entry.Keys.Count) + (_open?.Keys.Count ?? 0);
            }
        }
    }

    /// <summary>True when no drain runs: nothing waits and nothing is being sent.</summary>
    internal bool IsIdle
    {
        get
        {
            lock (_gate)
            {
                return !_draining;
            }
        }
    }

    /// <summary>True once the entry that carries the key was published. A key that is already waiting shares its entry.</summary>
    public Task<bool> PublishAsync(string key)
    {
        Entry entry;
        bool start;
        lock (_gate)
        {
            if (_open is null || !_open.TryAdd(key))
            {
                if (_open is not null)
                {
                    // Bounded: a topic that takes nothing must not grow a queue; the caller's retrier takes the key.
                    if (_full.Count >= MaxWaitingEntries)
                    {
                        return FalseTask;
                    }

                    _full.Enqueue(_open);
                }

                _open = new Entry(key);
            }

            entry = _open;
            start = !_draining;
            _draining = true;
        }

        if (start)
        {
            try
            {
                // Queued behind the work already waiting for a thread, so removals that completed together are all in before the first send.
                ThreadPool.UnsafeQueueUserWorkItem(static merger => _ = merger.DrainAsync(), this, preferLocal: false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                FailAll();
                return FalseTask;
            }
        }

        return entry.Published.Task;
    }

    private async Task DrainAsync()
    {
        try
        {
            while (true)
            {
                Entry entry;
                lock (_gate)
                {
                    if (!_full.TryDequeue(out entry!))
                    {
                        if (_open is null)
                        {
                            _draining = false;
                            return;
                        }

                        entry = _open;
                        _open = null;
                    }
                }

                var published = false;
                try
                {
                    published = await publish(entry.Keys).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    // Counts as not published; the caller's retrier takes the keys.
                }
                finally
                {
                    entry.Published.TrySetResult(published);
                }
            }
        }
        catch
        {
            // The drain must never leave callers waiting: whatever ended it, everything queued is answered and the next key starts a new drain.
            FailAll();
            throw;
        }
    }

    private void FailAll()
    {
        lock (_gate)
        {
            _open?.Published.TrySetResult(false);
            _open = null;
            foreach (var entry in _full)
            {
                entry.Published.TrySetResult(false);
            }

            _full.Clear();
            _draining = false;
        }
    }

    private sealed class Entry
    {
        private int _chars;

        public Entry(string key)
        {
            // The first key goes in whatever its length: the bounds only decide what joins it.
            Keys.Add(key);
            _chars = key.Length;
        }

        public HashSet<string> Keys { get; } = [with(StringComparer.Ordinal)];

        public TaskCompletionSource<bool> Published { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool TryAdd(string key)
        {
            if (Keys.Contains(key))
            {
                return true;
            }

            // Compared as a difference so that a first key of any length cannot overflow the sum.
            if (Keys.Count >= MaxKeys || key.Length > MaxKeyChars - _chars)
            {
                return false;
            }

            Keys.Add(key);
            _chars += key.Length;
            return true;
        }
    }
}
