namespace UiPath.Caching.Migration;

/// <summary>
/// Merges the removals of one cache that arrive while a send is in flight into one entry, so a burst costs the first key and then one entry per round, not one per key.
/// A removal that finds nothing in flight is sent at once, on its caller, as it always was.
/// </summary>
internal sealed class RemovalMerger(
    Func<string, ValueTask<bool>> publishOne,
    Func<IReadOnlyCollection<string>, ValueTask<bool>> publishMany,
    Func<ValueTask<bool>, ValueTask<bool>>? bound = null)
{
    /// <summary>The property of a merged entry that names its keys. A node that does not know it clears the cache's local entries, which is always safe.</summary>
    internal const string KeysProperty = "_removedKeys_";

    internal const int MaxKeys = 128;
    internal const int MaxKeyChars = 16 * 1024;
    internal const int MaxWaitingEntries = 8;

    private readonly Lock _gate = new();
    private readonly Queue<Entry> _full = new();
    private Entry? _open;
    private bool _sending;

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

    /// <summary>True when no send is in flight and nothing waits.</summary>
    internal bool IsIdle
    {
        get
        {
            lock (_gate)
            {
                return !_sending;
            }
        }
    }

    /// <summary>
    /// True once the entry that carries the key was published. With nothing in flight the key is published here and now, and the caller gets that result.
    /// Otherwise it waits for the entries ahead of it, and a key that already waits shares its entry; a key whose entry is being sent is a new removal.
    /// A waiting caller is bounded by the <c>bound</c> the merger was given.
    /// </summary>
    public ValueTask<bool> PublishAsync(string key)
    {
        Entry? entry = null;
        bool first;
        lock (_gate)
        {
            first = !_sending;
            if (first)
            {
                _sending = true;
            }
            else if ((entry = Queue(key)) is null)
            {
                // Bounded: a topic that takes nothing must not grow a queue; the caller's retrier takes the key.
                return new ValueTask<bool>(false);
            }
        }

        if (first)
        {
            return SendFirst(key);
        }

        var waiting = new ValueTask<bool>(entry!.Published.Task);
        return bound is null ? waiting : bound(waiting);
    }

    /// <summary>The entry the key waits in, joined if it already waits in any; null when the waiting entries are full. Called under the gate.</summary>
    private Entry? Queue(string key)
    {
        foreach (var full in _full)
        {
            if (full.Keys.Contains(key))
            {
                return full;
            }
        }

        if (_open is not null)
        {
            if (_open.TryAdd(key))
            {
                return _open;
            }

            if (_full.Count >= MaxWaitingEntries)
            {
                return null;
            }

            _full.Enqueue(_open);
        }

        return _open = new Entry(key);
    }

    private ValueTask<bool> SendFirst(string key)
    {
        try
        {
            ValueTask<bool> send;
            try
            {
                send = publishOne(key);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Counts as not published; the caller's retrier takes the key.
                send = new ValueTask<bool>(false);
            }

            if (!send.IsCompletedSuccessfully)
            {
                return AwaitFirstAsync(send);
            }

            var published = send.Result;
            SendWaiting();
            return new ValueTask<bool>(published);
        }
        catch
        {
            // The flow must never leave callers waiting: whatever ended it, everything queued is answered and the next key starts again.
            FailAll();
            throw;
        }
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<bool> AwaitFirstAsync(ValueTask<bool> send)
    {
        try
        {
            var published = false;
            try
            {
                published = await send.ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Counts as not published; the caller's retrier takes the key.
            }

            SendWaiting();
            return published;
        }
        catch
        {
            FailAll();
            throw;
        }
    }

    /// <summary>
    /// Starts the send of the entry that waits next, and the next after it while each ends at once, then returns: an entry that is still in flight carries
    /// on from its own end, and with none left the merger goes idle. The caller never waits for the send of another caller's entry.
    /// </summary>
    private void SendWaiting()
    {
        while (true)
        {
            Entry entry;
            lock (_gate)
            {
                // The full entries first, so removals are sent in the order they arrived.
                if (!_full.TryDequeue(out entry!))
                {
                    if (_open is null)
                    {
                        _sending = false;
                        return;
                    }

                    entry = _open;
                    _open = null;
                }
            }

            ValueTask<bool> send;
            try
            {
                send = entry.Keys.Count == 1 ? publishOne(entry.FirstKey) : publishMany(entry.Keys);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Counts as not published; the callers' retriers take the keys.
                send = new ValueTask<bool>(false);
            }
            catch
            {
                entry.Published.TrySetResult(false);
                throw;
            }

            if (!send.IsCompletedSuccessfully)
            {
                send.AsTask().ContinueWith(
                    static (sent, state) =>
                    {
                        var (merger, waiting) = ((RemovalMerger, Entry))state!;
                        merger.Resume(waiting, sent);
                    },
                    (this, entry),
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
                return;
            }

            entry.Published.TrySetResult(send.Result);
        }
    }

    /// <summary>The end of an entry's send, on whichever thread ended it: its callers are answered and the flow goes on with the entries that wait.</summary>
    private void Resume(Entry entry, Task<bool> sent)
    {
        try
        {
            if (sent.Exception?.InnerExceptions.Any(ex => ex is OutOfMemoryException) == true)
            {
                entry.Published.TrySetResult(false);
                FailAll();
                return;
            }

            // A send that failed counts as not published; the callers' retriers take the keys.
            entry.Published.TrySetResult(sent.IsCompletedSuccessfully && sent.Result);
            SendWaiting();
        }
        catch
        {
            // No caller is left to take it: everything queued is answered and the next key starts again.
            FailAll();
        }
    }

    private void FailAll()
    {
        Entry[] waiting;
        lock (_gate)
        {
            waiting = _open is null ? [.. _full] : [.. _full, _open];
            _open = null;
            _full.Clear();
            _sending = false;
        }

        foreach (var entry in waiting)
        {
            entry.Published.TrySetResult(false);
        }
    }

    private sealed class Entry
    {
        private int _chars;

        public Entry(string key)
        {
            // The first key goes in whatever its length: the bounds only decide what joins it.
            FirstKey = key;
            Keys.Add(key);
            _chars = key.Length;
        }

        public string FirstKey { get; }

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
