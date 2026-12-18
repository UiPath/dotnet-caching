namespace UiPath.Caching.Migration;

/// <summary>
/// Merges the removals of one cache that arrive while a send is in flight into one entry, so a burst costs the first key and then one entry per round, not one per key.
/// A removal that finds nothing in flight is sent at once, on its caller, as it always was.
/// </summary>
internal sealed class RemovalMerger(
    Func<string, ValueTask<bool>> publishOne,
    Func<IReadOnlyCollection<string>, ValueTask<bool>> publishMany,
    Func<ValueTask<bool>, ValueTask<bool>>? bound = null,
    CancellationToken stop = default)
{
    /// <summary>The property of a merged entry that names its keys. A node that does not know it clears the cache's local entries, which is always safe.</summary>
    internal const string KeysProperty = "_removedKeys_";

    internal const int MaxKeys = 128;
    internal const int MaxKeyChars = 16 * 1024;
    internal const int MaxWaitingEntries = 8;

    /// <summary>The sends one caller starts in a row while each ends at once: all that can wait at one time. Past it the flow goes on from the thread pool.</summary>
    internal const int MaxInlineSends = MaxWaitingEntries + 1;

    private readonly Lock _gate = new();
    private readonly List<Entry> _full = [];
    private Entry? _open;
    private bool _sending;
    private TaskCompletionSource? _idle;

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
    /// A waiting caller is bounded by the <c>bound</c> the merger was given. A key that finds the waiting entries full is published alone, here and now.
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
            else
            {
                entry = Queue(key);
            }
        }

        if (first)
        {
            return SendFirst(key);
        }

        if (entry is null)
        {
            // Bounded: a topic that takes nothing must not grow a queue. The key is never dropped, since not every caller retries: it goes out alone, as it would with no merger.
            return SendAlone(key);
        }

        var waiting = new ValueTask<bool>(entry.Published.Task);
        return bound is null ? waiting : bound(waiting);
    }

    /// <summary>
    /// Completes once no send is in flight and nothing waits. The router's stop waits for it when no caller can add a removal any more,
    /// so no send of the merger is under way when the topics are released.
    /// </summary>
    internal Task IdleAsync()
    {
        lock (_gate)
        {
            return _sending ? (_idle ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task : Task.CompletedTask;
        }
    }

    private ValueTask<bool> SendAlone(string key)
    {
        try
        {
            return publishOne(key);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Counts as not published; the caller's retrier takes the key.
            return new ValueTask<bool>(false);
        }
    }

    /// <summary>The entry the key waits in, joined if it already waits in any; null when the waiting entries are full. Called under the gate.</summary>
    private Entry? Queue(string key)
    {
        for (var i = 0; i < _full.Count; i++)
        {
            if (_full[i].Keys.Contains(key))
            {
                return _full[i];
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

            _full.Add(_open);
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
    /// Callers that keep adding entries while each send ends at once cannot hold this one: after <see cref="MaxInlineSends"/> sends the flow goes on from the thread pool.
    /// An entry is sent even when its callers gave up at their bound, as a publish that outlived its caller's bound always was. The router's drain waits for the callers, not for these sends.
    /// Once <c>stop</c> is cancelled no waiting entry is sent any more, so nothing reaches a topic the router is releasing.
    /// </summary>
    private void SendWaiting()
    {
        for (var inline = 0; inline < MaxInlineSends; inline++)
        {
            if (TakeNext() is not { } entry || !Send(entry))
            {
                return;
            }
        }

        lock (_gate)
        {
            if (_full.Count == 0 && _open is null)
            {
                GoIdle();
                return;
            }
        }

        ThreadPool.UnsafeQueueUserWorkItem(static merger => merger.Continue(), this, preferLocal: false);
    }

    /// <summary>Starts the entry's send. True when it ended at once and its callers are answered; false when it is in flight, and it carries on from its own end.</summary>
    private bool Send(Entry entry)
    {
        // The router has ended its calls and answers every caller that still waits; its topics are released next, and a send now would open one again.
        if (stop.IsCancellationRequested)
        {
            entry.Published.TrySetResult(false);
            return true;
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

        if (send.IsCompletedSuccessfully)
        {
            entry.Published.TrySetResult(send.Result);
            return true;
        }

        // Attached through the awaiter and not as a task continuation. A send that ends while this is attached then resumes from the thread pool
        // and never inline here, so the sends one caller starts stay within their limit.
        var sent = send.ConfigureAwait(false).GetAwaiter();
        sent.UnsafeOnCompleted(() => Resume(entry, sent));
        return false;
    }

    /// <summary>The end of an entry's send, on whichever thread ended it: its callers are answered and the flow goes on with the entries that wait.</summary>
    private void Resume(Entry entry, ConfiguredValueTaskAwaitable<bool>.ConfiguredValueTaskAwaiter sent)
    {
        try
        {
            bool published;
            try
            {
                published = sent.GetResult();
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // A send that failed counts as not published; the callers' retriers take the keys.
                published = false;
            }

            entry.Published.TrySetResult(published);
            SendWaiting();
        }
        catch
        {
            // No caller is left to take it: everything queued is answered and the next key starts again.
            entry.Published.TrySetResult(false);
            FailAll();
        }
    }

    /// <summary>The entry that waited longest: the full entries first, so removals are sent in the order they arrived. With none waiting the merger goes idle and the answer is null.</summary>
    private Entry? TakeNext()
    {
        lock (_gate)
        {
            Entry? entry;
            if (_full.Count > 0)
            {
                entry = _full[0];
                _full.RemoveAt(0);
            }
            else if ((entry = _open) is null)
            {
                GoIdle();
            }
            else
            {
                _open = null;
            }

            return entry;
        }
    }

    /// <summary>The flow, taken up on the thread pool after a caller started its share of sends.</summary>
    private void Continue()
    {
        try
        {
            SendWaiting();
        }
        catch
        {
            // No caller is left to take it: everything queued is answered and the next key starts again.
            FailAll();
        }
    }

    /// <summary>Called under the gate.</summary>
    private void GoIdle()
    {
        _sending = false;
        _idle?.TrySetResult();
        _idle = null;
    }

    private void FailAll()
    {
        Entry[] waiting;
        lock (_gate)
        {
            waiting = _open is null ? [.. _full] : [.. _full, _open];
            _open = null;
            _full.Clear();
            GoIdle();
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
