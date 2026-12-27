using System.Runtime.InteropServices;

namespace UiPath.Caching;

/// <summary>The keys whose generated value this node stored a short time ago. A peer's removal of one takes the value back, since the store may have landed after the removal. So does a peer's undo once a peer has also written the key: the undo may have removed that write, which the value would have lost to. Nothing is allocated before the first key.</summary>
/// <param name="run">Runs work off the calling thread, with the token that ends it.</param>
/// <param name="undo">Removes the key in its own turn, where it asks <see cref="Take"/> first, and answers with the result to count.</param>
/// <param name="ended">Told the result of each undo.</param>
internal sealed class RecentFills(TimeProvider clock, Action<Func<CancellationToken, Task>> run, Func<RecentFills.Due, CancellationToken, Task<string>> undo, Action<string> ended)
{
    internal const int Capacity = 4096;
    internal const int MaxRunning = 8;

    internal const string Undone = "undone";
    internal const string Unknown = "unknown";
    internal const string Refused = "refused";
    internal const string Superseded = "superseded";
    internal const string Failed = "failed";
    internal const string Dropped = "dropped";

    /// <summary>How long a store is remembered: a stream that lost its doorbell is polled every 5 seconds, so an event is normally in time.</summary>
    internal static readonly TimeSpan Lifetime = TimeSpan.FromSeconds(10);

    private const int None = -1;

    private readonly Lock _gate = new();
    private Dictionary<string, int>? _index;
    private Slot[] _slots = [];
    private int _used;
    private int _free = None;
    private int _oldest = None;
    private int _newest = None;
    private Dictionary<string, Due>? _due;
    private LinkedList<Due>? _waiting;
    private long _last;
    private int _running;
    private int _held;

    /// <summary>False while no key is remembered or waits for its undo, read without a lock.</summary>
    public bool Any => Volatile.Read(ref _held) != 0;

    internal int Count
    {
        get
        {
            lock (_gate)
            {
                return _index?.Count ?? 0;
            }
        }
    }

    /// <summary>The undos that wait or run.</summary>
    internal int Undoing
    {
        get
        {
            lock (_gate)
            {
                return _running;
            }
        }
    }

    /// <summary>The keys whose undo has not asked <see cref="Take"/> yet.</summary>
    internal int Waiting
    {
        get
        {
            lock (_gate)
            {
                return _due?.Count ?? 0;
            }
        }
    }

    /// <summary>The undos no worker has taken yet.</summary>
    internal int Queued
    {
        get
        {
            lock (_gate)
            {
                return _waiting?.Count ?? 0;
            }
        }
    }

    /// <summary>Remembers the store of the key. <paramref name="won"/> is false when its outcome is not known: what waits for the key or was heard of it then stays, since an older value may still be there. A fill that <paramref name="overwrites"/> did not ask for an absent key, so a peer's write alone takes it back.</summary>
    public void Add(string key, bool won, TopicKey topic = default, object? kind = null, bool overwrites = false)
    {
        var now = clock.GetTimestamp();
        var superseded = false;
        lock (_gate)
        {
            while (_oldest != None && clock.GetElapsedTime(_slots[_oldest].At, now) >= Lifetime)
            {
                Forget(_oldest);
            }

            if (won && _due is { } due && due.TryGetValue(key, out var waiting))
            {
                superseded = Retire(waiting);
            }

            _index ??= [with(StringComparer.Ordinal)];
            var heard = PeerChangeKinds.None;
            if (_index.TryGetValue(key, out var slot))
            {
                if (!won)
                {
                    heard = _slots[slot].Heard;
                    overwrites |= _slots[slot].Overwrites;
                }

                Unlink(slot);
            }
            else
            {
                slot = NewSlot();
                _index[key] = slot;
            }

            _slots[slot] = new Slot { Key = key, Kind = kind, Topic = topic, At = now, Order = ++_last, Heard = heard, Overwrites = overwrites, Previous = _newest, Next = None };
            if (_newest != None)
            {
                _slots[_newest].Next = slot;
            }
            else
            {
                _oldest = slot;
            }

            _newest = slot;
            Publish();
        }

        if (superseded)
        {
            ended(Superseded);
        }
    }

    /// <summary>Taken as this node sends a write or removal of the key, for <see cref="Drop"/>: the last store remembered for the key, 0 for none.</summary>
    public long Mark(string key)
    {
        if (!Any)
        {
            return 0;
        }

        lock (_gate)
        {
            if (_index is { } index && index.TryGetValue(key, out var slot))
            {
                return _slots[slot].Order;
            }

            return _due is { } due && due.TryGetValue(key, out var waiting) ? waiting.Order : 0;
        }
    }

    /// <summary>A write or removal of the whole value by this node has landed: what was stored by <paramref name="mark"/> is gone. A store remembered later stays, since it may have landed last.</summary>
    public void Drop(string key, long mark)
    {
        if (mark == 0 || !Any)
        {
            return;
        }

        var superseded = false;
        lock (_gate)
        {
            if (_index is { } index && index.TryGetValue(key, out var slot) && _slots[slot].Order <= mark)
            {
                Forget(slot);
            }

            if (_due is { } due && due.TryGetValue(key, out var waiting) && waiting.Order <= mark)
            {
                superseded = Retire(waiting);
            }

            Publish();
        }

        if (superseded)
        {
            ended(Superseded);
        }
    }

    /// <summary>What a peer did to the key: a store it may have made out of date is taken back in the background, once for each time it was remembered.</summary>
    public void Hear(string key, PeerChangeKinds change)
    {
        if (change == PeerChangeKinds.None || !Any)
        {
            return;
        }

        var starts = 0;
        var dropped = 0;
        lock (_gate)
        {
            if (_index is { } index && index.TryGetValue(key, out var slot))
            {
                Hear(slot, change, clock.GetTimestamp(), ref starts, ref dropped);
                Publish();
            }
        }

        Start(starts, dropped);
    }

    /// <summary>As <see cref="Hear(string, PeerChangeKinds)"/>, for a write or removal by this node that was sent at <paramref name="mark"/> and has landed: a store remembered since that asked for no absent key may have landed over it.</summary>
    public void HearOwn(string key, long mark)
    {
        if (!Any)
        {
            return;
        }

        var starts = 0;
        var dropped = 0;
        lock (_gate)
        {
            if (_index is { } index && index.TryGetValue(key, out var slot) && _slots[slot].Order > mark)
            {
                Hear(slot, PeerChangeKinds.Write, clock.GetTimestamp(), ref starts, ref dropped);
                Publish();
            }
        }

        Start(starts, dropped);
    }

    /// <summary>As <see cref="Hear(string, PeerChangeKinds)"/>, for every store remembered for the topic whose key starts with <paramref name="prefix"/>.</summary>
    public void HearAll(PeerChangeKinds change, TopicKey topic = default, string prefix = "")
    {
        if (change == PeerChangeKinds.None || !Any)
        {
            return;
        }

        var starts = 0;
        var dropped = 0;
        lock (_gate)
        {
            var now = clock.GetTimestamp();
            for (var slot = _oldest; slot != None;)
            {
                var next = _slots[slot].Next;
                if (_slots[slot].Topic == topic && _slots[slot].Key!.StartsWith(prefix, StringComparison.Ordinal))
                {
                    Hear(slot, change, now, ref starts, ref dropped);
                }

                slot = next;
            }

            Publish();
        }

        Start(starts, dropped);
    }

    /// <summary>Asked in the key's turn, just before the removal: false when this node changed the key since, so the undo has nothing to take back.</summary>
    public bool Take(Due due)
    {
        lock (_gate)
        {
            if (_due is null || !_due.TryGetValue(due.Key, out var current) || !ReferenceEquals(current, due))
            {
                return false;
            }

            _due.Remove(due.Key);
            Publish();
            return true;
        }
    }

    private void Hear(int slot, PeerChangeKinds change, long now, ref int starts, ref int dropped)
    {
        var heard = _slots[slot].Heard |= change;
        var written = heard.HasFlag(PeerChangeKinds.Write) && (_slots[slot].Overwrites || heard.HasFlag(PeerChangeKinds.Undo));
        if (written || heard.HasFlag(PeerChangeKinds.Removal))
        {
            Queue(slot, now, ref starts, ref dropped);
        }
    }

    private void Queue(int slot, long now, ref int starts, ref int dropped)
    {
        var (key, kind, at, order) = (_slots[slot].Key!, _slots[slot].Kind, _slots[slot].At, _slots[slot].Order);
        Forget(slot);
        _due ??= [with(StringComparer.Ordinal)];
        if (clock.GetElapsedTime(at, now) >= Lifetime)
        {
            return;
        }

        if (_due.TryGetValue(key, out var held))
        {
            // It takes this store back too, so a write that began before the store must not end it.
            held.Order = order;
            return;
        }

        if (_due.Count >= Capacity)
        {
            dropped++;
            return;
        }

        var due = new Due(key, kind, order);
        _due[key] = due;
        due.Place = (_waiting ??= []).AddLast(due);
        if (_running < MaxRunning)
        {
            _running++;
            starts++;
        }
    }

    private void Start(int starts, int dropped)
    {
        for (; dropped > 0; dropped--)
        {
            ended(Dropped);
        }

        for (; starts > 0; starts--)
        {
            run(WorkAsync);
        }
    }

    private async Task WorkAsync(CancellationToken stop)
    {
        while (Next(stop) is { } due)
        {
            string result;
            try
            {
                result = await undo(due, stop).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                result = Failed;
            }

            // One that ended before it asked must not hold the key's place.
            Take(due);
            ended(result);
        }
    }

    private Due? Next(CancellationToken stop)
    {
        lock (_gate)
        {
            if (!stop.IsCancellationRequested && _waiting is { First: { Value: var due } first } waiting)
            {
                waiting.Remove(first);
                due.Place = null;
                return due;
            }

            _running--;
            return null;
        }
    }

    // Under the gate: true for an undo that no worker has taken, whose end nobody else would tell.
    private bool Retire(Due due)
    {
        _due!.Remove(due.Key);
        if (due.Place is not { } place)
        {
            return false;
        }

        _waiting!.Remove(place);
        due.Place = null;
        return true;
    }

    private int NewSlot()
    {
        if (_index!.Count >= Capacity)
        {
            Forget(_oldest);
        }

        if (_free != None)
        {
            var slot = _free;
            _free = _slots[slot].Next;
            return slot;
        }

        if (_used == _slots.Length)
        {
            Array.Resize(ref _slots, _slots.Length == 0 ? 16 : _slots.Length * 2);
        }

        return _used++;
    }

    private void Forget(int slot)
    {
        _index!.Remove(_slots[slot].Key!);
        Unlink(slot);
        _slots[slot] = new Slot { Next = _free };
        _free = slot;
    }

    private void Unlink(int slot)
    {
        var (previous, next) = (_slots[slot].Previous, _slots[slot].Next);
        if (previous != None)
        {
            _slots[previous].Next = next;
        }
        else
        {
            _oldest = next;
        }

        if (next != None)
        {
            _slots[next].Previous = previous;
        }
        else
        {
            _newest = previous;
        }
    }

    // Under the gate.
    private void Publish() => Volatile.Write(ref _held, (_index?.Count ?? 0) + (_due?.Count ?? 0));

    [StructLayout(LayoutKind.Auto)]
    private struct Slot
    {
        public string? Key;
        public object? Kind;
        public TopicKey Topic;
        public long At;
        public long Order;
        public PeerChangeKinds Heard;
        public bool Overwrites;
        public int Previous;
        public int Next;
    }

    /// <summary>One undo that waits or runs, of the store of <paramref name="key"/>; <paramref name="kind"/> is what the store was remembered with, <paramref name="order"/> its place among all of them.</summary>
    internal sealed class Due(string key, object? kind, long order)
    {
        public string Key { get; } = key;

        public object? Kind { get; } = kind;

        internal long Order { get; set; } = order;

        /// <summary>Where it waits; null once a worker has taken it.</summary>
        internal LinkedListNode<Due>? Place { get; set; }
    }
}
