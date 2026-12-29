using System.Runtime.ExceptionServices;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

/// <summary>Detached inner-tier writes, at most <c>limit</c> at once, in issue order per key with the awaited ones.</summary>
internal sealed partial class BackgroundWrites(int limit, TimeSpan drainTimeout, string cacheName, ILogger logger, ICachingTelemetryProvider telemetry, TimeProvider clock, Action<string>? onIssued = null)
{
    internal const long Untracked = -1;


    private const string FailedEvent = "uipath.caching.background_write.failed";
    private const string FillRefusedMetric = "uipath.caching.background_write.fill_refused";
    private const string CoalescedMetric = "uipath.caching.background_write.coalesced";
    private const string TagCache = "cache.name";
    private const string TagReason = "reason";
    // Keys share counters by stripe; locks are shared by more stripes than counters are, so a cache with many stripes keeps few locks.
    private const int Stripes = 8192;
    private const int StripeLocks = 1024;

    private readonly Lock _gate = new();
    // Exact per key where a stripe's count is shared.
    private readonly FillWatches _fills = new();
    // Null without a shared tier: the local copy is the only one, and no answer can come late.
    private readonly AwaitedWrites? _awaited;
    private readonly TelemetryTags<string> _refusedSuperseded = [new(TagCache, cacheName), new(TagReason, "superseded")];
    private readonly TelemetryTags<string> _refusedChanged = [new(TagCache, cacheName), new(TagReason, "changed")];
    private readonly TelemetryTags<string> _refusedInFlight = [new(TagCache, cacheName), new(TagReason, "in_flight")];
    private readonly TelemetryTags<string> _refusedUntracked = [new(TagCache, cacheName), new(TagReason, "untracked")];
    private readonly TelemetryTags<string> _coalesced = [new(TagCache, cacheName)];
    private readonly Dictionary<string, Tail> _tails = [with(StringComparer.Ordinal)];
    private readonly CancellationTokenSource _lifetime = new();
    // Changes per stripe of keys, issued or applied locally or heard from a peer; a fill from a read started before one would put back the older value.
    // Allocated when counting starts, at the first background write or a peer's write being watched for; a cache that needs neither pays nothing.
    private long[] _changes = [];
    // Unordered writes in flight per stripe: the inner tier may change under a read until each ends.
    private int[] _writing = [];
    // The number of the last change of a peer heard per stripe, and the last number given, to such a change or to a write: a write in flight compares its stripe's with its own.
    private long[] _heard = [];
    private long _lastNumber;
    // Topics being attached. Not counted per topic: while there is one, no key of any topic is kept, since a peer's change can pass unheard.
    private int _attaching;
    // Allocated with the counts or, without a shared tier, at the first fill.
    private Lock[] _stripes = [];
    private volatile bool _counting;
    // The write order, from the first background write on.
    private volatile bool _active;
    private int _inFlight;
    private bool _closed;
    private bool _drained;
    private TaskCompletionSource? _idle;
    private Task? _drain;

    /// <summary>What a write of <see cref="RunAppending"/> writes.</summary>
    internal enum Appended
    {
        Whole,
        Part,
        Fill,
    }

    private interface IJob
    {
        ValueTask RunAsync(CancellationToken token);

        /// <summary>The job will never run: another took its place, or the cache closed first.</summary>
        void Dropped();
    }

    /// <summary>Whether a tier shared with other nodes sits below, so that awaited writes of one key that overlap are told apart from the others.</summary>
    public bool SharedTier
    {
        get => _awaited is not null;
        init => _awaited = value ? new AwaitedWrites() : null;
    }

    /// <summary>Whether writes are ordered per key: from the first background write, or <see cref="Activate"/>.</summary>
    public bool Active => _active;

    /// <summary>Whether changes are counted per stripe, so a fill from a read begun before one is refused.</summary>
    public bool Counting => _counting;

    /// <summary>A fill of some key is in progress.</summary>
    public bool Filling => _fills.Any;

    /// <summary>The fills a peer's removal takes back; null for a cache that hears no peers.</summary>
    public RecentFills? Stored { get; set; }

    internal int InFlight => Volatile.Read(ref _inFlight);

    // Without a shared tier a fill needs the turns only while it runs, so a cache with none in progress takes no lock.
    private bool TakesTurns => _counting || (_awaited is null && _fills.Any);

    /// <summary>The keys that have a write queued or running in their turn now.</summary>
    public string[] PendingKeys()
    {
        lock (_gate)
        {
            return [.. _tails.Keys];
        }
    }

    /// <summary>Tracks the awaited writes from now on, for a cache that must know the order its writes landed in even when it takes no background write.</summary>
    public void Activate()
    {
        lock (_gate)
        {
            ActivateLocked();
        }
    }

    /// <summary>Counts changes per stripe from now on, without ordering the writes.</summary>
    public void Track()
    {
        if (_counting)
        {
            return;
        }

        lock (_gate)
        {
            CountLocked();
        }
    }

    /// <summary>False when no place is left or the cache is closing; the caller then writes in the foreground.</summary>
    public bool TryReserve()
    {
        lock (_gate)
        {
            if (_closed || _inFlight >= limit)
            {
                return false;
            }

            ActivateLocked();
            _inFlight++;
            return true;
        }
    }

    /// <summary>As <see cref="TryReserve()"/>, and false while a write of the key is in flight that began before writes were ordered: which of the two lands last is not known.</summary>
    public bool TryReserve(string key) => TryReserve() && ReleaseUnlessOrdered(key);

    /// <summary>As <see cref="TryReserve(string)"/>, and true past the limit while a queued write of the key can take the new one in place, which gives the place back; if it no longer can when the write runs, <see cref="Run{TState}(string, TState, Func{TState, bool}, Func{TState, CancellationToken, ValueTask})"/> returns null. <paramref name="publishes"/>: the write sends the event.</summary>
    public bool TryReserve(string key, bool publishes)
    {
        lock (_gate)
        {
            if (_closed || (_inFlight >= limit && !(_tails.TryGetValue(key, out var tail) && Replaceable(tail, publishes))))
            {
                return false;
            }

            ActivateLocked();
            _inFlight++;
        }

        return ReleaseUnlessOrdered(key);
    }

    public void Release()
    {
        lock (_gate)
        {
            ReleaseLocked();
        }
    }

    /// <summary>Makes a reserved write's local write and starts its inner one; returns what <paramref name="local"/> returned. The write holds the whole value of the key, so a newer one may take its place while it waits. Null, and nothing done, when its place was reserved past the limit and the queued write it was to replace can no longer take it: the caller writes in the foreground, as after a refused reservation.</summary>
    public bool? Run<TState>(string key, TState state, Func<TState, bool> local, Func<TState, CancellationToken, ValueTask> work) =>
        RunCore(key, state, local, work, new Issue(true, true, false), null, null);

    /// <summary>As <see cref="Run{TState}(string, TState, Func{TState, bool}, Func{TState, CancellationToken, ValueTask})"/> for a write that sends no event: it never takes the place of one that does.</summary>
    public bool? RunWithoutEvent<TState>(string key, TState state, Func<TState, bool> local, Func<TState, CancellationToken, ValueTask> work, Action<TState>? dropped = null) =>
        RunCore(key, state, local, work, new Issue(true, false, false), dropped, null);

    /// <summary>As <see cref="Run{TState}(string, TState, Func{TState, bool}, Func{TState, CancellationToken, ValueTask})"/> for a write that is only part of the key's value, which every write of the key must reach the inner tier. <paramref name="placed"/> gets its number, as <see cref="Keeper.Order"/>, before anything else runs.</summary>
    public bool RunAppending<TState>(string key, TState state, Func<TState, bool> local, Func<TState, CancellationToken, ValueTask> work, Func<TState, bool> overtaken, Action<TState>? dropped = null, Appended appended = Appended.Whole, Action<TState, long>? placed = null) =>
        // Its place is never reserved past the limit, so it is never refused; a fill is no change of the key.
        RunCore(key, state, local, work, new Issue(false, appended != Appended.Fill, appended == Appended.Part), dropped, overtaken, placed) ?? false;

    /// <summary>Starts watching the key for changes by anything but a fill; the token it returns is what <see cref="FillIntact"/> takes.</summary>
    public long BeginFill(string key, bool timed = false, bool independentTiming = false, TopicKey topic = default)
    {
        if (_awaited is null && _stripes.Length == 0)
        {
            OpenTurns();
        }

        return _fills.Begin(key, timed ? Math.Max(1, clock.GetTimestamp()) : 0, timed && independentTiming, topic);
    }

    /// <summary>How long the watch of the key has run, for a watch begun timed and a token that was taken; null otherwise.</summary>
    public TimeSpan? FillElapsed(string key, long token) =>
        FillTokens.WatchOf(token) is var watch && watch != Untracked && _fills.Started(key, watch) is var started && started != 0 ? clock.GetElapsedTime(started) : null;

    public void EndFill(string key, long token = Untracked) => _fills.End(key, FillTokens.WatchOf(token));

    /// <summary>Keeps a watch running past its fill, for a write that checks it later; each retain is ended by an <see cref="EndFill"/>.</summary>
    public void RetainFill(string key, long token = Untracked) => _fills.Retain(key, FillTokens.WatchOf(token));

    /// <summary>True when nothing but a fill has changed the key since <paramref name="token"/> was taken; a token that was not taken stands for no watch.</summary>
    public bool FillIntact(string key, long token) => FillTokens.WatchOf(token) is var watch && (watch == Untracked || _fills.Intact(key, watch));

    /// <summary>A local write or removal of the key, or a peer's: a fill in progress for it no longer holds the newest word.</summary>
    public void NoteChange(string key) => _fills.Changed(key);

    /// <summary>Changes that were not heard, or an invalidation of every key: every fill in progress is superseded.</summary>
    public void NoteChangeAll() => _fills.ChangedAll();

    /// <summary>As <see cref="NoteChange"/>, in the key's turn, for a change that is no write of this node to a cache without a shared tier: a fill that passed its check is stored first, so the change finds its entry.</summary>
    public void NoteChangeInTurn(string key) =>
        Exclusive(key, (Writes: this, Key: key), static s =>
        {
            s.Writes.NoteChange(s.Key);
            return true;
        });

    /// <summary>As <see cref="NoteChangeInTurn"/>, for a peer's changes of any key.</summary>
    public void FillsHeardAll()
    {
        NoteChangeAll();
        if (!TakesTurns)
        {
            return;
        }

        foreach (var turn in _stripes)
        {
            // A fill that checked its watch before the note ends here, and what it kept hears the event by its own token.
            turn.Enter();
            turn.Exit();
        }
    }

    /// <summary>The keys with a fill in progress.</summary>
    public string[] FillingKeys() => _fills.Keys();

    /// <summary>A write of the key that takes no turn has landed, or may have: an awaited one in flight is then not kept.</summary>
    public void Overlap(string key) => _awaited?.Overlap(key);

    /// <summary>What a peer did to the key; told after <see cref="Heard"/>. The mark comes first: a fill looks for it once its store is remembered, so one of the two finds the other.</summary>
    public void HeardChange(string key, PeerChangeKinds change)
    {
        _fills.Heard(key, change);
        Stored?.Hear(key, change);
    }

    /// <summary>What a peer did to every key of the topic, or to those that start with <paramref name="prefix"/>; told after <see cref="HeardAll"/>.</summary>
    public void HeardChange(TopicKey topic, PeerChangeKinds change, string prefix = "")
    {
        _fills.HeardAll(topic, change, prefix);
        Stored?.HearAll(change, topic, prefix);
    }

    /// <summary>What peers did to the key since <paramref name="token"/> was taken.</summary>
    public PeerChangeKinds ChangesSince(string key, long token) =>
        FillTokens.WatchOf(token) is var watch && watch != Untracked ? _fills.HeardSince(key, watch) : PeerChangeKinds.None;

    /// <summary>A peer's change of the key.</summary>
    public void Heard(string key)
    {
        // Before the turn: a fill that takes its turn after this one must find its watch ended, or it could keep the older value once the event was told to all.
        NoteChange(key);
        if (_counting)
        {
            var stripe = Stripe(key);
            lock (StripeLock(stripe))
            {
                Interlocked.Increment(ref _changes[stripe]);
                Volatile.Write(ref _heard[stripe], Interlocked.Increment(ref _lastNumber));
            }
        }
    }

    /// <summary>Changes of a peer that were not heard.</summary>
    public void HeardAll()
    {
        // In this order for the reason in Heard.
        NoteChangeAll();
        TouchAll();
    }

    /// <summary>A topic is about to be attached: what a write or a read begun before <see cref="Attached"/> finds is not kept, whatever its topic.</summary>
    public void Attaching() => Interlocked.Increment(ref _attaching);

    public void Attached() => Interlocked.Decrement(ref _attaching);

    /// <summary>Counts a fill refused because the key changed while its generator ran.</summary>
    public void FillSuperseded() => FillRefused(_refusedSuperseded);

    /// <summary>Places an awaited write of the key after the background writes issued before it; a fill's own write is not a change of the key. <paramref name="keeps"/> is false for a write that keeps nothing locally.</summary>
    public Turn Enter(string key, bool fill = false, bool keeps = true)
    {
        if (!fill)
        {
            NoteChange(key);
        }

        if (!TakesPlace(key, keeps))
        {
            return EnterUnordered(key, null);
        }

        var mine = new Awaited();
        Task? previous;
        long began;
        lock (_gate)
        {
            began = Began();
            previous = EnterLocked(key, mine);
        }

        return new Turn(this, key, mine, previous ?? Task.CompletedTask, began);
    }

    public Turn Enter(IEnumerable<string> keys, bool fill = false, bool keeps = true)
    {
        var noting = !fill && _fills.Any;
        if (_awaited is null && !_counting && !noting)
        {
            return Uncounted();
        }

        var all = keys as string[] ?? [.. keys];
        if (noting)
        {
            NoteChanges(all);
        }

        if (!TakesPlaces(ref all, keeps))
        {
            return EnterUnordered(null, all);
        }

        var mine = new Awaited();
        List<Task>? pending = null;
        long began;
        lock (_gate)
        {
            began = Began();
            foreach (var key in all)
            {
                if (EnterLocked(key, mine) is { } previous)
                {
                    (pending ??= []).Add(previous);
                }
            }
        }

        return new Turn(this, all, mine, pending is null ? Task.CompletedTask : Task.WhenAll(pending), began);
    }

    /// <summary>Writes to the inner tier after the background writes issued before, then keeps locally in that order; <paramref name="before"/> runs first, in the turn. Exceptions leave through the caller.</summary>
    public ValueTask<TResult> WriteAsync<TState, TWritten, TResult>(string key, TState state, Action<TState>? before, Func<TState, Keeper, ValueTask<TWritten>> write, Func<TState, TWritten, Keeper, TResult> keep, CancellationToken token) =>
        WriteInTurnAsync(Enter(key), state, before, write, keep, token);

    public ValueTask<TResult> WriteAsync<TState, TWritten, TResult>(IEnumerable<string> keys, TState state, Action<TState>? before, Func<TState, Keeper, ValueTask<TWritten>> write, Func<TState, TWritten, Keeper, TResult> keep, CancellationToken token) =>
        WriteInTurnAsync(Enter(keys), state, before, write, keep, token);

    /// <summary>For a write that keeps nothing locally, a removal or a refresh.</summary>
    public ValueTask<TResult> WriteAsync<TState, TResult>(string key, TState state, Action<TState>? before, Func<TState, ValueTask<TResult>> write, CancellationToken token) =>
        WriteInTurnAsync(Enter(key, keeps: false), state, before, write, token);

    public ValueTask<TResult> WriteAsync<TState, TResult>(IEnumerable<string> keys, TState state, Action<TState>? before, Func<TState, ValueTask<TResult>> write, CancellationToken token) =>
        WriteInTurnAsync(Enter(keys, keeps: false), state, before, write, token);

    /// <summary>As <see cref="WriteAsync{TState, TWritten, TResult}(string, TState, Action{TState}?, Func{TState, Keeper, ValueTask{TWritten}}, Func{TState, TWritten, Keeper, TResult}, CancellationToken)"/> for a fill, which is not a change of the key a fill in progress watches for.</summary>
    public ValueTask<TResult> FillAsync<TState, TWritten, TResult>(string key, TState state, Func<TState, Keeper, ValueTask<TWritten>> write, Func<TState, TWritten, Keeper, TResult> keep, CancellationToken token) =>
        WriteInTurnAsync(Enter(key, fill: true), state, null, write, keep, token);

    public ValueTask<TResult> FillAsync<TState, TWritten, TResult>(IEnumerable<string> keys, TState state, Func<TState, Keeper, ValueTask<TWritten>> write, Func<TState, TWritten, Keeper, TResult> keep, CancellationToken token) =>
        WriteInTurnAsync(Enter(keys, fill: true), state, null, write, keep, token);

    /// <summary>Stops taking writes and waits up to the drain timeout for those running, then cancels them.</summary>
    public Task DrainAsync()
    {
        lock (_gate)
        {
            return _drain ??= DrainOnceAsync();
        }
    }

    public void Drain() => DrainAsync().GetAwaiter().GetResult();

    /// <summary>Taken before an inner read whose value <see cref="Fill{TState}(string, long, TState, Func{TState, bool})"/> may keep locally.</summary>
    public long Mark(string key) => _counting && Volatile.Read(ref _attaching) == 0 ? Volatile.Read(ref _changes[Stripe(key)]) : Untracked;

    /// <summary>Asked by a background write of the key as it runs: whether another one waits behind it.</summary>
    public bool Followed(string key)
    {
        lock (_gate)
        {
            return _tails.TryGetValue(key, out var tail) && tail.Background is { Taken: false };
        }
    }

    /// <summary>The number of a write that takes no place here, above those of the writes issued before it, as <see cref="Keeper.Order"/> is. No two writes get the same.</summary>
    public long NextOrder() => Interlocked.Increment(ref _lastNumber);

    /// <summary>Null, and nothing kept, when the key or one sharing its stripe changed since <paramref name="mark"/>, or a write of the key is in flight; otherwise what <paramref name="set"/> returned.</summary>
    public bool? Fill<TState>(string key, long mark, TState state, Func<TState, bool> set) => FillCore(key, mark, state, set, advance: false);

    /// <summary>Keeps the read's value locally as <see cref="Fill{TState}(string, long, TState, Func{TState, bool})"/> does, and calls <paramref name="notKept"/> when a change since <paramref name="mark"/> kept it out.</summary>
    public void Fill<TState>(string key, long mark, TState state, Func<TState, bool> set, Action<TState> notKept)
    {
        if (Fill(key, mark, state, set) is null)
        {
            notKept(state);
        }
    }

    /// <summary>As <c>Fill</c>, for a token's callback, which may hold a lock that the key's local turn waits for: null, and nothing kept, when the turn is taken.</summary>
    public bool? TryFill<TState>(string key, long mark, TState state, Func<TState, bool> set)
    {
        if (!_counting)
        {
            return set(state);
        }

        TelemetryTags<string>? refused = _refusedInFlight;
        if (TryEnterTurn(key, out var turn))
        {
            try
            {
                refused = Refusal(key, mark);
                if (refused is null)
                {
                    return set(state);
                }
            }
            finally
            {
                turn.Exit();
            }
        }

        FillRefused(refused.Value);
        return null;
    }

    /// <summary>As <c>Fill</c>, and the kept value counts as a change of the key.</summary>
    public bool? FillAdvancing<TState>(string key, long mark, TState state, Func<TState, bool> set) => FillCore(key, mark, state, set, advance: true);

    /// <summary>Keeps a generated value unless the key changed since <paramref name="token"/> was taken, the check and the keep in the key's turn: null, and nothing kept, when it did. For a cache without a shared tier.</summary>
    public bool? KeepFill<TState>(string key, long token, TState state, Func<TState, bool> set)
    {
        if (!TakesTurns)
        {
            return set(state);
        }

        lock (StripeLock(Stripe(key)))
        {
            if (FillIntact(key, token))
            {
                CountChange(key);
                return set(state);
            }
        }

        FillSuperseded();
        return null;
    }

    /// <summary>Whether a write of <paramref name="key"/>, or of a key sharing its stripe, is in flight: a fill declined for it is declined again until the write ends.</summary>
    public bool WriteInFlight(string key)
    {
        if (!_counting)
        {
            return false;
        }

        var stripe = Stripe(key);
        lock (StripeLock(stripe))
        {
            return Volatile.Read(ref _writing[stripe]) != 0 || (_active && InTails(key));
        }
    }

    /// <summary>As <see cref="Mark"/>, in the key's local turn: what the key holds after it is older than any change that moves the mark. No mark while a local change of the key runs, since a token's callback may hold a lock the change waits for.</summary>
    public long MarkInTurn(string key)
    {
        if (!_counting || !TryEnterTurn(key, out var turn))
        {
            return Untracked;
        }

        try
        {
            return _changes[Stripe(key)];
        }
        finally
        {
            turn.Exit();
        }
    }

    /// <summary>A local change of the key that a fill from an earlier read must not undo.</summary>
    public bool Apply<TState>(string key, TState state, Func<TState, bool> change)
    {
        if (!TakesTurns)
        {
            return ChangeAndNote(key, state, change);
        }

        lock (StripeLock(Stripe(key)))
        {
            CountChange(key);
            return ChangeAndNote(key, state, change);
        }
    }

    /// <summary>As <see cref="Apply"/>, for a change that may be refused in the key's local turn: a refused change runs nothing and counts no change, so fills of other keys in the stripe are still kept.</summary>
    public bool ApplyUnless<TState>(string key, TState state, Func<TState, bool> refused, Func<TState, bool> change)
    {
        if (!TakesTurns)
        {
            return !refused(state) && change(state);
        }

        lock (StripeLock(Stripe(key)))
        {
            if (refused(state))
            {
                return false;
            }

            CountChange(key);
            return change(state);
        }
    }

    /// <summary>Runs <paramref name="step"/> in the key's local turn, as <see cref="Apply"/> runs a change, without counting one: a fill from an earlier read is still kept.</summary>
    public bool Exclusive<TState>(string key, TState state, Func<TState, bool> step)
    {
        if (!TakesTurns)
        {
            return step(state);
        }

        lock (StripeLock(Stripe(key)))
        {
            return step(state);
        }
    }

    /// <summary>As <see cref="Exclusive"/>, for a token's callback, which must not wait for the turn: null, and nothing run, when the turn is taken.</summary>
    public bool? TryExclusive<TState>(string key, TState state, Func<TState, bool> step)
    {
        if (!TakesTurns)
        {
            return step(state);
        }

        if (!TryEnterTurn(key, out var turn))
        {
            return null;
        }

        try
        {
            return step(state);
        }
        finally
        {
            turn.Exit();
        }
    }

    /// <summary>A peer's change of the key: a fill from a read begun before it is refused.</summary>
    public void Touch(string key)
    {
        if (!_counting)
        {
            return;
        }

        var stripe = Stripe(key);
        lock (StripeLock(stripe))
        {
            Interlocked.Increment(ref _changes[stripe]);
        }
    }

    /// <summary>Changes a peer made that were not heard: every fill from a read begun before is refused, and every keep of a write begun before.</summary>
    public void TouchAll()
    {
        if (!_counting)
        {
            return;
        }

        for (var held = 0; held < StripeLocks; held++)
        {
            lock (_stripes[held])
            {
                // Taken here, as a single change's is, so a stripe's number never goes down.
                var number = Interlocked.Increment(ref _lastNumber);
                for (var stripe = held; stripe < Stripes; stripe += StripeLocks)
                {
                    Interlocked.Increment(ref _changes[stripe]);
                    Volatile.Write(ref _heard[stripe], number);
                }
            }
        }
    }

    public void Failed(string stage) =>
        telemetry.TryTrackEvent(FailedEvent, [new(TagCache, cacheName), new("stage", stage)]);

    internal static int Stripe(string key) => (int)((uint)StringComparer.Ordinal.GetHashCode(key) % Stripes);

    internal Task[] Completions()
    {
        lock (_gate)
        {
            return [.. _tails.Values.Where(t => t.Background is not null).Select(t => t.Background!.Task)];
        }
    }

    /// <summary>Tells the key's writes in flight which version this one took: a write of the key that returns after it, with a lower version, took its place in the hash earlier.</summary>
    internal void RecordReturned(string key, long version)
    {
        lock (_gate)
        {
            if (!_tails.TryGetValue(key, out var tail))
            {
                return;
            }

            if (tail.MaxReturned == 0 || tail.MaxReturned >> HashVersion.CounterBits == version >> HashVersion.CounterBits)
            {
                tail.MaxReturned = Math.Max(tail.MaxReturned, version);
            }
            else
            {
                tail.Mixed = true;
            }
        }
    }

    internal Task WhenIdleAsync()
    {
        lock (_gate)
        {
            if (_inFlight == 0)
            {
                return Task.CompletedTask;
            }
            if (_idle is null || _idle.Task.IsCompleted)
            {
                _idle = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            }
            return _idle.Task;
        }
    }

    // Under _gate: the tail's last write is waiting, holds a whole value, no awaited write is queued after it, and the new write sends its event if the waiting one does.
    private static bool Replaceable(Tail tail, bool publishes) => tail.Background is { Taken: false, Coalesce: true } queued && (publishes || !queued.Publishes) && tail.Awaited is not { Count: > 0 };

    // Under _gate: makes the element the tail's last and returns what it waits for.
    private static Task? Chain(string key, Tail tail, Queued mine, bool part)
    {
        Task? previous;
        if (tail.Awaited is { Count: > 0 } awaited)
        {
            foreach (var each in awaited)
            {
                (each.Superseded ??= [with(StringComparer.Ordinal)]).Add(key);
            }

            previous = Task.WhenAll(tail.Background is null ? awaited.Select(static t => t.Task) : awaited.Select(static t => t.Task).Append(tail.Background.Task));
        }
        else
        {
            previous = tail.Background?.Task;
        }

        if (part)
        {
            mine.Lacked = tail.Background?.Lacked;
            if (tail.Awaited is { Count: > 0 } lacked)
            {
                (mine.Lacked ??= []).AddRange(lacked);
            }
        }

        tail.Background = mine;
        tail.Awaited = null;
        return previous;
    }

    // The earlier writes' tasks only ever complete successfully, so this throws nothing but a cancellation of token.
    private static ValueTask Settled(Task pending, CancellationToken token) => pending.IsCompleted ? default : new ValueTask(pending.WaitAsync(token));

    // Synchronous while nothing is pending and the write completes at once, so the caller's own frame is the only async one.
    private static ValueTask<TResult> WriteInTurnAsync<TState, TWritten, TResult>(Turn turn, TState state, Action<TState>? before, Func<TState, Keeper, ValueTask<TWritten>> write, Func<TState, TWritten, Keeper, TResult> keep, CancellationToken token)
    {
        var leave = true;
        try
        {
            before?.Invoke(state);
            if (!turn.Previous.IsCompleted)
            {
                leave = false;
                return SettleThenWriteAsync(turn, state, write, keep, token);
            }

            var writing = write(state, turn.Keeper);
            if (writing.IsCompletedSuccessfully)
            {
                return new ValueTask<TResult>(keep(state, writing.Result, turn.Keeper));
            }

            leave = false;
            return KeepAfterAsync(turn, writing, state, keep);
        }
        catch (Exception ex)
        {
            return Faulted<TResult>(ExceptionDispatchInfo.Capture(ex));
        }
        finally
        {
            if (leave)
            {
                turn.Dispose();
            }
        }
    }

    private static ValueTask<TResult> WriteInTurnAsync<TState, TResult>(Turn turn, TState state, Action<TState>? before, Func<TState, ValueTask<TResult>> write, CancellationToken token)
    {
        var leave = true;
        try
        {
            before?.Invoke(state);
            if (!turn.Previous.IsCompleted)
            {
                leave = false;
                return SettleThenWriteAsync(turn, state, write, token);
            }

            var writing = write(state);
            if (writing.IsCompleted)
            {
                // Completed, faulted ones included: their exception surfaces when the caller awaits, as from an async method.
                return writing;
            }

            leave = false;
            return LeaveAfterAsync(turn, writing);
        }
        catch (Exception ex)
        {
            return Faulted<TResult>(ExceptionDispatchInfo.Capture(ex));
        }
        finally
        {
            if (leave)
            {
                turn.Dispose();
            }
        }
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]

    private static async ValueTask<TResult> SettleThenWriteAsync<TState, TWritten, TResult>(Turn turn, TState state, Func<TState, Keeper, ValueTask<TWritten>> write, Func<TState, TWritten, Keeper, TResult> keep, CancellationToken token)
    {
        using (turn)
        {
            await Settled(turn.Previous, token).ConfigureAwait(false);
            var written = await write(state, turn.Keeper).ConfigureAwait(false);
            return keep(state, written, turn.Keeper);
        }
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]

    private static async ValueTask<TResult> SettleThenWriteAsync<TState, TResult>(Turn turn, TState state, Func<TState, ValueTask<TResult>> write, CancellationToken token)
    {
        using (turn)
        {
            await Settled(turn.Previous, token).ConfigureAwait(false);
            return await write(state).ConfigureAwait(false);
        }
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]

    private static async ValueTask<TResult> KeepAfterAsync<TState, TWritten, TResult>(Turn turn, ValueTask<TWritten> writing, TState state, Func<TState, TWritten, Keeper, TResult> keep)
    {
        using (turn)
        {
            var written = await writing.ConfigureAwait(false);
            return keep(state, written, turn.Keeper);
        }
    }

    // As an async method would: a cancellation ends the task cancelled, anything else faulted.
    private static async ValueTask<TResult> Faulted<TResult>(ExceptionDispatchInfo thrown)
    {
        await Task.CompletedTask.ConfigureAwait(false);
        thrown.Throw();
        return default;
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]

    private static async ValueTask<TResult> LeaveAfterAsync<TResult>(Turn turn, ValueTask<TResult> writing)
    {
        using (turn)
        {
            return await writing.ConfigureAwait(false);
        }
    }

    // False, and the place given back, while the key has a write in flight outside the order. One that enters from here on finds the order started.
    private bool ReleaseUnlessOrdered(string key)
    {
        if (_awaited?.AnyUnordered(key) != true)
        {
            return true;
        }

        Release();
        return false;
    }

    // Whether the write has a place in the order; it is among the key's writes in flight from here to its leave.
    private bool TakesPlace(string key, bool keeps)
    {
        if (_awaited is null)
        {
            return _active;
        }

        Track();
        var ordered = _active;
        _awaited.Enter(key, ordered, keeps);

        // Looked at again: the first background write starts the order, then looks for writes outside it.
        if (ordered || !_active)
        {
            return ordered;
        }

        _awaited.Order(key);
        return true;
    }

    private bool TakesPlaces(ref string[] keys, bool keeps)
    {
        if (_awaited is null)
        {
            return _active;
        }

        Track();
        var ordered = _active;
        keys = _awaited.Enter(keys, ordered, keeps);
        if (ordered || !_active)
        {
            return ordered;
        }

        foreach (var key in keys)
        {
            _awaited.Order(key);
        }

        return true;
    }

    /// <summary>A write outside the order, while only changes are counted: its stripes read as written until it ends, and its keep and its end move their counts.</summary>
    private Turn EnterUnordered(string? key, string[]? keys)
    {
        if (!_counting)
        {
            return Uncounted();
        }

        var began = Began();
        if (key is not null)
        {
            Interlocked.Increment(ref _writing[Stripe(key)]);
        }
        else
        {
            foreach (var each in keys!)
            {
                Interlocked.Increment(ref _writing[Stripe(each)]);
            }
        }

        return new Turn(this, (object?)key ?? keys, null, Task.CompletedTask, began);
    }

    // Begun after every number, so it hears no peer's change; without a shared tier its keep still takes the key's turn.
    private Turn Uncounted() => _awaited is null ? new Turn(this, null, null, Task.CompletedTask, long.MaxValue) : default;

    private void LeaveUnordered(string? key, string[]? keys)
    {
        if (key is not null)
        {
            Ended(key);
            return;
        }

        foreach (var each in keys ?? [])
        {
            Ended(each);
        }
    }

    // Moved before the stripe reads as free: a fill that finds it free finds the count moved.
    private void Ended(string key)
    {
        var stripe = Stripe(key);
        lock (StripeLock(stripe))
        {
            Interlocked.Increment(ref _changes[stripe]);
        }

        Interlocked.Decrement(ref _writing[stripe]);
        _awaited?.Leave(key, ordered: false);
    }

    private void NoteChanges(string[] keys)
    {
        foreach (var key in keys)
        {
            NoteChange(key);
        }
    }

    // Read in the key's local turn, which a peer's change takes too: one heard later finds the token of what is kept.
    private bool HeardSince(string key, long began) => _counting && Volatile.Read(ref _heard[Stripe(key)]) > began;

    // The write's own number, taken under _gate with its place if it has one. Negative, so below that of every change, while a topic is not attached yet, so nothing the write brings is kept.
    private long Began() => Volatile.Read(ref _attaching) == 0 ? NextOrder() : -NextOrder();

    // Noted after the change, for a fill that began while it ran; with a shared tier the write that brings the change tells of it.
    private bool ChangeAndNote<TState>(string key, TState state, Func<TState, bool> change)
    {
        var changed = change(state);
        if (_awaited is null)
        {
            // One of the two sees the other: a fill that begins, and this change.
            Interlocked.MemoryBarrier();
            NoteChange(key);
        }

        return changed;
    }

    // In the key's turn.
    private void CountChange(string key)
    {
        if (_counting)
        {
            Interlocked.Increment(ref _changes[Stripe(key)]);
        }
    }

    private Lock StripeLock(int stripe) => _stripes[stripe % StripeLocks];

    // Taken by this thread counts as taken: the callback of a token told while its entry is stored runs inside the store.
    private bool TryEnterTurn(string key, out Lock turn)
    {
        turn = StripeLock(Stripe(key));
        return !turn.IsHeldByCurrentThread && turn.TryEnter();
    }

    private bool InTails(string key)
    {
        lock (_gate)
        {
            return _tails.ContainsKey(key);
        }
    }

    private void Coalesced()
    {
        try
        {
            telemetry.TrackMetric(CoalescedMetric, 1, _coalesced);
        }
        catch (Exception ex)
        {
            telemetry.TryTrackException(ex);
        }
    }

    private void FillRefused(TelemetryTags<string> tags)
    {
        try
        {
            telemetry.TrackMetric(FillRefusedMetric, 1, tags);
        }
        catch (Exception ex)
        {
            telemetry.TryTrackException(ex);
        }
    }

    private bool? FillCore<TState>(string key, long mark, TState state, Func<TState, bool> set, bool advance)
    {
        if (!_counting)
        {
            return set(state);
        }

        var stripe = Stripe(key);
        TelemetryTags<string>? refused;
        lock (StripeLock(stripe))
        {
            refused = Refusal(key, mark);
            if (refused is null)
            {
                if (advance)
                {
                    Interlocked.Increment(ref _changes[stripe]);
                }

                return set(state);
            }
        }

        FillRefused(refused.Value);
        return null;
    }

    // In the key's local turn: why a fill of a read marked before it is not kept, null when it is.
    private TelemetryTags<string>? Refusal(string key, long mark)
    {
        // Read before counting began, or before its topic was attached: its order is not known.
        if (mark == Untracked)
        {
            return _refusedUntracked;
        }

        var stripe = Stripe(key);
        if (Volatile.Read(ref _changes[stripe]) != mark)
        {
            return _refusedChanged;
        }

        if (Volatile.Read(ref _writing[stripe]) != 0 || (_active && InTails(key)))
        {
            // The inner tier may change under a read while a write is in flight; its end moves the count.
            return _refusedInFlight;
        }

        return null;
    }

    private void ActivateLocked()
    {
        // Awaited writes already in flight are not in the order: they can land around the first background write.
        CountLocked();
        _active = true;
    }

    private void CountLocked()
    {
        if (!_counting)
        {
            _changes = new long[Stripes];
            _writing = new int[Stripes];
            _heard = new long[Stripes];
            OpenTurnsLocked();
            _counting = true;
        }
    }

    private void OpenTurns()
    {
        lock (_gate)
        {
            OpenTurnsLocked();
        }
    }

    private void OpenTurnsLocked()
    {
        // Never replaced: a fill may hold one.
        if (_stripes.Length == 0)
        {
            _stripes = [.. Enumerable.Range(0, StripeLocks).Select(static _ => new Lock())];
        }
    }

    private async Task DrainOnceAsync()
    {
        Task idle;
        lock (_gate)
        {
            _closed = true;
            if (_inFlight == 0)
            {
                EndLocked();
                return;
            }

            idle = WhenIdleAsync();
        }

        var timedOut = false;
        try
        {
            await idle.WaitAsync(drainTimeout, clock, CancellationToken.None).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            timedOut = true;
        }

        if (timedOut)
        {
            LogDrainTimedOut(cacheName, InFlight, drainTimeout);
            await _lifetime.CancelAsync().ConfigureAwait(false);
        }

        lock (_gate)
        {
            EndLocked();
        }
    }

    private async Task ExecuteAsync(string key, Queued mine, Task? previous)
    {
        var drainCancelled = false;
        var ran = false;
        try
        {
            if (previous is not null)
            {
                // An awaited write ahead of it can outlast the drain, which must still get this place back.
                await previous.WaitAsync(_lifetime.Token).ConfigureAwait(false);
            }

            IJob? job = null;
            while (job is null)
            {
                Task? hold = null;
                lock (_gate)
                {
                    if (mine.Applying == 0)
                    {
                        mine.Taken = true;
                        job = mine.Job;
                    }
                    else
                    {
                        hold = (mine.Hold ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
                    }
                }

                if (hold is not null)
                {
                    await hold.WaitAsync(_lifetime.Token).ConfigureAwait(false);
                }
            }

            ran = true;
            await job.RunAsync(_lifetime.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_lifetime.IsCancellationRequested)
        {
            drainCancelled = true;
        }
        catch (Exception ex)
        {
            LogWriteFailed(ex, cacheName);
            Failed("unexpected");
        }
        finally
        {
            // Before the tail goes, so a fill sees either the write in flight or its end.
            Touch(key);
            IJob? unrun;
            lock (_gate)
            {
                mine.Taken = true;
                unrun = ran ? null : mine.Job;
                if (_tails.TryGetValue(key, out var tail) && ReferenceEquals(tail.Background, mine))
                {
                    tail.Background = null;
                    RemoveIfDoneLocked(key, tail);
                }

                ReleaseLocked();
            }

            unrun?.Dropped();
            mine.TrySetResult();
        }

        // A deliberate cancel at close, not a failure: logged without its stack.
        if (drainCancelled)
        {
            LogWriteCancelledByDrain(cacheName);
            Failed("drain_cancelled");
        }
    }

    private bool? RunCore<TState>(string key, TState state, Func<TState, bool> local, Func<TState, CancellationToken, ValueTask> work, Issue issue, Action<TState>? dropped, Func<TState, bool>? overtaken, Action<TState, long>? placed = null)
    {
        // A write that sends no event is a fill.
        var (coalesce, publishes, part) = issue;
        if (publishes)
        {
            NoteChange(key);
        }

        Queued? mine = null;
        Queued? replaced = null;
        IJob? displaced = null;
        Task? previous = null;
        Tail started;
        long issued;
        lock (_gate)
        {
            if (!_tails.TryGetValue(key, out var tail))
            {
                _tails[key] = tail = new Tail();
            }

            // Only the newest value matters: a queued write that has not started takes the new one in place, and the new reservation goes back.
            if (coalesce && Replaceable(tail, publishes))
            {
                // Held until its local apply is done, so the inner write never starts before it.
                replaced = tail.Background!;
                displaced = replaced.Job;
                replaced.Job = new Job<TState>(state, work, dropped);
                replaced.Publishes = publishes;
                replaced.Applying++;
                ReleaseLocked();
            }
            else if (coalesce && _inFlight > limit)
            {
                // Reserved past the limit on a replacement that fell through since: the queued write started, or an awaited write came after it.
                // Queued behind, it would hold a place over the limit, so the place goes back and the caller writes in the foreground.
                ReleaseLocked();
                RemoveIfDoneLocked(key, tail);
                return null;
            }
            else
            {
                mine = new Queued(new Job<TState>(state, work, dropped), coalesce, publishes);
                previous = Chain(key, tail, mine, part);
            }

            started = tail;
            issued = NextOrder();
            Interlocked.Increment(ref _changes[Stripe(key)]);
        }

        placed?.Invoke(state, issued);
        if (replaced is not null)
        {
            Coalesced();
            displaced!.Dropped();
        }

        try
        {
            onIssued?.Invoke(key);

            // Two writes of the key can reach the gate out of issue order; the later one's value stands, unless this one is a part of it.
            lock (started.Gate)
            {
                if (issued < started.Applied)
                {
                    return overtaken is null || Apply(key, state, overtaken);
                }

                started.Applied = issued;
                return Apply(key, state, local);
            }
        }
        finally
        {
            if (mine is not null)
            {
                _ = ExecuteAsync(key, mine, previous);
            }

            if (replaced is not null)
            {
                lock (_gate)
                {
                    if (--replaced.Applying == 0)
                    {
                        replaced.Hold?.TrySetResult();
                        replaced.Hold = null;
                    }
                }
            }
        }
    }

    private Task? EnterLocked(string key, Awaited mine)
    {
        if (!_tails.TryGetValue(key, out var tail))
        {
            _tails[key] = tail = new Tail();
        }

        // Only the background writes before it: awaited writes of one key do not wait for each other.
        (tail.Awaited ??= []).Add(mine);
        Interlocked.Increment(ref _changes[Stripe(key)]);
        return tail.Background?.Task;
    }

    private bool KeepLocal<TState>(Awaited mine, string key, TState state, Func<TState, bool> set, Func<TState, bool>? whenSuperseded = null, long version = 0)
    {
        Tail? tail;
        lock (_gate)
        {
            _tails.TryGetValue(key, out tail);
        }

        if (tail is null)
        {
            return Apply(key, state, set);
        }

        lock (tail.Gate)
        {
            bool superseded;
            bool overtaken;
            lock (_gate)
            {
                // A background write issued after it holds the newer value, and promotes it when it lands.
                superseded = mine.Superseded?.Contains(key) == true;
                overtaken = version != 0 && (tail.Mixed || (tail.MaxReturned > version && tail.MaxReturned >> HashVersion.CounterBits == version >> HashVersion.CounterBits));
            }

            if (overtaken && whenSuperseded is not null)
            {
                return Apply(key, state, whenSuperseded);
            }

            if (superseded)
            {
                return whenSuperseded is null || Apply(key, state, whenSuperseded);
            }

            return Apply(key, state, set);
        }
    }

    private bool LackedBy(string key, Awaited mine)
    {
        lock (_gate)
        {
            return _tails.TryGetValue(key, out var tail) && tail.Background?.Lacked?.Contains(mine) == true;
        }
    }

    private void Leave(string? key, string[]? keys, Awaited mine)
    {
        if (key is not null)
        {
            Touch(key);
        }
        else
        {
            foreach (var each in keys!)
            {
                Touch(each);
            }
        }

        lock (_gate)
        {
            if (key is not null)
            {
                LeaveLocked(key, mine);
            }
            else
            {
                foreach (var each in keys!)
                {
                    LeaveLocked(each, mine);
                }
            }
        }

        if (key is not null)
        {
            _awaited?.Leave(key, ordered: true);
        }
        else
        {
            foreach (var each in keys!)
            {
                _awaited?.Leave(each, ordered: true);
            }
        }

        mine.TrySetResult();
    }

    private void LeaveLocked(string key, Awaited mine)
    {
        if (!_tails.TryGetValue(key, out var tail))
        {
            return;
        }

        tail.Background?.Lacked?.Remove(mine);
        if (tail.Awaited?.Remove(mine) == true)
        {
            RemoveIfDoneLocked(key, tail);
        }
    }

    private void RemoveIfDoneLocked(string key, Tail tail)
    {
        if (tail.Background is null && tail.Awaited is not { Count: > 0 })
        {
            _tails.Remove(key);
        }
    }

    private void ReleaseLocked()
    {
        if (--_inFlight == 0)
        {
            _idle?.TrySetResult();
            if (_drained)
            {
                _lifetime.Dispose();
            }
        }
    }

    // A write still running after a timed-out drain reads the token, so the lifetime outlives it.
    private void EndLocked()
    {
        _drained = true;
        if (_inFlight == 0)
        {
            _lifetime.Dispose();
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "{Cache} closed with {Count} background write(s) still running after {Timeout}; they are cancelled.")]
    private partial void LogDrainTimedOut(string cache, int count, TimeSpan timeout);

    [LoggerMessage(Level = LogLevel.Warning, Message = "A background write in {Cache} failed.")]
    private partial void LogWriteFailed(Exception exception, string cache);

    [LoggerMessage(Level = LogLevel.Information, Message = "A background write in {Cache} was cancelled by the drain; its key stays local only.")]
    private partial void LogWriteCancelledByDrain(string cache);

    /// <param name="owner">None for a write no local turn follows.</param>
    /// <param name="keys">The key, or an array of them: one field, since every write in flight holds the turn.</param>
    /// <param name="mine">The write's place in the order; none while writes are only counted.</param>
    /// <param name="previous">The writes issued before it.</param>
    /// <param name="began">The number the write took as it began, negative while a topic was not attached yet.</param>
    internal readonly struct Turn(BackgroundWrites? owner, object? keys, Awaited? mine, Task previous, long began) : IDisposable
    {
        public Task Previous => previous ?? Task.CompletedTask;

        public Keeper Keeper => new(owner, mine, began);

        public void Dispose()
        {
            if (mine is not null)
            {
                owner?.Leave(keys as string, keys as string[], mine);
            }
            else
            {
                owner?.LeaveUnordered(keys as string, keys as string[]);
            }
        }
    }

    /// <summary>What a write's callbacks keep locally and report through; valid only inside them.</summary>
    internal readonly struct Keeper(BackgroundWrites? owner, Awaited? mine, long began)
    {
        /// <summary>Whether the write began while a topic was not attached yet, so a peer's change of the key may have passed unheard.</summary>
        public bool Unheard => began < 0;

        /// <summary>Tells which of two writes of a key is the newer: the number the write took in the same step as its place in the order, above those of the writes issued before it.</summary>
        public long Order => Math.Abs(began);

        /// <summary>Whether a peer's change of the key, or of one sharing its stripe, was heard since the write began: it may have replaced the write, and its event is spent. Asked inside <see cref="Local"/>.</summary>
        public bool Overheard(string of) => owner?.HeardSince(of, began) == true;

        /// <summary>Skipped, and counted as kept, when a background write of the key was issued after this one; <paramref name="whenSuperseded"/> then runs instead, under the same exclusion as a keep.</summary>
        public bool Local<TState>(string of, TState state, Func<TState, bool> set, Func<TState, bool>? whenSuperseded = null, long version = 0)
        {
            if (owner is null)
            {
                return set(state);
            }

            return mine is null ? owner.Apply(of, state, set) : owner.KeepLocal(mine, of, state, set, whenSuperseded, version);
        }

        /// <summary>Whether another write of the key overlapped this one, which took <paramref name="version"/> or none, so that it may be the older of the two. Asked inside <see cref="Local"/>.</summary>
        public bool Overlapped(string of, long version = 0) => owner?._awaited?.Overlapped(of, version) == true;

        /// <summary>Whether what the key holds is built by a background write of a part of it, issued after this write and without it. Asked inside <see cref="Local"/>.</summary>
        public bool Lacked(string of) => mine is not null && owner?.LackedBy(of, mine) == true;

        /// <summary>Tells the version the write took, 0 for none or an outcome that is not known. True when it took none and overlapped another write: a copy that one kept meanwhile may be older than this write.</summary>
        public bool Returned(string of, long version)
        {
            if (version == 0)
            {
                return owner?._awaited?.Unversioned(of) == true;
            }

            if (mine is not null)
            {
                owner?.RecordReturned(of, version);
            }

            return false;
        }
    }

    /// <param name="Coalesce">Whether a newer write of the key may take its place while it waits.</param>
    /// <param name="Publishes">Whether it sends the event.</param>
    /// <param name="Part">Whether it writes only a part of the key's value.</param>
    private readonly record struct Issue(bool Coalesce, bool Publishes, bool Part);

    internal sealed class Awaited() : TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    {
        // Under _gate.
        public HashSet<string>? Superseded;
    }

    private sealed class Job<TState>(TState state, Func<TState, CancellationToken, ValueTask> work, Action<TState>? dropped = null) : IJob
    {
        public ValueTask RunAsync(CancellationToken token) => work(state, token);

        public void Dropped() => dropped?.Invoke(state);
    }

    // A background write in the order; a newer write of the key replaces its job until Taken.
    private sealed class Queued(IJob job, bool coalesce, bool publishes) : TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    {
        public readonly bool Coalesce = coalesce;
        // Under _gate.
        public IJob Job = job;
        public bool Publishes = publishes;
        // Writes that took the job and have not yet made their local write; the job waits for them.
        public int Applying;
        public TaskCompletionSource? Hold;
        public bool Taken;
        // The awaited writes before it whose value is not in what it kept: it wrote only a part of the key, and no whole background write came between. It ends after them.
        public List<Awaited>? Lacked;
    }

    private sealed class Tail
    {
        public readonly Lock Gate = new();
        // Under _gate, except Applied, which is under Gate.
        public Queued? Background;
        public List<Awaited>? Awaited;
        public long Applied;

        // Under _gate: the highest version a write of the key returned while the tail lived, and whether the returns came from more than one epoch of the hash.
        public long MaxReturned;
        public bool Mixed;
    }
}
