using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

/// <summary>Detached inner-tier writes, at most <c>limit</c> at once, in issue order per key with the awaited ones.</summary>
internal sealed class BackgroundWrites(int limit, TimeSpan drainTimeout, string cacheName, ILogger logger, ICachingTelemetryProvider telemetry, TimeProvider clock, Action<string>? onIssued = null, Action<string>? remove = null)
{
    /// <summary>The mark of a read whose order against the changes is not known: a fill from it is refused.</summary>
    internal const long Untracked = -1;

    /// <summary>In place of <see cref="LastHeard"/> for a write whose peers are not heard yet: it keeps nothing locally.</summary>
    internal const long Unheard = -1;

    private const string FailedEvent = "cache.background_write.failed";
    private const string FillRefusedMetric = "cache.background_write.fill_refused";
    private const string CoalescedMetric = "cache.background_write.coalesced";
    private const string TagCache = "cache.name";
    private const string TagReason = "reason";
    // Keys share counters by stripe; locks are shared by more stripes than counters are, so a cache with many stripes keeps few locks.
    private const int Stripes = 8192;
    private const int StripeLocks = 1024;

    private readonly Lock _gate = new();
    private readonly TelemetryTags<string> _refusedChanged = [new(TagCache, cacheName), new(TagReason, "changed")];
    private readonly TelemetryTags<string> _refusedInFlight = [new(TagCache, cacheName), new(TagReason, "in_flight")];
    private readonly TelemetryTags<string> _refusedUntracked = [new(TagCache, cacheName), new(TagReason, "untracked")];
    private readonly TelemetryTags<string> _coalesced = [new(TagCache, cacheName)];
    private readonly Dictionary<string, Tail> _tails = new(StringComparer.Ordinal);
    private readonly CancellationTokenSource _lifetime = new();
    // Changes per stripe of keys, issued or applied locally or heard from a peer; a fill from a read started before one would put back the older value.
    // Allocated when counting starts, at the first background write or a peer's write being watched for; a cache that needs neither pays nothing.
    private long[] _changes = [];
    // Unordered writes in flight per stripe: the inner tier may change under a read until each ends.
    private int[] _writing = [];
    // The number of the last peer's change heard per stripe, out of one sequence: a write compares it with the last number given as it began.
    private long[] _heard = [];
    private long _lastHeard;
    // The number of the last loss told, on any topic, out of the same sequence.
    private long _lastLoss;
    // Changes applied locally per stripe: one applied while an event is told may have missed it.
    private int[] _applied = [];
    // Losses of events being told, on any topic.
    private int _losing;
    private Lock[] _stripes = [];
    private volatile bool _counting;
    // The write order, from the first background write on.
    private volatile bool _active;
    private int _inFlight;
    private bool _closed;
    private bool _drained;
    private TaskCompletionSource? _idle;
    private Task? _drain;

    private interface IJob
    {
        ValueTask RunAsync(CancellationToken token);
    }

    /// <summary>Whether writes are ordered per key: from the first background write, or <see cref="Activate"/>.</summary>
    public bool Active => _active;

    /// <summary>Whether a background write can ever find a place.</summary>
    public bool TakesAny => limit > 0;

    /// <summary>Whether changes are counted per stripe, so a fill from a read begun before one is refused.</summary>
    public bool Counting => _counting;

    /// <summary>The number of the last peer's change heard. A write takes it before it checks that peers are heard: a topic that ends after the check moves it.</summary>
    public long LastHeard => Volatile.Read(ref _lastHeard);

    internal int InFlight => Volatile.Read(ref _inFlight);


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

    /// <summary>As <see cref="TryReserve()"/>, and true past the limit while a queued write of the key can take the new one in place, which gives the place back; if it no longer can when the write runs, <see cref="Run{TState}(string, TState, Func{TState, bool}, Func{TState, CancellationToken, ValueTask})"/> returns null. <paramref name="publishes"/>: the write sends the event.</summary>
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
            return true;
        }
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
        RunCore(key, state, local, work, true, true);

    /// <summary>As <see cref="Run{TState}(string, TState, Func{TState, bool}, Func{TState, CancellationToken, ValueTask})"/> for a write that sends no event: it never takes the place of one that does.</summary>
    public bool? RunWithoutEvent<TState>(string key, TState state, Func<TState, bool> local, Func<TState, CancellationToken, ValueTask> work) =>
        RunCore(key, state, local, work, true, false);

    /// <summary>As <see cref="Run{TState}(string, TState, Func{TState, bool}, Func{TState, CancellationToken, ValueTask})"/> for a write that is only part of the key's value, which every write of the key must reach the inner tier.</summary>
    public bool RunAppending<TState>(string key, TState state, Func<TState, bool> local, Func<TState, CancellationToken, ValueTask> work) =>
        // Its place is never reserved past the limit, so it is never refused.
        RunCore(key, state, local, work, false, true) ?? false;

    /// <summary>Places an awaited write of the key after the background writes issued before it.</summary>
    /// <param name="heard">The <see cref="LastHeard"/> the write took, or <see cref="Unheard"/>; taken here when null.</param>
    public Turn Enter(string key, long? heard = null)
    {
        var began = heard ?? LastHeard;
        if (!_active)
        {
            return EnterUnordered(key, null, began);
        }

        var mine = new Awaited();
        Task? previous;
        lock (_gate)
        {
            previous = EnterLocked(key, mine);
        }

        return new Turn(this, key, null, mine, previous ?? Task.CompletedTask, began);
    }

    public Turn Enter(IEnumerable<string> keys, long? heard = null)
    {
        var began = heard ?? LastHeard;
        if (!_active)
        {
            return _counting ? EnterUnordered(null, keys as string[] ?? keys.ToArray(), began) : default;
        }

        var all = keys as string[] ?? keys.ToArray();
        var mine = new Awaited();
        List<Task>? pending = null;
        lock (_gate)
        {
            foreach (var key in all)
            {
                if (EnterLocked(key, mine) is { } previous)
                {
                    (pending ??= []).Add(previous);
                }
            }
        }

        return new Turn(this, null, all, mine, pending is null ? Task.CompletedTask : Task.WhenAll(pending), began);
    }

    /// <summary>Writes to the inner tier after the background writes issued before, then keeps locally in that order; <paramref name="before"/> runs first, in the turn. Exceptions leave through the caller.</summary>
    /// <param name="heard">The <see cref="LastHeard"/> the write took, or <see cref="Unheard"/>; taken here when null.</param>
    public ValueTask<TResult> WriteAsync<TState, TWritten, TResult>(string key, TState state, Action<TState>? before, Func<TState, Keeper, ValueTask<TWritten>> write, Func<TState, TWritten, Keeper, TResult> keep, CancellationToken token, long? heard = null) =>
        WriteInTurnAsync(Enter(key, heard), state, before, write, keep, token);

    public ValueTask<TResult> WriteAsync<TState, TWritten, TResult>(IEnumerable<string> keys, TState state, Action<TState>? before, Func<TState, Keeper, ValueTask<TWritten>> write, Func<TState, TWritten, Keeper, TResult> keep, CancellationToken token, long? heard = null) =>
        WriteInTurnAsync(Enter(keys, heard), state, before, write, keep, token);

    /// <summary>For a write that keeps nothing locally, a removal or a refresh.</summary>
    public ValueTask<TResult> WriteAsync<TState, TResult>(string key, TState state, Action<TState>? before, Func<TState, ValueTask<TResult>> write, CancellationToken token) =>
        WriteInTurnAsync(Enter(key), state, before, write, token);

    public ValueTask<TResult> WriteAsync<TState, TResult>(IEnumerable<string> keys, TState state, Action<TState>? before, Func<TState, ValueTask<TResult>> write, CancellationToken token) =>
        WriteInTurnAsync(Enter(keys), state, before, write, token);

    /// <summary>Stops taking writes and waits up to the drain timeout for those running, then cancels them.</summary>
    public Task DrainAsync()
    {
        lock (_gate)
        {
            return _drain ??= DrainOnceAsync();
        }
    }

    public void Drain() => DrainAsync().GetAwaiter().GetResult();

    /// <summary>Taken before an inner read whose value <see cref="Fill"/> may keep locally.</summary>
    public long Mark(string key) => _counting ? Volatile.Read(ref _changes[Stripe(key)]) : Untracked;

    /// <summary>Null, and nothing kept, when the key or one sharing its stripe changed since <paramref name="mark"/>, or a write of the key is in flight; otherwise what <paramref name="set"/> returned.</summary>
    public bool? Fill<TState>(string key, long mark, TState state, Func<TState, bool> set)
    {
        if (!_counting)
        {
            return set(state);
        }

        // Read before counting began: its order is not known.
        if (mark == Untracked)
        {
            FillRefused(_refusedUntracked);
            return null;
        }

        var stripe = Stripe(key);
        TelemetryTags<string> refused;
        lock (StripeLock(stripe))
        {
            if (Volatile.Read(ref _changes[stripe]) != mark)
            {
                refused = _refusedChanged;
            }
            else if (Volatile.Read(ref _writing[stripe]) != 0)
            {
                refused = _refusedInFlight;
            }
            else if (_active && InTails(key))
            {
                // The inner tier may change under a read while a write is in flight; its end moves the count.
                refused = _refusedInFlight;
            }
            else
            {
                return set(state);
            }
        }

        FillRefused(refused);
        return null;
    }

    /// <summary>Keeps the read's value locally as <see cref="Fill{TState}(string, long, TState, Func{TState, bool})"/> does, and calls <paramref name="notKept"/> when a change since <paramref name="mark"/> kept it out.</summary>
    public void Fill<TState>(string key, long mark, TState state, Func<TState, bool> set, Action<TState> notKept)
    {
        if (Fill(key, mark, state, set) is null)
        {
            notKept(state);
        }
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

    /// <summary>A local change of the key that a fill from an earlier read must not undo.</summary>
    /// <param name="onlyCopy">The inner tier does not have the value: it stays while a loss is told, which may be another topic's.</param>
    public bool Apply<TState>(string key, TState state, Func<TState, bool> change, bool onlyCopy = false)
    {
        if (!_counting)
        {
            return change(state);
        }

        var stripe = Stripe(key);
        lock (StripeLock(stripe))
        {
            return ApplyLocked(key, stripe, state, change, onlyCopy);
        }
    }

    /// <summary>A change of the key: a fill from a read begun before it is refused.</summary>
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

    /// <summary>A peer's event is about to reach the key's tokens. One that <paramref name="changes"/> the value refuses what a read or a write begun before it would keep. Returns what <see cref="Told"/> takes.</summary>
    public long Telling(string key, bool changes)
    {
        if (!_counting)
        {
            return 0;
        }

        var stripe = Stripe(key);
        // Taken for every event: a local change in progress ends first, so its token is there to be told.
        lock (StripeLock(stripe))
        {
            if (changes)
            {
                HeardLocked(stripe);
            }

            return _applied[stripe];
        }
    }

    /// <summary>The key's tokens were told. A local change applied meanwhile may have missed the event, or lost to what a token put back: the key is dropped.</summary>
    /// <remarks>A fill does not count: its read began after the event, or it was refused.</remarks>
    public void Told(string key, long telling)
    {
        if (!_counting)
        {
            return;
        }

        var stripe = Stripe(key);
        lock (StripeLock(stripe))
        {
            if (_applied[stripe] != telling || Volatile.Read(ref _losing) != 0)
            {
                DropLocked(key, stripe);
            }
        }
    }

    /// <summary>Changes a peer made that were not heard: nothing a read or a write begun before would keep is kept.</summary>
    public void HeardAll()
    {
        if (!_counting)
        {
            return;
        }

        lock (_gate)
        {
            // Numbered under a lock, so it never goes back.
            _lastLoss = Interlocked.Increment(ref _lastHeard);
        }

        for (var held = 0; held < StripeLocks; held++)
        {
            lock (_stripes[held])
            {
                for (var stripe = held; stripe < Stripes; stripe += StripeLocks)
                {
                    Interlocked.Increment(ref _changes[stripe]);
                    // An event told meanwhile finds it moved.
                    _applied[stripe]++;
                }
            }
        }
    }

    /// <summary>A loss is about to reach every token. It may miss a local change applied until <see cref="Lost"/>, so none stays but an only copy.</summary>
    public void Losing()
    {
        Interlocked.Increment(ref _losing);
        HeardAll();
    }

    public void Lost()
    {
        try
        {
            HeardAll();
        }
        finally
        {
            Interlocked.Decrement(ref _losing);
        }
    }

    public void Failed(string stage) =>
        telemetry.TryTrackEvent(FailedEvent, [new(TagCache, cacheName), new("stage", stage)]);

    internal static int Stripe(string key) => (int)((uint)StringComparer.Ordinal.GetHashCode(key) % Stripes);

    /// <summary>Tells the key's writes in flight which version this one took: a write of the key that returns after it, with a lower version, took its place in the hash earlier.</summary>
    internal void RecordReturned(string key, long version)
    {
        if (version == 0)
        {
            return;
        }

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

    // Under _gate: the tail's last write is waiting, holds a whole value, no awaited write is queued after it, and the new write sends its event if the waiting one does.
    private static bool Replaceable(Tail tail, bool publishes) => tail.Background is { Taken: false, Coalesce: true } queued && (publishes || !queued.Publishes) && tail.Awaited is not { Count: > 0 };

    // Under _gate: makes the element the tail's last and returns what it waits for.
    private static Task? Chain(string key, Tail tail, Queued mine)
    {
        Task? previous;
        if (tail.Awaited is { Count: > 0 } awaited)
        {
            foreach (var each in awaited)
            {
                (each.Superseded ??= new(StringComparer.Ordinal)).Add(key);
            }

            previous = Task.WhenAll(tail.Background is null ? awaited.Select(static t => t.Task) : awaited.Select(static t => t.Task).Append(tail.Background.Task));
        }
        else
        {
            previous = tail.Background?.Task;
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

    /// <summary>A write outside the order, while only changes are counted: its stripes read as written until it ends, and its keep and its end move their counts.</summary>
    private Turn EnterUnordered(string? key, string[]? keys, long began)
    {
        if (!_counting)
        {
            return default;
        }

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

        return new Turn(this, key, keys, null, Task.CompletedTask, began);
    }

    private void LeaveUnordered(string? key, string[]? keys)
    {
        if (key is not null)
        {
            Ended(key);
            return;
        }

        foreach (var each in keys!)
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
    }

    private Lock StripeLock(int stripe) => _stripes[stripe % StripeLocks];

    private void HeardLocked(int stripe)
    {
        Interlocked.Increment(ref _changes[stripe]);
        // Numbered under the lock, so a stripe's number never goes back.
        _heard[stripe] = Interlocked.Increment(ref _lastHeard);
    }

    private bool ApplyLocked<TState>(string key, int stripe, TState state, Func<TState, bool> change, bool onlyCopy)
    {
        Interlocked.Increment(ref _changes[stripe]);
        _applied[stripe]++;
        var applied = change(state);
        if (applied && !onlyCopy && Volatile.Read(ref _losing) != 0)
        {
            remove?.Invoke(key);
        }

        return applied;
    }

    private void DropLocked(string key, int stripe)
    {
        Interlocked.Increment(ref _changes[stripe]);
        _applied[stripe]++;
        remove?.Invoke(key);
    }

    /// <summary>Keeps a write's value. A <paramref name="whole"/> one is dropped instead, and counted as kept, when a peer's change was heard since the write began: no other event will drop it. Fields are laid over a copy that event reached.</summary>
    private bool KeepUnlessHeard<TState>(string key, TState state, Func<TState, bool> set, bool whole, long began, bool refused)
    {
        if (!_counting)
        {
            return set(state);
        }

        var stripe = Stripe(key);
        lock (StripeLock(stripe))
        {
            // A loss may not concern the key, so it does not take a refused value, the only copy.
            var overtaken = began == Unheard ? !refused : whole && (_heard[stripe] > began || (!refused && Volatile.Read(ref _lastLoss) > began));
            if (overtaken)
            {
                DropLocked(key, stripe);
                return true;
            }

            return ApplyLocked(key, stripe, state, set, onlyCopy: refused);
        }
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
            _applied = new int[Stripes];
            _stripes = Enumerable.Range(0, StripeLocks).Select(static _ => new Lock()).ToArray();
            _counting = true;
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

            idle = (_idle ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).Task;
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
            logger.LogWarning("{Cache} closed with {Count} background write(s) still running after {Timeout}; they are cancelled.", cacheName, InFlight, drainTimeout);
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

            await job.RunAsync(_lifetime.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_lifetime.IsCancellationRequested)
        {
            drainCancelled = true;
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "A background write in {Cache} failed.", cacheName);
            Failed("unexpected");
        }
        finally
        {
            // Before the tail goes, so a fill sees either the write in flight or its end.
            Touch(key);
            lock (_gate)
            {
                mine.Taken = true;
                if (_tails.TryGetValue(key, out var tail) && ReferenceEquals(tail.Background, mine))
                {
                    tail.Background = null;
                    RemoveIfDoneLocked(key, tail);
                }

                ReleaseLocked();
            }

            mine.TrySetResult();
        }

        // A deliberate cancel at close, not a failure: logged without its stack.
        if (drainCancelled)
        {
            logger.LogInformation("A background write in {Cache} was cancelled by the drain; its key stays local only.", cacheName);
            Failed("drain_cancelled");
        }
    }

    private bool? RunCore<TState>(string key, TState state, Func<TState, bool> local, Func<TState, CancellationToken, ValueTask> work, bool coalesce, bool publishes)
    {
        Queued? mine = null;
        Queued? replaced = null;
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
                replaced.Job = new Job<TState>(state, work);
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
                mine = new Queued(new Job<TState>(state, work), coalesce, publishes);
                previous = Chain(key, tail, mine);
            }

            started = tail;
            issued = ++tail.Issued;
            Interlocked.Increment(ref _changes[Stripe(key)]);
        }

        if (replaced is not null)
        {
            Coalesced();
        }

        try
        {
            onIssued?.Invoke(key);

            // Two writes of the key can reach the gate out of issue order; the later one's value stands.
            lock (started.Gate)
            {
                if (issued < started.Applied)
                {
                    return true;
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

    private bool KeepLocal<TState>(Awaited mine, string key, TState state, Func<TState, bool> set, Func<TState, bool>? whenSuperseded, long version, bool whole, long began, bool refused)
    {
        Tail? tail;
        lock (_gate)
        {
            _tails.TryGetValue(key, out tail);
        }

        if (tail is null)
        {
            return KeepUnlessHeard(key, state, set, whole, began, refused);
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

            return KeepUnlessHeard(key, state, set, whole, began, refused);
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

        mine.TrySetResult();
    }

    private void LeaveLocked(string key, Awaited mine)
    {
        if (_tails.TryGetValue(key, out var tail) && tail.Awaited?.Remove(mine) == true)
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

    internal readonly struct Turn(BackgroundWrites? owner, string? key, string[]? keys, Awaited? mine, Task previous, long began) : IDisposable
    {
        public Task Previous => previous ?? Task.CompletedTask;

        public Keeper Keeper => new(owner, mine, began);

        public void Dispose()
        {
            if (mine is not null)
            {
                owner?.Leave(key, keys, mine);
            }
            else
            {
                owner?.LeaveUnordered(key, keys);
            }
        }
    }

    /// <summary>What a write's callbacks keep locally and report through; valid only inside them.</summary>
    internal readonly struct Keeper(BackgroundWrites? owner, Awaited? mine, long began, bool refused = false)
    {
        /// <summary>For a value the inner tier refused, the only copy: dropped only when a peer's change of the key was heard, not for a loss or before peers are heard.</summary>
        public Keeper WhenRefused => new(owner, mine, began, refused: true);

        /// <summary>Skipped, and counted as kept, when a background write of the key was issued after this one; <paramref name="whenSuperseded"/> then runs instead, under the same exclusion as a keep. A <paramref name="whole"/> value is dropped when a peer's change was heard since the write began, any value when peers were not heard.</summary>
        public bool Local<TState>(string of, TState state, Func<TState, bool> set, Func<TState, bool>? whenSuperseded = null, long version = 0, bool whole = true)
        {
            if (owner is null)
            {
                return set(state);
            }

            return mine is null ? owner.KeepUnlessHeard(of, state, set, whole, began, refused) : owner.KeepLocal(mine, of, state, set, whenSuperseded, version, whole, began, refused);
        }

        public void Returned(string of, long version)
        {
            if (mine is not null)
            {
                owner?.RecordReturned(of, version);
            }
        }
    }

    internal sealed class Awaited() : TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    {
        // Under _gate.
        public HashSet<string>? Superseded;
    }

    private sealed class Job<TState>(TState state, Func<TState, CancellationToken, ValueTask> work) : IJob
    {
        public ValueTask RunAsync(CancellationToken token) => work(state, token);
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
    }

    private sealed class Tail
    {
        public readonly Lock Gate = new();
        // Under _gate, except Applied, which is under Gate.
        public Queued? Background;
        public List<Awaited>? Awaited;
        public long Issued;
        public long Applied;

        // Under _gate: the highest version a write of the key returned while the tail lived, and whether the returns came from more than one epoch of the hash.
        public long MaxReturned;
        public bool Mixed;
    }
}
