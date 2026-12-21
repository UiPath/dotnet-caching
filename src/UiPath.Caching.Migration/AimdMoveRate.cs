using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The adaptive rate of the mover: a rise on green while the unit moves, a halving on amber, a pause on red.</summary>
internal sealed class AimdMoveRate : IMoveRate
{
    /// <summary>The alert code that says the move runs at its start rate for want of admin mode.</summary>
    internal const string AdminUnavailableAlert = "health_admin_unavailable";

    /// <summary>What an operator reads while the client refuses the health read for want of admin mode: the mover holds its start rate and pauses on nothing the read would have judged.</summary>
    internal const string AdminUnavailableDetail = "the health read needs allowAdmin=true or permission to run scripts on the move connection, so the move holds its start rate and the memory, load and latency rules are not evaluated";

    /// <summary>What an operator reads while some nodes refuse the health read and the others are judged: the rate follows the nodes that answered, and the refused ones are not evaluated.</summary>
    internal const string PartialRefusalDetail = "some nodes need allowAdmin=true or permission to run scripts on the move connection for the health read, so they are not evaluated, and the nodes that answered set the pace";

    /// <summary>The prefix of the units the start dry run reads under: a run reads at the start rate in force when it begins and never ramps.</summary>
    internal const string DryUnitPrefix = "dry:";

    private const string RedPause = "red";

    private readonly IKeyMoveHealthSource _health;
    private readonly LastGoodOptions _options;
    private readonly TimeProvider _time;
    private readonly long _origin;
    private readonly MoverLatency? _latency;
    private readonly Lock _lock = new();
    private readonly SemaphoreSlim _refresh = new(1, 1);
    private readonly Flight<KeyMoveHealth> _healthFlight = new();
    private readonly Flight<string?> _memoryFlight = new();
    private readonly Dictionary<string, UnitRate> _units = [with(StringComparer.Ordinal)];
    private readonly HashSet<string> _holdAlerted = [with(StringComparer.Ordinal)];
    private bool _evaluated;
    private TimeSpan _evaluatedAt;
    private KeyMoveHealthState _state = KeyMoveHealthState.Green;
    private string? _memoryPause;
    private string? _readFailure;
    private bool _adminRefused;
    private bool _partialRefused;
    private ReplicaRefusal? _replicaRefusal;
    private TimeSpan _oomUntil;
    private TimeSpan? _globalNext;
    private string? _lastPause;

    public AimdMoveRate(IKeyMoveHealthSource health, IOptionsMonitor<KeyMoveMoverOptions> options, TimeProvider time, MoverLatency? latency = null)
    {
        _health = health ?? throw new ArgumentNullException(nameof(health));
        (_options, _time, _latency) = (LastGoodOptions.Over(options), time ?? throw new ArgumentNullException(nameof(time)), latency);
        _origin = _time.GetTimestamp();
    }

    internal Task HealthObservation => _healthFlight.Current?.Observation ?? Task.CompletedTask;

    internal Task HealthCancellation => _healthFlight.Current?.Cancellation ?? Task.CompletedTask;

    /// <summary>The rate the mover uses with no other source: <c>INFO</c> of the units' nodes, and the mover's own measurements.</summary>
    public static AimdMoveRate CreateDefault(IScanUnits units, IOptionsMonitor<KeyMoveMoverOptions> options, TimeProvider time) =>
        ComposeOver(shared => RedisInfoWatch.Over(units, shared, time), options, time);

    public string? PauseDetail(string unit)
    {
        lock (_lock)
        {
            return CurrentPause(Options(), Elapsed(), _time.GetUtcNow()) == RedPause ? _readFailure : null;
        }
    }

    public string? HoldDetail(string unit)
    {
        lock (_lock)
        {
            if (_adminRefused)
            {
                return _replicaRefusal is { } denied ? ReplicaDetail(denied, "the move holds its start rate") : AdminUnavailableDetail;
            }

            if (!_partialRefused)
            {
                return null;
            }

            return _replicaRefusal is { } partial ? ReplicaDetail(partial, "the nodes that answered set the pace") : PartialRefusalDetail;
        }
    }

    public bool FirstHold(string group)
    {
        lock (_lock)
        {
            return (_adminRefused || _partialRefused) && _holdAlerted.Add(group);
        }
    }

    /// <summary>The current rate of a unit, in keys per second and bytes per second; the start rate for a unit not seen yet.</summary>
    public (double KeysPerSecond, double BytesPerSecond) RateOf(string unit)
    {
        var o = Options();
        lock (_lock)
        {
            var rate = UnitOf(unit, o);
            return (rate.Keys, rate.Bytes);
        }
    }

    public async ValueTask EvaluateAsync(string unit, CancellationToken cancellationToken)
    {
        var o = Options();
        lock (_lock)
        {
            _ = UnitOf(unit, o);
        }

        await RefreshAsync(o, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<string?> PauseReasonAsync(string unit, CancellationToken cancellationToken)
    {
        await EvaluateAsync(unit, cancellationToken).ConfigureAwait(false);
        string? reason;
        lock (_lock)
        {
            reason = CurrentPause(Options(), Elapsed(), _time.GetUtcNow());
            if (reason != _lastPause)
            {
                _lastPause = reason;
                if (reason is not null)
                {
                    RouterTelemetry.CountMoverPaused(reason);
                }
            }
        }

        return reason;
    }

    public void Observed(string unit, MoveResult result, TimeSpan elapsed)
    {
        var o = Options();
        _latency?.Record(elapsed);
        if (string.Equals(result.SkipReason, "timeout", StringComparison.Ordinal))
        {
            _latency?.RecordTimeout();
        }

        lock (_lock)
        {
            if (result.Moved)
            {
                UnitOf(unit, o).Moved = true;
            }
            else if (string.Equals(result.SkipReason, "oom", StringComparison.Ordinal))
            {
                _oomUntil = Elapsed() + o.OomBackoff;
            }
        }
    }

    public void Owe(string unit, long bytes)
    {
        var o = Options();
        lock (_lock)
        {
            UnitOf(unit, o).Debt += bytes;
        }
    }

    public long TakeDebt(string unit)
    {
        var o = Options();
        lock (_lock)
        {
            var rate = UnitOf(unit, o);
            var debt = rate.Debt;
            rate.Debt = 0;
            return debt;
        }
    }

    public void Restart(string unit)
    {
        lock (_lock)
        {
            _units.Remove(unit);
        }
    }

    public void Begin(string unit)
    {
        var o = Options();
        lock (_lock)
        {
            var now = Elapsed();
            var rate = UnitOf(unit, o);
            rate.Next = Max(rate.Next ?? now, now);
            if (o.GlobalKeysPerSecond > 0 || o.GlobalBytesPerSecond > 0)
            {
                _globalNext = Max(_globalNext ?? now, now);
            }
        }
    }

    public TimeSpan Reserve(string unit, int keys, long bytes)
    {
        var o = Options();
        lock (_lock)
        {
            var now = Elapsed();
            var rate = UnitOf(unit, o);
            var unitCost = UnitCost(rate, o, keys, bytes);

            // A queue's first slot begins now, as nothing is known of what ran before it. After that a slot may begin up to its own cost ago, though not before Begin marked the
            // work of the last one, so a unit waits only while it is ahead of its rate, and an idle or held one gains no burst.
            rate.Next = Max(rate.Next ?? now, now - unitCost) + unitCost;
            var unitUntil = rate.Next.Value;
            var until = unitUntil;
            var globalCost = TimeSpan.Zero;
            var globalUntil = TimeSpan.MinValue;
            if (o.GlobalKeysPerSecond > 0 || o.GlobalBytesPerSecond > 0)
            {
                globalCost = Cost(keys, bytes, o.GlobalKeysPerSecond, o.GlobalBytesPerSecond);
                _globalNext = Max(_globalNext ?? now, now - globalCost) + globalCost;
                globalUntil = _globalNext.Value;
                until = Max(until, globalUntil);
            }

            // The reservation keeps its own deadline: the queues' tails move on when others reserve, and this wait does not move with them.
            rate.Pending = new Pending(keys, bytes, unitCost, globalCost, unitUntil, globalUntil);
            return until - now;
        }
    }

    public TimeSpan? Remaining(string unit)
    {
        var o = Options();
        lock (_lock)
        {
            var rate = UnitOf(unit, o);
            if (rate.Pending is not { } pending)
            {
                return TimeSpan.Zero;
            }

            // The reservation is costed again at the rates now in force: a reload or a halving moves the end of the wait by the difference.
            var unitCost = UnitCost(rate, o, pending.Keys, pending.Bytes);
            var globalCost = o.GlobalKeysPerSecond > 0 || o.GlobalBytesPerSecond > 0 ? Cost(pending.Keys, pending.Bytes, o.GlobalKeysPerSecond, o.GlobalBytesPerSecond) : TimeSpan.Zero;
            var unitDelta = unitCost - pending.ReservedUnitCost;
            var globalDelta = globalCost - pending.GlobalCost;
            rate.Next += unitDelta;
            _globalNext += globalDelta;
            pending = pending with { ReservedUnitCost = unitCost, GlobalCost = globalCost, UnitUntil = pending.UnitUntil + unitDelta, GlobalUntil = pending.GlobalUntil + globalDelta };
            rate.Pending = pending;
            var until = pending.UnitUntil;
            if (o.GlobalKeysPerSecond > 0 || o.GlobalBytesPerSecond > 0)
            {
                until = Max(until, pending.GlobalUntil);
            }

            var left = until - Elapsed();
            if (left > TimeSpan.Zero)
            {
                return left;
            }

            rate.Pending = null;
            return TimeSpan.Zero;
        }
    }

    /// <summary>The default rate over any reader of the nodes; the watch, the source and the rate share one validated snapshot of the options.</summary>
    internal static AimdMoveRate Compose(Func<CancellationToken, Task<IReadOnlyList<NodeInfo>>> read, IOptionsMonitor<KeyMoveMoverOptions> options, TimeProvider time) =>
        ComposeOver(shared => new RedisInfoWatch(read, shared, time), options, time);

    private static AimdMoveRate ComposeOver(Func<IOptionsMonitor<KeyMoveMoverOptions>, RedisInfoWatch> watchOver, IOptionsMonitor<KeyMoveMoverOptions> options, TimeProvider time)
    {
        var shared = LastGoodOptions.Over(options);
        var watch = watchOver(shared);
        var latency = new MoverLatency(time);
        return new AimdMoveRate(new RedisInfoHealthSource(watch, latency, shared), shared, time, latency);
    }

    private static Call<T> Start<T>(Func<CancellationToken, ValueTask<T>> work, CancellationToken cancellationToken)
    {
        var source = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        Task<T> task;
        try
        {
            task = work(source.Token).AsTask();
        }
        catch
        {
            source.Dispose();
            throw;
        }

        var call = new Call<T>(task, source);

        // The source goes with the work and its cancellation, not before: the work may still hold its token, and a failure after the timeout is observed here.
        call.Observation = task.ContinueWith(
            static (done, state) =>
            {
                _ = done.Exception;
                ((Call<T>)state!).WorkCompleted();
            },
            call,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        return call;
    }

    private static TimeSpan Max(TimeSpan a, TimeSpan b) => a > b ? a : b;

    // The time the batch costs at the rates; a rate of zero or less is no limit. The validator keeps every rate at or above its floor, so a wait is bounded by one batch at the floor.
    private static TimeSpan Cost(int keys, long bytes, double keysPerSecond, double bytesPerSecond)
    {
        var seconds = Math.Max(keysPerSecond > 0 ? keys / keysPerSecond : 0, bytesPerSecond > 0 ? bytes / bytesPerSecond : 0);
        return seconds > 0 ? TimeSpan.FromSeconds(seconds) : TimeSpan.Zero;
    }

    private static TimeSpan UnitCost(UnitRate rate, KeyMoveMoverOptions o, int keys, long bytes) =>
        Cost(keys, bytes, Math.Min(rate.Keys, o.MaxKeysPerSecond), Math.Min(rate.Bytes, o.MaxBytesPerSecond));

    // What an operator reads when a replica's INFO is refused for good: the replica and the server's own error, and the advice that fits. Permission is advised for any permission error, enabling the command only for a confirmed unknown or disabled one, and nothing for another refusal.
    private static string ReplicaDetail(ReplicaRefusal refusal, string effect) => refusal.Kind switch
    {
        ReplicaRefusalKind.Acl => $"the server denies INFO to the move connection on {refusal.Note}; that node is not evaluated and {effect}. Allow the INFO command for the connection's ACL user; allowAdmin does not change an ACL denial",
        ReplicaRefusalKind.Disabled => $"INFO cannot be run on {refusal.Note}; that node is not evaluated and {effect}. The server does not run the command (disabled, renamed or unknown), which no permission fixes: enable it on that server",
        _ => $"INFO is refused on {refusal.Note}; that node is not evaluated and {effect}",
    };

    // With no health read the rate neither rises nor falls: it is the start rate in force now, so a reload of the start rates reaches a unit that already runs.
    private static void HoldAtStart(UnitRate rate, KeyMoveMoverOptions o, TimeSpan now)
    {
        rate.Keys = Math.Min(o.StartKeysPerSecond, o.MaxKeysPerSecond);
        rate.Bytes = Math.Min(o.StartBytesPerSecond, o.MaxBytesPerSecond);
        rate.LastIncrease = now;
    }

    private static void Step(UnitRate rate, KeyMoveHealthState state, bool held, TimeSpan now, KeyMoveMoverOptions o)
    {
        switch (state)
        {
            case KeyMoveHealthState.Green:
                if (held || !rate.Moved)
                {
                    rate.LastIncrease = now;
                }
                else if (now - rate.LastIncrease >= o.IncreaseInterval)
                {
                    rate.Keys = Math.Min(o.MaxKeysPerSecond, rate.Keys * (1 + o.IncreaseStep));
                    rate.Bytes = Math.Min(o.MaxBytesPerSecond, rate.Bytes * (1 + o.IncreaseStep));
                    rate.LastIncrease = now;
                    RouterTelemetry.CountMoverRateChange("up");
                }

                break;
            case KeyMoveHealthState.Amber:
                rate.Keys = Math.Max(o.MinKeysPerSecond, rate.Keys / 2);
                rate.Bytes = Math.Max(o.MinBytesPerSecond, rate.Bytes / 2);
                rate.LastIncrease = now;
                RouterTelemetry.CountMoverRateChange("down");
                break;
            default:
                rate.LastIncrease = now;
                break;
        }
    }

    private TimeSpan Elapsed() => _time.GetElapsedTime(_origin);

    private KeyMoveMoverOptions Options() => _options.CurrentValue;

    // Callers hold the lock.
    private UnitRate UnitOf(string unit, KeyMoveMoverOptions o)
    {
        if (!_units.TryGetValue(unit, out var rate))
        {
            _units[unit] = rate = new UnitRate { Keys = Math.Min(o.StartKeysPerSecond, o.MaxKeysPerSecond), Bytes = Math.Min(o.StartBytesPerSecond, o.MaxBytesPerSecond), LastIncrease = Elapsed() };
        }

        return rate;
    }

    // Callers hold the lock.
    private string? CurrentPause(KeyMoveMoverOptions options, TimeSpan now, DateTimeOffset wall)
    {
        if (now < _oomUntil)
        {
            return "oom_backoff";
        }

        if (options.Windows.Count > 0 && !options.Windows.Any(w => w.Contains(wall)))
        {
            return "schedule";
        }

        return _memoryPause ?? (_state == KeyMoveHealthState.Green || _state == KeyMoveHealthState.Amber ? null : RedPause);
    }

    private async ValueTask RefreshAsync(KeyMoveMoverOptions o, CancellationToken cancellationToken)
    {
        if (!Due(o.EvaluationInterval))
        {
            return;
        }

        await _refresh.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (!Due(o.EvaluationInterval))
            {
                return;
            }

            var (health, failed, adminRefused) = await ReadHealthAsync(o, cancellationToken).ConfigureAwait(false);
            string? memory = null;

            // A failed health read is red already, and one the client refuses for want of admin mode is refused again by the memory read; a second read adds nothing.
            if (!failed && !adminRefused)
            {
                try
                {
                    memory = await BoundedAsync(_memoryFlight, _health.PauseReasonAsync, o.HealthTimeout, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (!cancellationToken.IsCancellationRequested && ex is not OutOfMemoryException)
                {
                    // The memory rules never fail open: memory that cannot be read is not safe, so the mover waits as on red.
                    health = new KeyMoveHealth(KeyMoveHealthState.Red, "memory unreadable: " + ex.Message);
                    failed = true;
                }
            }

            Apply(health, memory, failed, adminRefused, o);
        }
        finally
        {
            _refresh.Release();
        }
    }

    // The source's answer, or red when it throws, times out, answers null or answers a state that is not defined; only the caller's own cancellation escapes.
    // A read the client refuses for want of admin mode is neither a verdict nor a failure: it is not red, and the rate holds where it is (AdminRefused).
    private async ValueTask<(KeyMoveHealth Health, bool Failed, bool AdminRefused)> ReadHealthAsync(KeyMoveMoverOptions o, CancellationToken cancellationToken)
    {
        try
        {
            var health = await BoundedAsync(_healthFlight, _health.GetHealthAsync, o.HealthTimeout, cancellationToken).ConfigureAwait(false);
            if (health is null)
            {
                return (new KeyMoveHealth(KeyMoveHealthState.Red, "the health source gave no verdict"), true, false);
            }

            return health.State is KeyMoveHealthState.Green or KeyMoveHealthState.Amber or KeyMoveHealthState.Red
                ? (health, false, false)
                : (new KeyMoveHealth(KeyMoveHealthState.Red, $"the health source gave an undefined state {(int)health.State}"), true, false);
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested && ex is not OutOfMemoryException)
        {
            return RedisUtils.IsAdminModeRequired(ex)
                ? (new KeyMoveHealth(KeyMoveHealthState.Green, AdminUnavailableDetail) { Replica = RedisInfoWatch.ReplicaDenial(ex) }, false, true)
                : (new KeyMoveHealth(KeyMoveHealthState.Red, "health unavailable: " + ex.Message), true, false);
        }
    }

    // Waits for the work no longer than the timeout on the rate's clock, whether or not it honours its token. On expiry the work is cancelled, off this gate, and left to finish
    // on its own, its result and its failure ignored; while it runs no second call to the same source is made, and each evaluation reads red at once, so a source that never
    // answers holds neither the refresh gate nor a growing number of tasks.
    private async ValueTask<T> BoundedAsync<T>(Flight<T> flight, Func<CancellationToken, ValueTask<T>> work, TimeSpan timeout, CancellationToken cancellationToken)
    {
        var call = flight.Current;
        if (call is { Finished: false, TimedOut: true })
        {
            throw new TimeoutException("The previous call to the source has not returned.");
        }

        if (call is null || call.Finished)
        {
            call = flight.Current = Start(work, cancellationToken);
        }

        try
        {
            return await call.Task.WaitAsync(timeout, _time, cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException) when (!call.WorkDone)
        {
            call.TimedOut = true;

            // Cancelling runs the callbacks the work registered on its token, which can block: never on this thread, never while the gate is held.
            call.Cancel();
            throw;
        }
    }

    private bool Due(TimeSpan interval)
    {
        lock (_lock)
        {
            return !_evaluated || Elapsed() - _evaluatedAt >= interval;
        }
    }

    private void Apply(KeyMoveHealth health, string? memory, bool failed, bool adminRefused, KeyMoveMoverOptions o)
    {
        var state = health.State;
        lock (_lock)
        {
            var now = Elapsed();
            var partial = !adminRefused && !failed && health.PartialRefusal;
            (_evaluated, _evaluatedAt, _state, _memoryPause, _readFailure, _adminRefused, _partialRefused) = (true, now, state, memory, failed ? health.Reason : null, adminRefused, partial);
            _replicaRefusal = adminRefused || partial ? health.Replica : null;
            if (!adminRefused && !failed && !partial)
            {
                // Only a complete reading with no refusal ends a hold episode: a timeout, a malformed reply or a verdict from the nodes that answered, while others still refuse, does not make the next refusal a new one.
                _holdAlerted.Clear();
            }

            RouterTelemetry.CountMoverHealth(adminRefused ? "admin_unavailable" : state.ToString().ToLowerInvariant());

            // The rate rises only while the unit is moving keys and nothing holds it: a schedule, an OOM backoff, a memory rule or red, or a health read that is not available.
            var held = CurrentPause(o, now, _time.GetUtcNow()) is not null;
            foreach (var (unit, rate) in _units)
            {
                if (adminRefused)
                {
                    // A dry run reads at the start rate in force when it began, and an amber reading slows it until it ends: a refusal does not give back what it lost.
                    if (!unit.StartsWith(DryUnitPrefix, StringComparison.Ordinal))
                    {
                        HoldAtStart(rate, o, now);
                    }
                }
                else
                {
                    Step(rate, state, held, now, o);
                }

                rate.Moved = false;
            }

            // A halving answers every key timed before it, so the p99 is judged again only on keys timed after it, as the CPU and the timeouts are.
            if (state == KeyMoveHealthState.Amber)
            {
                _latency?.Forget();
            }
        }
    }

    private readonly record struct Pending(int Keys, long Bytes, TimeSpan ReservedUnitCost, TimeSpan GlobalCost, TimeSpan UnitUntil, TimeSpan GlobalUntil);

    private sealed class UnitRate
    {
        public double Keys { get; set; }

        public double Bytes { get; set; }

        public TimeSpan LastIncrease { get; set; }

        public TimeSpan? Next { get; set; }

        // The last reservation, kept while its wait runs, so the wait can be costed again.
        public Pending? Pending { get; set; }

        // Bytes published and not yet paid for.
        public long Debt { get; set; }

        // Whether the unit moved a key since the last evaluation.
        public bool Moved { get; set; }
    }

    // The one call to a source that may be outstanding; used under the refresh gate.
    private sealed class Flight<T>
    {
        public Call<T>? Current { get; set; }
    }

    // One call to a source: its work, the cancellation of it, and the source of its token. The call is finished, and a new one may start, only when the work has returned
    // and the callbacks of any cancellation have run; completion, the start of the cancellation and the disposal are decided under one lock.
    private sealed class Call<T>(Task<T> task, CancellationTokenSource source)
    {
        private readonly Lock _gate = new();
        private Task? _cancelling;
        private bool _workDone;

        public Task<T> Task { get; } = task;

        public Task Observation { get; set; } = System.Threading.Tasks.Task.CompletedTask;

        public Task Cancellation
        {
            get
            {
                lock (_gate)
                {
                    return _cancelling ?? System.Threading.Tasks.Task.CompletedTask;
                }
            }
        }

        public bool TimedOut { get; set; }

        public bool WorkDone
        {
            get
            {
                lock (_gate)
                {
                    return _workDone;
                }
            }
        }

        public bool Finished
        {
            get
            {
                lock (_gate)
                {
                    return _workDone && (_cancelling?.IsCompleted ?? true);
                }
            }
        }

        public void Cancel()
        {
            lock (_gate)
            {
                if (_workDone || _cancelling is not null)
                {
                    return;
                }

                _cancelling = System.Threading.Tasks.Task.Run(
                    () =>
                    {
                        try
                        {
                            source.Cancel();
                        }
                        catch (AggregateException ex)
                        {
                            _ = ex;
                        }
                    },
                    CancellationToken.None);
            }
        }

        public void WorkCompleted()
        {
            Task? cancelling;
            lock (_gate)
            {
                _workDone = true;
                cancelling = _cancelling;
            }

            if (cancelling is null)
            {
                source.Dispose();
            }
            else
            {
                _ = cancelling.ContinueWith(static (_, state) => ((CancellationTokenSource)state!).Dispose(), source, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
            }
        }
    }
}
