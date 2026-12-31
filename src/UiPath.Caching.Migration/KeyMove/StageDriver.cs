using System.Collections.Concurrent;
using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The leader's loop for each group: reads the state and the fresh adverts, asks the step logic for the next step, and runs it, checking the lease before every write.</summary>
internal sealed partial class StageDriver(StageDriverServices services, StageDriverOptions options, KeyMoveStateOptions stateOptions, FlagViews flags, ViewStability stability, TimeProvider time)
{
    internal static readonly TimeSpan DirectAlertEvery = TimeSpan.FromMinutes(1);

    private const string AlreadyRunning = "The driver is already running; stop it before it is started again.";

    private readonly ConcurrentDictionary<string, GroupMemory> _memory = new(StringComparer.Ordinal);
    private readonly StandardInventoryFlights _standard = new(services.Data, time);
    private readonly ConcurrentDictionary<string, long> _notified = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, bool> _waitedOnInventory = new(StringComparer.Ordinal);
    private readonly GroupLoops _loops = new();

    internal Action<StepOutcome?>? Stepped { get; init; }

    public static Func<Task<T>> Memoize<T>(Func<CancellationToken, Task<T>> read, CancellationToken cancellationToken)
    {
        Task<T>? task = null;
        return () => task ??= read(cancellationToken);
    }

    /// <summary>Whether nothing reads the move's allowed-keys record any more: the state is back at off. A finished move keeps it, as a failover can take the group back to before its sweep, which reads the record on both servers.</summary>
    public static bool AllowedKeysAreOver(StateRecord state) => state is { State: KeyMoveStates.Off, Durable: true };

    /// <summary>Whether nothing reads the sides' views any more: the move is done and durable. A done record that is not durable is an interrupted close, which the close gate runs again.</summary>
    public static bool ReadsNoSideViews(StateRecord state) => state is { State: KeyMoveStates.Done, Durable: true };

    public void Start(IEnumerable<string> groups, CancellationToken cancellationToken) =>
        _loops.Start(groups, RunAsync, AlreadyRunning, cancellationToken);

    public Task StopAsync() => _loops.StopAsync();

    /// <summary>One step for one group; null when this node does not lead the group or the group has no state.</summary>
    public async Task<StepOutcome?> StepAsync(string group, CancellationToken cancellationToken)
    {
        if (services.Groups is not { } gate)
        {
            return await StepLeaderAsync(group, cancellationToken).ConfigureAwait(false);
        }

        if (!gate.TryEnter(group))
        {
            return null;
        }

        try
        {
            return await StepLeaderAsync(group, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            gate.Exit(group);
        }
    }

    /// <summary>The inventories in flight for the group, finished or not, for tests.</summary>
    internal Task InventoryFlights(string group) =>
        Task.WhenAll(
            _standard.InFlight(group),
            services.Mover is InventoryMoverStatus drain ? drain.Flight(group) : Task.CompletedTask,
            GateScans(group),
            services.Sets?.Flights(group) ?? Task.CompletedTask);

    /// <summary>Whether an in-place inventory of the group runs or finished unread, for tests.</summary>
    internal bool InventoryUnread(string group) =>
        _standard.Unread(group) || (services.Mover is InventoryMoverStatus drain && drain.Unread(group)) || services.Sets?.Unread(group) == true;

    /// <summary>Whether the last step of the group waited on an inventory, for tests.</summary>
    internal bool InventoryWaited(string group) => _waitedOnInventory.ContainsKey(group);

    /// <summary>The look at the views a close takes just before it commits, for tests.</summary>
    internal Task<TransitionResult?> RecheckClose(string group, IReadOnlyList<string> caches, CancellationToken cancellationToken) => RecheckCloseAsync(group, caches, cancellationToken);

    /// <summary>Tells the alerts a step planned, but not its plain conflict while the monitor holds it back: see <see cref="GroupStateMonitor.WithoutPendingConflict"/>.</summary>
    internal void RaiseStepAlerts(string group, IReadOnlyList<StageAlert> alerts) =>
        RaiseAlerts(group, _memory.GetOrAdd(group, _ => new GroupMemory()), services.Monitor?.WithoutPendingConflict(group, alerts) ?? alerts);

    private async Task<StepOutcome?> StepLeaderAsync(string group, CancellationToken cancellationToken)
    {
        _waitedOnInventory.TryRemove(group, out _);
        if (!services.HoldsLease(group))
        {
            stability.Reset(group);
            ForgetViews(group);
            ForgetLeadership(group);
            await ForgetPauseAsync(group).ConfigureAwait(false);
            return null;
        }

        var memory = _memory.GetOrAdd(group, _ => new GroupMemory());
        memory.Term = LeaseTerm(group);
        var (state, unavailable) = await ReadStepStateOrUnavailableAsync(group, cancellationToken).ConfigureAwait(false);
        if (state is not null && !await EvidenceAllowsAsync(group, state).ConfigureAwait(false))
        {
            return null;
        }

        var claimRecovery = await services.Claim.RefreshAsync(group, ClaimStateOf(state, memory), Fence(group), cancellationToken).ConfigureAwait(false);
        if (state is null)
        {
            stability.Reset(group);
            ForgetViews(group);
            KeyMoveTelemetry.RecordSweepPending(group, null);
            if (!unavailable)
            {
                ForgetProgress(group, memory);
            }

            return null;
        }

        await RecordProgressAsync(group, state, memory).ConfigureAwait(false);

        if (claimRecovery != ClaimOutcome.Done)
        {
            services.Evidence?.Mode.Doubt();
            return await WaitForClaimRecoveryAsync(group, state, claimRecovery).ConfigureAwait(false);
        }

        if (state.ContractJournalUnavailable)
        {
            Notify(group, "move_contract_hold_unconfirmed", "The data-side contract journal is unavailable.");
        }

        if (await PausedStateAsync(group, state, cancellationToken).ConfigureAwait(false) is not { } paused)
        {
            return null;
        }

        state = paused;

        if (await ClearInstanceAbandonAsync(group, state, cancellationToken).ConfigureAwait(false) is not { } cleared)
        {
            return null;
        }

        state = cleared;

        await RetireSweepAsync(group, state, cancellationToken).ConfigureAwait(false);
        await DeleteAllowedKeysAsync(group, state, memory, cancellationToken).ConfigureAwait(false);
        await DeliverToleratedAsync(group, state).ConfigureAwait(false);
        var input = await InputAsync(group, state, memory, cancellationToken).ConfigureAwait(false);
        AlertOlderNodes(group, state, input);
        var plan = WithDryRunPause(await StepPlanner.DecideAsync(input, options).ConfigureAwait(false), state, memory);
        if (plan.Kind != StepKind.ColdStart)
        {
            await CompleteSweepAsync(group, state, memory, cancellationToken).ConfigureAwait(false);
        }

        RaiseStepAlerts(group, plan.AlertList);
        var attemptingTransition = plan.Kind is StepKind.Transit or StepKind.Resume;
        // The destination sweep records its own wait, so the step does not clear it first.
        if (!attemptingTransition && plan.Kind != StepKind.SweepDestination)
        {
            await RecordBlockedAsync(group, state, plan).ConfigureAwait(false);
        }

        var result = await ExecuteAsync(group, state, input, plan, memory, cancellationToken).ConfigureAwait(false);
        await FollowEvidenceAsync(group, state, result, memory, cancellationToken).ConfigureAwait(false);
        await RecordTransitionWaitAsync(group, result, attemptingTransition && state.Field(StateFields.Blocked).Length > 0, cancellationToken).ConfigureAwait(false);

        return new StepOutcome(plan, result);
    }

    // A marker of the sweep can appear on the state master before its WAIT succeeds.
    private StateRecord? ClaimStateOf(StateRecord? state, GroupMemory memory) =>
        state is { State: KeyMoveStates.Done } && state.Swept == state.Id && services.CompleteSweep is not null && memory.ConfirmedSweep != state.Id
            ? state with { Swept = string.Empty }
            : state;

    // The retire sweep runs before the step decides, so the retire gate sees what it removed. A sweep that fails is reported and the step goes on: the gate stays closed.
    private async Task RetireSweepAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        if (!state.HasContractHold && !state.ContractJournalUnavailable && services.Sweeper is { } sweeper && MarkerSweeper.Applies(state, SweepMode.Retire))
        {
            try
            {
                await sweeper.SweepAsync(group, state, SweepMode.Retire, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                Notify(group, "retire_sweep_failed", ex.Message);
            }
        }
    }

    private ValueTask ForgetPauseAsync(string group) => services.Pause?.ForgetAsync(group) ?? ValueTask.CompletedTask;

    // The hold this pass writes is read back before the step decides, never taken from the decision; a refused write ends the pass.
    private async Task<StateRecord?> PausedStateAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        if (services.Pause is not { } pause || Fence(group) is not { } fence)
        {
            return state;
        }

        return await pause.RunAsync(group, state, fence, cancellationToken).ConfigureAwait(false) switch
        {
            InstancePassOutcome.Unchanged => state,
            InstancePassOutcome.Written => await ReadStepStateAsync(group, cancellationToken).ConfigureAwait(false),
            _ => null,
        };
    }

    // An instance move has no abandon, so a stored approval or cold marker on its done state is cleared, or a leader that can still abandon would act on it.
    // The pass goes on with the state read back.
    private async Task<StateRecord?> ClearInstanceAbandonAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        const string Approved = StateFields.ApprovalPrefix + ApprovalKinds.Abandon;
        if (state.State != KeyMoveStates.Done || (state.Field(Approved).Length == 0 && state.Field(StateFields.ColdStart).Length == 0) || !IsInstanceGroup(group))
        {
            return state;
        }

        if (await services.Scripts.FieldsAsync(services.Names.State(group), state.Id, [], [Approved, StateFields.ColdStart], Fence(group)).ConfigureAwait(false) != MoveScripts.Written)
        {
            return null;
        }

        Notify(group, "abandon_marker_cleared", $"{group} is an instance move, which has no abandon; its stored abandon approval and cold marker are removed");
        return await ReadStepStateAsync(group, cancellationToken).ConfigureAwait(false);
    }

    // The allowed-keys record of an instance move goes when the state is back at Off, where nothing reads it again.
    // The delete is repeated until it lands, once per state identity.
    private async Task DeleteAllowedKeysAsync(string group, StateRecord state, GroupMemory memory, CancellationToken cancellationToken)
    {
        if (!AllowedKeysAreOver(state) || memory.AllowedCleared == state.Id || !IsInstanceGroup(group) || services.Gates is not { } gates)
        {
            return;
        }

        try
        {
            await gates.AllowedRecords.DeleteAsync(group, cancellationToken).ConfigureAwait(false);
            memory.AllowedCleared = state.Id;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            // The next step deletes it again.
        }
    }

    private async Task CompleteSweepAsync(string group, StateRecord state, GroupMemory memory, CancellationToken cancellationToken)
    {
        if (services.CompleteSweep is not { } sweep || state.State != KeyMoveStates.Done)
        {
            KeyMoveTelemetry.RecordSweepPending(group, null);
            return;
        }

        if (state.Swept == state.Id && memory.ConfirmedSweep == state.Id)
        {
            KeyMoveTelemetry.RecordSweepPending(group, null);
            return;
        }

        // A stored marker is confirmed again by each process, as it can reach the state master before its WAIT succeeds.
        // The confirmation is tried before the age is reported, so a process that starts long after Done raises no alert for a sweep it confirms.
        memory.ConfirmedSweep = null;
        if (await TryConfirmSweepAsync(group, state, sweep, cancellationToken).ConfigureAwait(false))
        {
            memory.ConfirmedSweep = state.Id;
            KeyMoveTelemetry.RecordSweepPending(group, null);
            return;
        }

        var now = time.GetUtcNow().ToUnixTimeMilliseconds();
        var closedAt = state.Field(StateFields.DoneAt);
        if (closedAt.Length == 0)
        {
            closedAt = state.Field(StateFields.Updated);
        }

        var closed = long.TryParse(closedAt, NumberStyles.None, CultureInfo.InvariantCulture, out var stamp) ? stamp : now;
        var age = TimeSpan.FromMilliseconds(Math.Max(0, now - closed));
        KeyMoveTelemetry.RecordSweepPending(group, age);
        if (age >= stateOptions.SweepPendingAlert)
        {
            Notify(group, "sweep_pending", "the in-place sweep is still awaiting confirmation");
        }
    }

    private async Task<bool> TryConfirmSweepAsync(string group, StateRecord state, Func<string, StateRecord, LeaseFence, CancellationToken, Task<bool>> sweep, CancellationToken cancellationToken)
    {
        if (!DoneSweep.Applies(state) || Fence(group) is not { } fence)
        {
            return false;
        }

        try
        {
            return await sweep(group, state, fence, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            Notify(group, "sweep_failed", ex.GetType().Name);
            return false;
        }
    }

    private async Task<StepOutcome> WaitForClaimRecoveryAsync(string group, StateRecord state, ClaimOutcome outcome)
    {
        var conflict = outcome == ClaimOutcome.Refused;
        var reason = conflict ? RouterMoveClaim.ConflictReason : "claim_restore_pending";
        if (conflict && state.HoldOp.Length == 0)
        {
            await services.Scripts.FieldsAsync(services.Names.State(group), state.Id, [(StateFields.HoldOp, reason)], [], Fence(group)).ConfigureAwait(false);
        }

        const string detail = "the move claim could not be restored";
        await RecordGateAsync(group, state, reason, detail).ConfigureAwait(false);
        return new StepOutcome(StepPlan.Wait(reason, detail), null);
    }

    private async Task RecordTransitionWaitAsync(string group, TransitionResult? result, bool hadBlock, CancellationToken cancellationToken)
    {
        if (result is null)
        {
            return;
        }

        var waiting = result.Outcome is TransitionOutcome.BarrierStuck or TransitionOutcome.CommitIncomplete or TransitionOutcome.CommitUncertain;
        if (!waiting && !(hadBlock && result.Outcome == TransitionOutcome.Completed))
        {
            return;
        }

        var detail = KeyMoveGateIds.TransitionBarrier + ":" + (result.Detail ?? "replication_pending");
        if (waiting)
        {
            Notify(group, "stage_pending", detail);
        }

        try
        {
            if (await services.Store.ReadStoredAsync(group, cancellationToken).ConfigureAwait(false) is { } current)
            {
                await RecordBlockedAsync(group, current, waiting ? StepPlan.Wait("stage_pending", detail) : StepPlan.Nothing).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            _ = ex;
        }
    }

    private Task RecordGateAsync(string group, StateRecord state, string code, string detail)
    {
        Notify(group, code, detail);
        return RecordBlockedAsync(group, state, StepPlan.Wait(code, detail));
    }

    private async Task<StateRecord?> ReadStepStateAsync(string group, CancellationToken cancellationToken) =>
        (await ReadStepStateOrUnavailableAsync(group, cancellationToken).ConfigureAwait(false)).State;

    // Unavailable tells a failed read from a removed group: only the second drops the group's progress gauges.
    private async Task<(StateRecord? State, bool Unavailable)> ReadStepStateOrUnavailableAsync(string group, CancellationToken cancellationToken)
    {
        try
        {
            return (await services.Store.ReadForStepAsync(group, detail => Notify(group, "move_contract_hold_unconfirmed", detail), cancellationToken).ConfigureAwait(false), false);
        }
        catch (Exception ex) when (services.Store.Journal is not null && ContractJournal.Unavailable(ex))
        {
            Notify(group, "move_contract_hold_unconfirmed", "The move state is unavailable.");
            return (null, true);
        }
    }

    private async Task RunAsync(string group, CancellationToken cancellationToken)
    {
        try
        {
            while (true)
            {
                try
                {
                    var step = await StepAsync(group, cancellationToken).ConfigureAwait(false);
                    Stepped?.Invoke(step);
                }
                catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
                {
                    // Whatever failed, the group's loop goes on: a leader that stops stepping silently leaves the group where it is.
                    Notify(group, "step_failed", ex.Message);
                }
                catch (Exception) when (cancellationToken.IsCancellationRequested)
                {
                    // Once stop began, a step's fault is the shutdown itself (a cancelled call, a connection already disposed): the loop ends.
                    return;
                }

                await NextStepAsync(group, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Cancellation is the normal way a group's loop stops (a cancelled delay), so it ends quietly.
        }
    }

    // The writes of the group wait while a transition is pending, so the step that tries this leader's own one again comes when the scans it lacked have ended.
    private async Task NextStepAsync(string group, CancellationToken cancellationToken)
    {
        if (_memory.TryGetValue(group, out var memory) && memory.LacksEvidence is { } own && own.Term == LeaseTerm(group))
        {
            if (GateScans(group) is { IsCompleted: false } scans)
            {
                await PendingRecheck.EndAsync(scans, options.StepInterval, time, cancellationToken).ConfigureAwait(false);
                return;
            }

            if (memory.ZeroFor(time) < options.DurRetry)
            {
                await Task.Delay(options.AckInterval, time, cancellationToken).ConfigureAwait(false);
                return;
            }
        }

        await Task.Delay(options.StepInterval, time, cancellationToken).ConfigureAwait(false);
    }

    private Task GateScans(string group) => services.Gates?.InventoryFlights(group) ?? Task.CompletedTask;

    // The start reads the standard count, then the receiving sets, then the instance scans; each stays usable while the next carries the round on.
    private (bool Standard, bool Sets) StartHolds(string group, string stateId)
    {
        var drain = services.Sets is { } sets && sets.Holds(group) ? sets : null;
        var scans = IsInstanceGroup(group) ? services.Gates?.StartSpan(group) : null;
        return StartRound.Chain(_standard.Span(group, stateId), drain?.Span(group, stateId, DrainSides.New), drain is not null, scans, time);
    }

    private async Task<StepInput> InputAsync(string group, StateRecord state, GroupMemory memory, CancellationToken cancellationToken)
    {
        var (source, advertised, fresh, verdict, stable) = await ObserveViewsAsync(group, state, cancellationToken).ConfigureAwait(false);
        var conflict = services.Monitor?.RulesFor(group).Alerts.FirstOrDefault(a => KeyMoveGateIds.IsIdentityConflict(a) || a == "commit_mismatch");
        var zero = memory.DurZeroFor(state, time);
        var mover = services.Mover;
        var drain = Memoize(ct => mover.DrainAsync(group, state, ct), cancellationToken);
        var inventory = Memoize(ct => mover.ResidueInventoryAsync(group, state, ct), cancellationToken);
        var (holdStandard, holdSets) = state.State == KeyMoveStates.Off ? StartHolds(group, state.Id) : default;
        var nodes = Memoize(ct => services.Streams!.ReadNodeListAsync(ct), cancellationToken);

        // Before the step decides, so the wait for an absent node runs while the gates are closed. The drain is wanted by the close and on the way back.
        if (services.Streams is { } streams && state.State == KeyMoveStates.Copied && (state.Direction == MoverPasses.Reverse || fresh.Any(a => a.FlagOf(group) >= 5)))
        {
            await streams.LookAsync(group, state, nodes, cancellationToken).ConfigureAwait(false);
        }

        // Only the start of an instance move judges the count of its destination, and it judges the mode by its own WAIT reading.
        return new StepInput(
            group,
            state,
            fresh,
            advertised,
            verdict,
            stable,
            time.GetUtcNow(),
            zero,
            conflict,
            services.OwnScope,
            stateOptions.StaleAfter(stateOptions.PollInterval),
            services.Facts,
            replicasOnly => services.Preflight.CheckAsync(replicasOnly, cancellationToken, sourceLayoutScripts: services.SourceLayoutScripts?.Invoke(group), drainCaches: services.HoldsDrainCaches?.Invoke(group) == true, destinationConfirms: IsInstanceGroup(group) ? static () => ValueTask.FromResult(true) : null),
            () => _standard.ReadAsync(group, state.Id, cancellationToken, holdStandard, forTolerance: options.Leftovers.Tolerates && !services.Facts.SidesOnInstances(group)),
            drain,
            inventory,
            () => services.Retire is { } gate ? gate.CheckAsync(group, state, cancellationToken) : Task.FromResult(new RetireVerdict(false, 0, Complete: false)),
            services.Sets is { } sets && sets.Holds(group) ? side => sets.LatestResidueAsync(group, state.Id, side, cancellationToken, side == DrainSides.New && holdSets) : null)
        {
            StreamsLeft = services.Streams?.For(group, state, cancellationToken, nodes),
            EarlierGroup = EarlierGroupOf(group, cancellationToken),
            SourceAdvertised = source,
            Evidence = services.Evidence?.Start,
            RetriesOwnTransition = memory.LacksEvidence == (state.Identity, LeaseTerm(group)) && GateScans(group).IsCompleted,
            ConflictDetail = conflict == KeyMoveGateIds.InstanceStateBeforeKeyMove ? services.Monitor?.ConflictDetail(group) : null,
        };
    }

    // Only the groups of an instance move start one after the other.
    private Func<Task<GateFailure?>>? EarlierGroupOf(string group, CancellationToken cancellationToken) =>
        IsInstanceGroup(group) && services.Gates is { } gates
            ? () => InstanceMoveGates.EarlierGroupAsync(gates.EarlierGroupsOf(group), other => services.Store.ReadAsync(other, cancellationToken))
            : null;

    // Everything a step judges by how long it stayed the same.
    private async Task<NodeViews> ObserveViewsAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        var source = await ObserveSourceViewAsync(group, state, cancellationToken).ConfigureAwait(false);
        var advertised = await ReadAdvertsAsync(group, cancellationToken).ConfigureAwait(false);
        var fresh = Fresh(advertised);
        var verdict = flags.Sample(group, fresh, StepPlanner.StageFlagOf(state), state is { State: KeyMoveStates.Copied, Direction: "fwd" } ? 5 : null);
        var observed = stability.Observe(group, advertised, options.AdvertFresh);
        return new NodeViews(source, advertised, fresh, verdict, ObserveDestinationView(group, state, advertised) ?? observed);
    }

    private async Task<IReadOnlyList<NodeAdvert>> ReadAdvertsAsync(string group, CancellationToken cancellationToken)
    {
        try
        {
            return await services.Adverts.ReadAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            stability.Reset(group);
            ForgetViews(group);
            throw;
        }
    }

    // An instance move's gates judge each side's view by how long this leader has seen it unchanged, so every pass feeds them, not only a pass that reaches a gate.
    // A group whose move is done and durable reads nothing more of the sides. A done record that is not durable is an interrupted close, which runs the close gate again.
    // The source is read before the destination, so its read does not age the destination sample the step plans from. The adverts it read go to the
    // planner; null for a group that reads no source view or a read that failed.
    private Task<IReadOnlyList<NodeAdvert>?> ObserveSourceViewAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        if (!IsInstanceGroup(group) || services.Gates is not { } gates)
        {
            return Task.FromResult<IReadOnlyList<NodeAdvert>?>(null);
        }

        if (ReadsNoSideViews(state))
        {
            ForgetViews(group);
            return Task.FromResult<IReadOnlyList<NodeAdvert>?>(null);
        }

        return gates.ObserveSourceAsync(group, cancellationToken);
    }

    // The planner of an instance move takes its stable time from the destination side's tracker, which these passes feed: a node that joined or left, or an advert that lapsed and renewed, between two passes restarts it.
    private TimeSpan? ObserveDestinationView(string group, StateRecord state, IReadOnlyList<NodeAdvert> advertised) =>
        IsInstanceGroup(group) && services.Gates is { } gates && !ReadsNoSideViews(state) ? gates.ObserveDestination(group, advertised) : null;

    private void ForgetViews(string group) => services.Gates?.ForgetViews(group);

    private IReadOnlyList<NodeAdvert> Fresh(IReadOnlyList<NodeAdvert> advertised) => [.. advertised.Where(a => a.Age <= options.AdvertFresh)];

    private LeaseFence? Fence(string group) => services.Fence?.Invoke(group);

    private long LeaseTerm(string group) => services.LeaseTerm?.Invoke(group) ?? 0;

    // Before commit an unconfirmed claim stops the sequence. Other claim steps report the skipped wait.
    private ClaimOutcome Settle(string group, ClaimOutcome outcome)
    {
        if (outcome != ClaimOutcome.DoneUnconfirmed)
        {
            return outcome;
        }

        Notify(group, "wait_skipped", "claim");
        return ClaimOutcome.Done;
    }

    // The alerts the steps raise directly repeat on every step while their cause stands, so each is sent once a minute.
    private void Notify(string group, string code, string detail)
    {
        NoteInventoryWait(group, detail);
        var key = $"{group}|{code}|{StartGates.WithoutTiming(detail)}";
        var now = time.GetTimestamp();
        if (_notified.TryGetValue(key, out var sent) && time.GetElapsedTime(sent, now) < DirectAlertEvery)
        {
            return;
        }

        _notified[key] = now;
        services.Alert?.Invoke(new KeyMoveAlert(group, code, detail));
    }

    // The reasons a step that takes no step waits for, stored for any node to read, and cleared by the step that is taken. Written only when they change.
    private async Task RecordBlockedAsync(string group, StateRecord state, StepPlan plan)
    {
        if (plan.AlertList.Any(alert => alert.Code is StartBlockedAlert or InstanceGateRefusedAlert))
        {
            // A server that gave the evidence before can refuse it now, and a start may see that only as a gate that stays closed.
            services.Evidence?.Mode.Doubt();
        }

        var reasons = plan.Kind is StepKind.None or StepKind.RunDryRun ? string.Join('\n', plan.AlertList.Select(a => $"{a.Code}:{StartGates.WithoutTiming(a.Detail)}").Distinct(StringComparer.Ordinal)) : string.Empty;
        if (reasons == state.Field(StateFields.Blocked))
        {
            return;
        }

        try
        {
            var key = services.Names.State(group);
            _ = reasons.Length == 0
                ? await services.Scripts.FieldsAsync(key, state.Id, [], [StateFields.Blocked, StateFields.BlockedAt], Fence(group)).ConfigureAwait(false)
                : await services.Scripts.FieldsAsync(key, state.Id, [(StateFields.Blocked, reasons), (StateFields.BlockedAt, time.GetUtcNow().ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture))], [], Fence(group)).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            // Only the operator's view of the wait is late; the next step writes it again.
            _ = ex;
        }
    }

    private void NoteInventoryWait(string group, string detail)
    {
        if (detail.Contains(StartGates.InventoryPending, StringComparison.Ordinal))
        {
            _waitedOnInventory[group] = true;
        }
    }

    private void RaiseAlerts(string group, GroupMemory memory, IReadOnlyList<StageAlert> alerts)
    {
        var now = time.GetTimestamp();
        var current = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (var alert in alerts)
        {
            NoteInventoryWait(group, alert.Detail);
            var key = $"{alert.Code}|{StartGates.WithoutTiming(alert.Detail)}";
            var since = memory.Alerted.TryGetValue(key, out var earlier) ? earlier : (long?)null;
            var repeat = since is { } s && RepeatAfter(alert) is { } every && time.GetElapsedTime(s, now) >= every;
            current[key] = since is not null && !repeat ? since.Value : now;
            if (since is null || repeat)
            {
                services.Alert?.Invoke(new KeyMoveAlert(group, alert.Code, alert.Detail));
            }
        }

        memory.Alerted = current;
    }

    // The alerts that stay while their cause stands and are told again: a close below its flag once a day, a wait on a view that is still changing, with the time it has now, once a minute.
    private TimeSpan? RepeatAfter(StageAlert alert)
    {
        if (alert.Code == "flag_below_closed")
        {
            return options.RepeatAlertAfter;
        }

        return StartGates.IsTimed(alert.Detail) ? DirectAlertEvery : null;
    }

    /// <summary>What one look at both node lists of a group showed, and how long the list the step plans from has stayed the same.</summary>
    private sealed record NodeViews(IReadOnlyList<NodeAdvert>? Source, IReadOnlyList<NodeAdvert> Advertised, IReadOnlyList<NodeAdvert> Fresh, FlagVerdict Flags, TimeSpan Stable);

    private sealed class GroupMemory
    {
        private string? _zeroIdentity;
        private long _zeroSince;

        public Dictionary<string, long> Alerted { get; set; } = [];

        public (string Id, long Timestamp)? LastDryRun { get; set; }

        public (string Id, string Detail)? DryRunPause { get; set; }

        public (string State, string Direction, DateTimeOffset? Entered)? Stage { get; set; }

        public string? TotalsDirection { get; set; }

        public string? ConfirmedSweep { get; set; }

        public string? AllowedCleared { get; set; }

        /// <summary>The last scan of the witnessed keys, the state it read, and whether it stands for the scans of the next attempts, so a step does not pay for it on each one.</summary>
        public (string Identity, ExitPrefence Found, bool Stands)? ExitPrefence { get; set; }

        /// <summary>The term of the lease in which the last step began.</summary>
        public long Term { get; set; }

        /// <summary>The pending transition an attempt of this leader left only for gate evidence that comes by itself, and the lease term of the attempt. In that term it does not wait for the retry time; another node may have led since.</summary>
        public (string Identity, long Term)? LacksEvidence { get; set; }

        /// <summary>The durable state whose next transition was put off because its gate evidence would run out within the attempt, and how often.</summary>
        public (string? Identity, int Readings) ShortEvidence { get; set; }

        /// <summary>The replicas the next stage waits for, as last told; null once they answered.</summary>
        public string? ReplicaWait { get; set; }

        public void NoteEvidence(TransitionResult? result, string pending) => LacksEvidence = result is { RetriesAtOnce: true } ? (pending, Term) : null;

        /// <summary>The leader that started a transition that then waited at dur=0 counts the retry time from that start.</summary>
        public void Seed(string identity, TimeProvider time) => (_zeroIdentity, _zeroSince) = (identity, time.GetTimestamp());

        /// <summary>How long the last pending transition seen has been pending.</summary>
        public TimeSpan ZeroFor(TimeProvider time) => time.GetElapsedTime(_zeroSince);

        public TimeSpan? DurZeroFor(StateRecord state, TimeProvider time)
        {
            if (state.Durable)
            {
                (_zeroIdentity, LacksEvidence) = (null, null);
                return null;
            }

            if (_zeroIdentity != state.Identity)
            {
                (_zeroIdentity, _zeroSince, LacksEvidence) = (state.Identity, time.GetTimestamp(), null);
            }

            return time.GetElapsedTime(_zeroSince);
        }
    }
}
