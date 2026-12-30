using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class StageDriver
{
    internal const string ViewsFell = "the views fell before the commit";
    internal const string ClaimRefused = "the move claim refused to open";

    internal const string AllowedKeysNotWritten = "allowed_keys_record_not_written";
    internal const string ReplicaModesNotStored = "replica_modes_not_stored";

    private const string StartBlockedAlert = "start_blocked";
    private const string StagePending = "stage_pending";
    private const string StandardKeysRemain = "standard_keys_remain";
    private const string StandardKeysUnsafe = "standard_keys_unsafe";
    private const string StandardPurgeFailed = "standard_purge_failed";
    private const string DestinationSweepAgain = "destination_sweep:not_cleared";
    private const string DrainDiscarded = "drain_discarded";
    private const string DrainDiscardVoid = "drain_discard_void";
    private const string ExitNotPublishedAlert = "exit_not_published";

    // The start writes the allowed keys it approved to the move's record on both instances before its transition leaves off, so no state past off exists without them and every later node and leader enforces them from the record.
    // The record is never written again: a start that fails after this leaves a record the next off step deletes, and the next start replaces.
    internal static async Task<bool> WriteAllowedKeysAsync(string group, StateTarget target, InstanceMoveGateInput? gate, CancellationToken cancellationToken)
    {
        if (gate is not { AllowedRecords: { } records, ApprovedAllowedKeys: { } approved } ||
            InstanceGateApproval.ClassifyTransition(target.Prev, target.State, target.Direction, target.NPop).Name != "X1")
        {
            return true;
        }

        try
        {
            return await records.WriteAsync(group, target.MoveId ?? target.Ep, approved, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return false;
        }
    }

    /// <summary>The detail of the alert a tolerated start left with its transition, while the state is the one that transition made or a reassert of it; null when there is none.</summary>
    internal static string? ToleratedStandard(StateRecord state) =>
        ToleratedUnder(state) is { } stored ? state.Field(StateFields.StandardTolerated)[(stored.Length + 1)..] : null;

    /// <summary>What a reassert that gives the state of a tolerated start the identity <paramref name="newId"/> stores in <see cref="StateFields.StandardToleratedAs"/>, so the alert that is still owed is raised under it; null when none is owed.
    /// The alert itself is not written again: one the leader raises and removes while the reassert runs stays removed.</summary>
    internal static string? ToleratedAs(StateRecord state, string newId) =>
        ToleratedUnder(state) is { } stored ? $"{stored}:{newId}" : null;

    // A start whose allowed keys are not written gives back the claim it took and stops.
    internal async Task<TransitionResult?> AllowedKeysUnwrittenAsync(string group, StateTarget target, InstanceMoveGateInput? gate, TransitionSpec spec, string token, CancellationToken cancellationToken)
    {
        if (await WriteAllowedKeysAsync(group, target, gate, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        if (spec.TakeClaim)
        {
            await services.Claim.ReleasePendAsync(group, token, cancellationToken).ConfigureAwait(false);
        }

        return new TransitionResult(TransitionOutcome.StateChanged, Detail: AllowedKeysNotWritten);
    }

    // The identity the pending alert was stored under, when the state is that identity or a reassert bound the alert to it.
    private static string? ToleratedUnder(StateRecord state)
    {
        var saved = state.Field(StateFields.StandardTolerated);
        var split = saved.IndexOf(':', StringComparison.Ordinal);
        if (split <= 0)
        {
            return null;
        }

        var stored = saved[..split];
        return stored == state.Id || state.Field(StateFields.StandardToleratedAs) == $"{stored}:{state.Id}" ? stored : null;
    }

    private static bool? CheckedJournal(StateRecord state) => state.ContractJournalChecked ? !state.ContractJournalUnavailable : null;

    // Null when stored; else why not. The swap expects what the gate read, so a mode stored since then stays.
    private static async Task<string?> StoreReplicaModeAsync(ReplicaRules modes, RecordSide side, ReplicaModeChange change, ReplicaModeClaim claim, CancellationToken cancellationToken)
    {
        try
        {
            return await modes.SwapAsync(side, change.Judged, change.Stored, claim, cancellationToken).ConfigureAwait(false) ? null : "changed";
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return ex.GetType().Name;
        }
    }

    private static void CountForceReverse(string group, IReadOnlyList<string>? gates)
    {
        if (gates is not { Count: > 0 })
        {
            return;
        }

        KeyMoveTelemetry.CountExceptionOperation(group, ApprovalKinds.ForceReverse);
        foreach (var gate in gates)
        {
            KeyMoveTelemetry.CountGateOverride(group, gate);
        }
    }

    private static string[] ForceReverseGates(StateRecord state)
    {
        var saved = state.Field(StateFields.ForceReverseGates);
        var prefix = state.Id + ":";
        return saved.StartsWith(prefix, StringComparison.Ordinal) ? saved[prefix.Length..].Split(',', StringSplitOptions.RemoveEmptyEntries) : [];
    }

    private static TransitionSpec SpecForResume(StateRecord state, string? kind, ClaimStatus status, bool recheck)
    {
        var wayBack = kind is "X6" or "X7" || (state is { State: KeyMoveStates.Copying or KeyMoveStates.Copied, Direction: "rev" }) || state.State == KeyMoveStates.Off;
        return new TransitionSpec(
            kind ?? "X12",
            state.State,
            state.Direction,
            state.NPop,
            WayBack: wayBack,
            TakeClaim: kind == "X1" && state.Claim.Length > 0,
            // A resumed cold flip keeps the claim open until its purge has run.
            ReleaseClaim: status == ClaimStatus.Open && state.Field(StateFields.ColdStart).Length == 0,
            RecheckViews: recheck && kind == "X5" && state.Field(StateFields.CommitBegun) != state.Id);
    }

    private static bool IsCleanExitSettle(TransitionResult result) =>
        result is { Outcome: TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleClean };

    // A lost lease is a normal leader change and a contract hold raises its own alert, so neither counts as an exit that failed.
    private static bool IsUnpublishedExit(TransitionResult published) =>
        published.Outcome is not (TransitionOutcome.ExitSettling or TransitionOutcome.Completed or TransitionOutcome.LeaseLost) &&
        !(published.Outcome == TransitionOutcome.BarrierStuck && published.Detail == InstanceTransitionSequence.ContractHoldDetail);

    private static string DryRunPausedGate(string detail) => $"{KeyMoveGateIds.StartDryRun}:paused:{detail}";

    // A start dry run that stopped on a failed health read stays the reason the start waits until a dry run finishes.
    private static StepPlan WithDryRunPause(StepPlan plan, StateRecord state, GroupMemory memory) =>
        plan.Kind == StepKind.RunDryRun && memory.DryRunPause is { } paused && paused.Id == state.Id
            ? plan with { Alerts = [new StageAlert(StartBlockedAlert, DryRunPausedGate(paused.Detail))] }
            : plan;

    // A start that takes the claim records the modes its approval judged, in the state it writes.
    private static (StateTarget Target, SequenceOptions Sequence) CarryingApprovedModes(TransitionSpec spec, StateTarget target, SequenceOptions sequence)
    {
        if (!spec.TakeClaim || sequence.GateApproval is not { Replicas: { } replicas } approval)
        {
            return (target, sequence);
        }

        var modes = StateRecord.FormatApprovedModes(target.Id, replicas.Source.Judged, replicas.Destination.Judged);
        var carrying = target with { Set = [.. target.Set ?? [], (StateFields.ApprovedReplicaModes, modes)] };
        return (carrying, sequence with { GateApproval = approval.Carrying(carrying) });
    }

    private static bool LostItsGrounds(TransitionResult result) =>
        result.Outcome == TransitionOutcome.StateChanged && result.Detail is ViewsFell or ClaimRefused;

    private static bool LeavesPending(TransitionOutcome outcome) =>
        outcome is TransitionOutcome.BarrierStuck or TransitionOutcome.CommitIncomplete or TransitionOutcome.CommitUncertain or TransitionOutcome.ExitSettling;

    private async Task<TransitionResult?> ExecuteAsync(string group, StateRecord state, StepInput input, StepPlan plan, GroupMemory memory, CancellationToken cancellationToken)
    {
        await SideEffectsAsync(group, state, plan, cancellationToken).ConfigureAwait(false);
        if (!services.HoldsLease(group))
        {
            return null;
        }

        return plan.Kind switch
        {
            StepKind.RunDryRun => await RunDryRunAsync(group, state, memory, cancellationToken).ConfigureAwait(false),
            StepKind.Transit => await TransitAsync(group, state, input, plan, memory, cancellationToken).ConfigureAwait(false),
            StepKind.Abandon => await AbandonAsync(group, state, input, cancellationToken).ConfigureAwait(false),
            StepKind.Resume => await ResumePendingAsync(group, state, input, memory, cancellationToken).ConfigureAwait(false),
            StepKind.ColdStart => await ColdStartAsync(group, state, input, cancellationToken).ConfigureAwait(false),
            StepKind.RebuildCaches => await RebuildCachesAsync(group, state, plan, cancellationToken).ConfigureAwait(false),
            StepKind.DiscardSets => await DiscardSetsAsync(group, state, plan).ConfigureAwait(false),
            StepKind.SweepDestination => await SweepDestinationAsync(group, state, cancellationToken).ConfigureAwait(false),
            _ => null,
        };
    }

    // The discard is logged with what it deleted; a set whose count changed voids the approval, which the operator gives again.
    private async Task<TransitionResult?> DiscardSetsAsync(string group, StateRecord state, StepPlan plan)
    {
        if (services.Sets is not { } sets || plan.Discard is not var (side, residue))
        {
            return null;
        }

        var (deleted, isVoid) = await sets.DiscardAsync(group, state, side, residue).ConfigureAwait(false);
        if (deleted > 0)
        {
            KeyMoveTelemetry.CountExceptionOperation(group, ApprovalKinds.DrainDiscard);
            Notify(group, DrainDiscarded, string.Create(CultureInfo.InvariantCulture, $"{side}:deleted={deleted},approved={residue}"));
        }

        if (isVoid)
        {
            Notify(group, DrainDiscardVoid, $"{side}:{residue}");
        }

        return null;
    }

    private async Task<TransitionResult?> RunDryRunAsync(string group, StateRecord state, GroupMemory memory, CancellationToken cancellationToken)
    {
        if (services.DryRun is not { } dryRun || Fence(group) is not { } fence ||
            (memory.LastDryRun is { } last && last.Id == state.Id && time.GetElapsedTime(last.Timestamp) < options.DryRunRetry))
        {
            return null;
        }

        memory.LastDryRun = (state.Id, time.GetTimestamp());
        try
        {
            await dryRun(services.Store, group, state.Id, fence, cancellationToken).ConfigureAwait(false);
            memory.DryRunPause = null;
        }
        catch (DryRunPausedException ex)
        {
            memory.DryRunPause = (state.Id, ex.Message);
            await RecordGateAsync(group, state, StartBlockedAlert, DryRunPausedGate(ex.Message)).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            Notify(group, "start_dry_run_failed", ex.Message);
        }

        return null;
    }

    private async Task SideEffectsAsync(string group, StateRecord state, StepPlan plan, CancellationToken cancellationToken)
    {
        if (!services.HoldsLease(group))
        {
            return;
        }

        if (plan.AutoHoldSet is { } reason)
        {
            await services.Store.SetHoldAsync(group, HoldKind.Automatic, reason, Fence(group)).ConfigureAwait(false);
        }
        else if (plan.AutoHoldClear)
        {
            await services.Store.ClearAutomaticHoldAsync(group, Fence(group)).ConfigureAwait(false);
        }

        if (plan.AllAck)
        {
            // The canary's start time is stored with the acknowledgement itself, so one never exists without the other.
            long? t3 = state.State == KeyMoveStates.Copying ? time.GetUtcNow().ToUnixTimeMilliseconds() : null;
            await services.Store.AllAckAsync(group, state.Id, Fence(group), t3).ConfigureAwait(false);
        }

        if (plan.FieldList.Count > 0)
        {
            await services.Scripts.FieldsAsync(services.Names.State(group), state.Id, plan.FieldList, [], Fence(group)).ConfigureAwait(false);
        }

        cancellationToken.ThrowIfCancellationRequested();
    }

    // The repair in preparing or switching uses the cache set fresh nodes agree on. Every node acknowledges the new identity before the switch to copying.
    private async Task<TransitionResult?> RebuildCachesAsync(string group, StateRecord state, StepPlan plan, CancellationToken cancellationToken)
    {
        if (services.Upkeep is null || plan.Caches is null)
        {
            return null;
        }

        var sequence = new SequenceOptions(Ledger: services.Ledger, HoldsLease: () => services.HoldsLease(group), Fence: Fence(group), ContractJournalAvailable: CheckedJournal(state));
        return await services.Upkeep.RebuildAsync(group, state, plan.Caches, sequence, cancellationToken).ConfigureAwait(false);
    }

    private async Task<TransitionResult?> TransitAsync(string group, StateRecord state, StepInput input, StepPlan plan, GroupMemory memory, CancellationToken cancellationToken)
    {
        var spec = plan.Spec!;
        if (spec.Pre != PreStep.None && services.Sequence.CheckPreparation(state, spec.State, spec.Direction) is { } blocked)
        {
            return blocked;
        }

        if (!await PrepareAsync(group, state, spec, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        var (scanned, early) = await ScanBeforeCheckpointAsync(group, state, spec, memory, cancellationToken).ConfigureAwait(false);
        if (await StillPlannedAsync(group, state, plan, scanned, memory, cancellationToken).ConfigureAwait(false) is not { } current)
        {
            return null;
        }

        var prefence = early ?? await ExitPrefenceAsync(group, state, input, spec, memory, cancellationToken).ConfigureAwait(false);
        var gate = await GateInputAsync(group, input, cancellationToken).ConfigureAwait(false);
        if (await ClaimForTransitAsync(group, state, input, spec, gate, cancellationToken).ConfigureAwait(false) is not { } token)
        {
            return null;
        }

        var ep = state.Ep + 1;
        var target = CreateTransitTarget(group, state, spec, token, ep, current);
        if (await ApproveTransitAsync(group, state, gate, target, SequenceFor(group, spec, token, ep, state), spec, token, cancellationToken).ConfigureAwait(false) is not { } sequence)
        {
            return null;
        }

        if (await ReplicaModesUnstoredAsync(group, state, sequence.GateApproval?.Replicas, token, cancellationToken).ConfigureAwait(false) is { } unstored)
        {
            return unstored;
        }

        (target, sequence) = CarryingApprovedModes(spec, target, sequence);

        if (await AllowedKeysUnwrittenAsync(group, target, gate, spec, token, cancellationToken).ConfigureAwait(false) is { } unwritten)
        {
            return unwritten;
        }

        var result = await RunTransitAsync(group, state, target, sequence, prefence, spec.WayBack, cancellationToken).ConfigureAwait(false);
        if (LostItsGrounds(result))
        {
            return await AbandonAsync(group, state with { Ep = ep, Id = target.Id, Durable = false, Prev = target.Prev, State = spec.State, Direction = spec.Direction, Claim = token }, input, cancellationToken).ConfigureAwait(false);
        }

        if (result.Outcome == TransitionOutcome.Completed)
        {
            CountForceReverse(group, current.OverriddenGates);
            await RaiseCommitAlertsAsync(group, current, target.Id).ConfigureAwait(false);
            await AfterCompletedAsync(group, spec, token, ep, target.Id, cancellationToken).ConfigureAwait(false);
        }
        else if (LeavesPending(result.Outcome))
        {
            var pending = $"{ep}:{target.Id}";
            memory.Seed(pending, time);
            memory.NoteEvidence(result, pending);
        }

        return result;
    }

    // Stored after the pend, since the end of an earlier move removes the modes only while no claim is live, and before every write that follows them.
    private async Task<TransitionResult?> ReplicaModesUnstoredAsync(string group, StateRecord state, (ReplicaModeChange Source, ReplicaModeChange Destination)? judged, string token, CancellationToken cancellationToken)
    {
        if (judged is not var (source, destination) || services.Replicas is not { } modes)
        {
            return null;
        }

        var unstored = new TransitionResult(TransitionOutcome.StateChanged, Detail: ReplicaModesNotStored);
        var claim = new ReplicaModeClaim(group, ClaimGrammar.Pending, token);
        (RecordSide Side, ReplicaModeChange Change)[] sides = [(RecordSide.Src, source), (RecordSide.Dst, destination)];
        foreach (var (side, change) in sides)
        {
            // A node that stalled past its lease writes nothing more: the move may be another leader's by now.
            if (!services.HoldsLease(group))
            {
                return unstored;
            }

            if (await StoreReplicaModeAsync(modes, side, change, claim, cancellationToken).ConfigureAwait(false) is { } error)
            {
                await services.Claim.ReleasePendAsync(group, token, cancellationToken).ConfigureAwait(false);
                await RecordGateAsync(group, state, StartBlockedAlert, $"{KeyMoveGateIds.InstanceReplicaEvidence}:{SideCapabilities.Label(side)}:not_stored:{error}").ConfigureAwait(false);
                return unstored;
            }
        }

        foreach (var (side, _) in sides.Where(stored => stored.Change.Judged == ReplicaMode.Unconfirmed))
        {
            Notify(group, InstanceWitness.ReplicaUnconfirmed, $"{SideCapabilities.Label(side)}: no replica confirmed a write or the server refuses WAIT, a failover can lose the last writes of the move; to confirm, allow WAIT for the user before a new start");
        }

        return null;
    }

    private async Task RaiseCommitAlertsAsync(string group, StepPlan plan, string id)
    {
        foreach (var alert in plan.CommitAlertList)
        {
            services.Alert?.Invoke(new KeyMoveAlert(group, alert.Code, alert.Detail));
        }

        if (plan.CommitAlertList.Any(a => a.Code == StartGates.StandardTolerated))
        {
            await ClearToleratedAsync(group, id).ConfigureAwait(false);
        }
    }

    // A tolerated start left its alert in the state with its transition. Whoever sees the state durable and the field still there raises it before the step goes on, so a leader that went away between the commit and the alert, or a commit that was uncertain, still gets it raised before the purge.
    // The field is cleared once raised, so it is raised again only when the leader fails between the two.
    private async Task DeliverToleratedAsync(string group, StateRecord state)
    {
        if (!state.Durable || !services.HoldsLease(group) || ToleratedStandard(state) is not { } detail)
        {
            return;
        }

        services.Alert?.Invoke(new KeyMoveAlert(group, StartGates.StandardTolerated, detail));
        await ClearToleratedAsync(group, state.Id).ConfigureAwait(false);
    }

    private async Task ClearToleratedAsync(string group, string id)
    {
        try
        {
            await services.Scripts.FieldsAsync(services.Names.State(group), id, [], [StateFields.StandardTolerated, StateFields.StandardToleratedAs], Fence(group)).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            // The next step raises it again.
        }
    }

    // A pre-step or a scan of the keys can take minutes on a large group: a hold or a flag change that landed meanwhile calls the step off, and the next pass plans again.
    // A step that goes on commits what is planned now, since a gate that failed only meanwhile is overridden by this plan and not by the first one.
    private async Task<StepPlan?> StillPlannedAsync(string group, StateRecord state, StepPlan plan, bool scanned, GroupMemory memory, CancellationToken cancellationToken)
    {
        var spec = plan.Spec!;
        if (!scanned && (spec.Pre == PreStep.None || spec.WayBack))
        {
            return plan;
        }

        if (await ReadStepStateAsync(group, cancellationToken).ConfigureAwait(false) is not { } current || current.Ep != state.Ep || current.Id != state.Id)
        {
            return null;
        }

        var again = await StepPlanner.DecideAsync(await InputAsync(group, current, memory, cancellationToken).ConfigureAwait(false), options).ConfigureAwait(false);
        if (again is not { Kind: StepKind.Transit, Spec: { } next } || next.Code != spec.Code || next.State != spec.State || next.Direction != spec.Direction)
        {
            return null;
        }

        RaiseStepAlerts(group, again.AlertList);
        return again;
    }

    private async Task<string?> ClaimForTransitAsync(string group, StateRecord state, StepInput input, TransitionSpec spec, InstanceMoveGateInput? gate, CancellationToken cancellationToken)
    {
        if (!spec.TakeClaim)
        {
            return state.Claim;
        }

        if (IsInstanceGroup(group) && !await InstanceStartAllowedAsync(group, state, input, gate, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        return await AcquireClaimAsync(group, state, cancellationToken).ConfigureAwait(false);
    }

    private async Task<SequenceOptions?> ApproveTransitAsync(string group, StateRecord state, InstanceMoveGateInput? gate, StateTarget target, SequenceOptions sequence, TransitionSpec spec, string token, CancellationToken cancellationToken)
    {
        if (gate is null)
        {
            return sequence;
        }

        if (await ApproveInstanceAsync(group, state, gate, target, sequence, cancellationToken).ConfigureAwait(false) is { } approved)
        {
            return approved;
        }

        // A start refused after its PEND drops that pend on both instances; the admission baselines of its token stay.
        if (spec.TakeClaim)
        {
            await services.Claim.ReleasePendAsync(group, token, cancellationToken).ConfigureAwait(false);
        }

        return null;
    }

    // A two-copy stage that enters another one gets a new checkpoint, which needs a scan of every witnessed key. The writes of the group wait from the pending state on, so the scan runs before it.
    // The checkpoint takes the pair only while both generations are still those of the scan, and scans the keys itself otherwise, so a step that was put off can use it again.
    private async Task<(bool Ran, GenerationPair? Pair)> ScanBeforeCheckpointAsync(string group, StateRecord state, TransitionSpec spec, GroupMemory memory, CancellationToken cancellationToken)
    {
        if (services.Sequence is not IStagedExitSequence staged || !InstanceWitness.IsTwoCopyStage(state.State, state.Direction) ||
            !InstanceWitness.IsCheckpointEntry(spec.State, spec.Direction, state.State, state.Direction))
        {
            return (false, null);
        }

        // One read that failed among many keys is no reason to scan them all behind closed writes.
        var (ran, pair) = await ScanKeysAsync(staged, group, state, null, memory, cancellationToken).ConfigureAwait(false);
        return pair is null ? (true, (await ScanKeysAsync(staged, group, state, null, memory, cancellationToken).ConfigureAwait(false)).Pair) : (ran, pair);
    }

    // The exit's witness scan grows with the key count and would spend the gate approval, so it runs before the approval, once per Copied identity.
    // A pair it read is used only while both exit fences still carry it, so a later generation change costs a scan in the settle, never a wrong one.
    private async Task<GenerationPair?> ExitPrefenceAsync(string group, StateRecord state, StepInput input, TransitionSpec spec, GroupMemory memory, CancellationToken cancellationToken)
    {
        if (services.Sequence is not IStagedExitSequence exits || !IsStagedExit(state, spec.State, spec.Direction))
        {
            return null;
        }

        // A scan that could not read a key runs again on the next attempt, since an unreadable server or a failover may clear by then.
        var gate = await GateInputAsync(group, input, cancellationToken).ConfigureAwait(false);
        return (await ScanKeysAsync(exits, group, state, gate, memory, cancellationToken).ConfigureAwait(false)).Pair;
    }

    // With many keys the scan takes longer than an advert lives. Two reads of a node list that far apart do not show that it stayed the same, so the step reads the lists on until the scan ends.
    // The gate of a close judges how long both node lists have shown its flag, in a history of its own, so that one goes on too.
    // A failover since the last clean scan of the state makes its pair useless for good, so then the keys are scanned again here and not behind closed writes.
    // Reads of the generations alone can take that long as well, and what the step saw meanwhile asks for a new plan just as after a scan.
    private async Task<(bool Ran, GenerationPair? Pair)> ScanKeysAsync(IStagedExitSequence staged, string group, StateRecord state, InstanceMoveGateInput? gate, GroupMemory memory, CancellationToken cancellationToken)
    {
        var known = memory.ExitPrefence is { } last && last.Identity == state.Identity ? memory.ExitPrefence : null;
        ExitPrefence? kept = known is { Stands: true } ? known.Value.Found : null;

        // The scan ends with the token too, so a stopped driver leaves none behind.
        var scan = staged.ReadExitPrefenceAsync(group, state, cancellationToken, kept);
        var looked = false;
        while (!await PendingRecheck.EndAsync(scan, options.AdvertFresh / 3, time, CancellationToken.None).ConfigureAwait(false))
        {
            looked = true;
            try
            {
                await (gate is null ? Task.CompletedTask : PendingRecheck.ObserveViewsAsync(gate, group, cancellationToken)).ConfigureAwait(false);
                await ObserveViewsAsync(group, state, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // The failed read started the views over, and the step is judged by them once the scan has ended.
            }
        }

        if (await scan.ConfigureAwait(false) is not { } found)
        {
            return (true, null);
        }

        // A lost write stays lost until the settle, and a scan of it on every attempt would outlast the evidence of the gate each time. A write in flight can look lost once, so the second scan decides.
        memory.ExitPrefence = (state.Identity, found, found.Clean || known?.Found == found);
        return (looked || kept != found, found.CleanPair);
    }

    // A two-copy exit goes through its fences and settle, and the confirmation after a clean settle commits it.
    private async Task<TransitionResult> RunTransitAsync(
        string group, StateRecord state, StateTarget target, SequenceOptions sequence, GenerationPair? prefence, bool wayBack, CancellationToken cancellationToken)
    {
        if (services.Sequence is not IStagedExitSequence exits || !IsStagedExit(state, target.State, target.Direction))
        {
            // A forward step is refused at its publication once a hold is set; the way back never waits for one.
            var expected = StateExpectation.Holding(state.Ep, state.Id, 1) with { Unheld = !wayBack };
            return await services.Sequence.RunAsync(group, expected, target, sequence with { WitnessScan = prefence }, cancellationToken).ConfigureAwait(false);
        }

        var published = await exits.PublishExitAsync(group, state, target, sequence, prefence, cancellationToken).ConfigureAwait(false);
        if (IsUnpublishedExit(published))
        {
            Notify(group, ExitNotPublishedAlert, $"{published.Outcome}:{published.Detail}");
        }

        return IsCleanExitSettle(published)
            ? await exits.ConfirmExitAsync(group, sequence, cancellationToken).ConfigureAwait(false)
            : published;
    }

    private bool IsStagedExit(StateRecord state, string target, string direction) =>
        services.Sequence is IStagedExitSequence && InstanceWitness.IsTwoCopyStage(state.State, state.Direction) && !InstanceWitness.IsTwoCopyStage(target, direction);

    // The sweep after a reverse exit runs again on the next step until one destination generation covers it.
    private async Task<TransitionResult?> SweepDestinationAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        if (services.Sequence is not IStagedExitSequence exits || await GuardAsync(group, state.Id).ConfigureAwait(false) is not { } guard)
        {
            return null;
        }

        try
        {
            if (!await exits.SweepDestinationAsync(group, state.Id, ct => services.Data.PurgeStandardAsync(group, guard, ct), guard.Fence, () => services.HoldsLease(group), cancellationToken).ConfigureAwait(false))
            {
                await RecordGateAsync(group, state, StagePending, DestinationSweepAgain).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is PurgeRefusedException or RedisException or TimeoutException)
        {
            await RecordGateAsync(group, state, StagePending, $"destination_sweep:{ex.Message}").ConfigureAwait(false);
        }

        return null;
    }

    private async Task<string?> AcquireClaimAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        if (!await services.Sequence.CanActivateClaimAsync(group, services.Claim.BindsPublication, cancellationToken).ConfigureAwait(false))
        {
            await RecordGateAsync(group, state, StartBlockedAlert, $"{KeyMoveGateIds.StartClaimAvailable}:{KeyMoveGateIds.GuardedActivationUnavailable}").ConfigureAwait(false);
            return null;
        }

        if (!await services.Claim.CanBindPublicationAsync(group, cancellationToken).ConfigureAwait(false))
        {
            await RecordGateAsync(group, state, StartBlockedAlert, $"{KeyMoveGateIds.StartClaimAvailable}:{KeyMoveGateIds.ClaimPrimarySplit}").ConfigureAwait(false);
            return null;
        }

        // Persist the token before PEND so a retry recognizes a write whose reply was lost.
        if (await services.Claim.AcquireTokenAsync(group, Fence(group), cancellationToken).ConfigureAwait(false) is not { } token)
        {
            await RecordGateAsync(group, state, StartBlockedAlert, $"{KeyMoveGateIds.StartClaimAvailable}:claim_token").ConfigureAwait(false);
            return null;
        }

        var pended = Settle(group, await services.Claim.PendAsync(group, token, services.Facts.ClaimDescriptor(group), Fence(group), cancellationToken).ConfigureAwait(false));
        if (pended == ClaimOutcome.Done)
        {
            return token;
        }

        var reason = pended == ClaimOutcome.Refused ? "claim_held" : "claim_unavailable";
        await RecordGateAsync(group, state, StartBlockedAlert, $"{KeyMoveGateIds.StartClaimAvailable}:{reason}").ConfigureAwait(false);
        return null;
    }

    private StateTarget CreateTransitTarget(string group, StateRecord state, TransitionSpec spec, string token, long ep, StepPlan plan)
    {
        var id = MoveScripts.NewNonce();
        var (generationSet, generationClear) = Generations.Of(spec.Binding, state, id);
        // Keep the gates and the alert of a tolerated start with the transition so a new leader can count the same overrides and raise the alert once the transition is durable.
        // The alert is kept without key names, which only the alert raised at the commit carries.
        var fields = new List<(string Field, string Value)>(generationSet);
        if (plan.OverriddenGates is { Count: > 0 } overriddenGates)
        {
            fields.Add((StateFields.ForceReverseGates, $"{id}:{string.Join(',', overriddenGates)}"));
        }

        if (plan.CommitAlertList.FirstOrDefault(a => a.Code == StartGates.StandardTolerated) is { } tolerated)
        {
            fields.Add((StateFields.StandardTolerated, $"{id}:{tolerated.RecordedDetail}"));
        }

        var clear = new List<string>(spec.TakeClaim ? [StateFields.PendToken, StateFields.PendUncertain, .. generationClear] : generationClear);
        if (spec.Code == "X1")
        {
            // A start decides what the purge before copying may delete, whoever leads by then: it stores the rules of the keys it accepted, or that it accepted none, over what an earlier start left, and starts their count again.
            // It always stores one of the two, so a state that holds neither was not written by this start and its purge deletes nothing. A start that accepted none leaves no rules, which a leader of an earlier build reads as it always did.
            clear.AddRange([StateFields.StandardPurged, StateFields.StandardReserve, StateFields.StandardToleratedAs]);
            if (plan.StandardRules is { } rules)
            {
                fields.Add((StateFields.StandardRules, rules));
                clear.Add(StateFields.StandardNoCount);
            }
            else
            {
                fields.Add((StateFields.StandardNoCount, PurgeRules.NoCount));
                clear.Add(StateFields.StandardRules);
            }
        }

        var target = new StateTarget(
            spec.State,
            spec.Direction,
            spec.NPop,
            ep,
            id,
            StateRecord.FormatPrev(state.State, state.Direction, state.NPop, state.Ep, state.Id),
            time.GetUtcNow().ToUnixTimeMilliseconds(),
            MoveId: spec.NewMoveId ? ep : null,
            Claim: spec.TakeClaim ? token : null,
            Move: spec.TakeClaim ? services.Facts.ClaimDescriptor(group) : null,
            Clear: clear,
            Set: fields);
        return spec.Code == "X1" && services.Evidence is { } evidence ? WiredEvidence.Bind(target, evidence.Simple, state) : target;
    }

    private SequenceOptions SequenceFor(string group, TransitionSpec spec, string token, long ep, StateRecord state)
    {
        var release = spec.ReleaseClaim && token.Length > 0 ? $"{token}:{ep}:{KeyMoveStates.Off}" : string.Empty;

        // A cold flip that a resume repeats keeps the guard its first run had.
        var guarded = spec.TakeClaim || IsGuardedColdFlip(state, token);
        return new SequenceOptions(
            WayBack: spec.WayBack,
            Release: release,
            Ledger: services.Ledger,
            HoldsLease: () => services.HoldsLease(group),
            Fence: Fence(group),
            BeforeCommit: BeforeCommitFor(group, spec, token, state),
            BeforeDurable: release.Length == 0 ? null : ct => CertifyAsync(group, token, ep, ct),
            AfterMarker: guarded ? (marker, ct) => services.Claim.CommitGuardAsync(group, token, marker, ct) : null,
            ContractJournalAvailable: CheckedJournal(state),
            BindClaimPublication: guarded && services.Claim.BindsPublication);
    }

    private Func<CancellationToken, Task<TransitionResult?>>? BeforeCommitFor(string group, TransitionSpec spec, string token, StateRecord state)
    {
        Func<CancellationToken, Task<TransitionResult?>>? beforeCommit = null;
        if (spec.TakeClaim)
        {
            var restore = services.Claim.BindsPublication && state is { State: KeyMoveStates.Preparing, Durable: false } && state.Claim == token;
            beforeCommit = async ct => await services.Claim.OpenAsync(group, token, restore, Fence(group), ct).ConfigureAwait(false) switch
            {
                ClaimOutcome.Done => await ApprovedModesUnheldAsync(group, token, ct).ConfigureAwait(false),
                ClaimOutcome.DoneUnconfirmed => new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "the move claim OPEN could not be verified"),
                ClaimOutcome.Refused => new TransitionResult(TransitionOutcome.StateChanged, Detail: ClaimRefused),
                _ => new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "the move claim could not be opened"),
            };
        }
        else if (IsGuardedColdFlip(state, token))
        {
            // A new leader or a restart has no reopen of its own, so the resume reopens before the marker guard needs it.
            beforeCommit = async ct => await services.Claim.ReopenAsync(group, token, Fence(group), ct).ConfigureAwait(false) switch
            {
                ClaimOutcome.Done => null,
                ClaimOutcome.Refused => new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "the move claim is live on the other instance"),
                _ => new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "the move claim could not be reopened"),
            };
        }
        else if (spec.RecheckViews)
        {
            beforeCommit = ct => RecheckCloseAsync(group, state.CacheIds, ct);
        }

        return beforeCommit;
    }

    // Null when each side approved as confirmed is stored so. A leader that stalled before the open may have lowered it, and no swap on a pend lands after it.
    private async Task<TransitionResult?> ApprovedModesUnheldAsync(string group, string token, CancellationToken cancellationToken)
    {
        if (services.Replicas is not { } modes ||
            await services.Store.ReadAsync(group, cancellationToken).ConfigureAwait(false) is not { UncommittedApprovedModes: { } approved } state)
        {
            return null;
        }

        var unheld = new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "the approved replica modes could not be checked under the open claim");
        var claim = new ReplicaModeClaim(group, ClaimGrammar.Open, token) { Approval = new(state.Id, state.Field(StateFields.ApprovedReplicaModes)) };
        foreach (var (side, mode) in new[] { (RecordSide.Src, approved.Source), (RecordSide.Dst, approved.Destination) })
        {
            try
            {
                // Only ever raised: a stored confirmed may have been proven since the approval.
                if (mode != ReplicaMode.Confirmed)
                {
                    continue;
                }

                if (!await RaiseApprovedModeAsync(modes, side, claim, cancellationToken).ConfigureAwait(false))
                {
                    return unheld;
                }
            }
            catch (Exception ex) when (ex is RedisException or TimeoutException)
            {
                return unheld;
            }
        }

        return null;
    }

    private async Task<bool> RaiseApprovedModeAsync(ReplicaRules modes, RecordSide side, ReplicaModeClaim claim, CancellationToken cancellationToken)
    {
        var stored = await modes.ReadAsync(side, cancellationToken).ConfigureAwait(false);
        if (stored == ReplicaMode.Confirmed)
        {
            return true;
        }

        return services.HoldsLease(claim.Group) && await modes.SwapAsync(side, ReplicaMode.Confirmed, stored, claim, cancellationToken).ConfigureAwait(false);
    }

    private bool IsGuardedColdFlip(StateRecord state, string token) =>
        services.Claim.BindsPublication && state is { State: KeyMoveStates.Off, Durable: false } && token.Length > 0 && state.Field(StateFields.ColdStart) == token;

    private async Task<TransitionResult?> RecheckCloseAsync(string group, IReadOnlyList<string> caches, CancellationToken cancellationToken)
    {
        var advertised = await ReadAdvertsAsync(group, cancellationToken).ConfigureAwait(false);
        var fresh = Fresh(advertised);

        // On an instance move the recheck is one more look at the destination's node list, which the planner of the next step judges by: it feeds the same tracker, and a read that failed above has reset it.
        var onInstances = IsInstanceGroup(group) && services.Gates is not null;
        var stable = services.Gates is { } instanceGates && onInstances ? instanceGates.ObserveDestination(group, advertised) : stability.Observe(group, advertised, options.AdvertFresh);
        var nodeList = StartGates.NodeListReason(advertised, stable, options, onInstances ? "dst" : null);
        if (fresh.Count == 0 || fresh.Any(a => a.FlagOf(group) is not { } v || v < 5))
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: ViewsFell);
        }

        var failures = CloseGates.AdvertFailures(fresh, group, caches);
        if (IsInstanceGroup(group))
        {
            failures = failures.Concat(CloseGates.UncopiedCacheFailures(fresh, group, caches));
        }

        if (nodeList is not null)
        {
            failures = failures.Append(new GateFailure(KeyMoveGateIds.CloseNodeReadiness, nodeList));
        }

        var gates = string.Join(',', failures);
        if (gates.Length == 0)
        {
            return null;
        }

        Notify(group, "close_pending", gates);
        return new TransitionResult(TransitionOutcome.StateChanged, Detail: ViewsFell);
    }

    private async Task<TransitionResult?> CertifyAsync(string group, string token, long ep, CancellationToken cancellationToken) =>
        Settle(group, await services.Claim.CertifyAsync(group, token, ep, KeyMoveStates.Off, Fence(group), cancellationToken).ConfigureAwait(false)) switch
        {
            ClaimOutcome.Failed => new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "the move claim certificate could not be written"),
            _ => null,
        };

    // The inventory and the sweep that come before a transition; false when the step must wait. A purge runs only while the state still holds the identity it was decided under and this node still holds the lease.
    private async Task<bool> PrepareAsync(string group, StateRecord state, TransitionSpec spec, CancellationToken cancellationToken)
    {
        // A staged exit keeps the destination keys until Off, so their sweep runs after it.
        if (spec.Pre == PreStep.SweepStandard && !IsStagedExit(state, spec.State, spec.Direction))
        {
            return await SweepStandardAsync(group, state, cancellationToken).ConfigureAwait(false);
        }

        if (spec.Pre != PreStep.StandardInventory)
        {
            return true;
        }

        // The standard side should be empty here. The count comes from the last inventory begun under this state and after the last purge; owned residue is purged here and counted again off the step.
        var counted = await _standard.ReadAsync(group, state.Id, cancellationToken).ConfigureAwait(false);
        if (counted is null)
        {
            await RecordGateAsync(group, state, StagePending, StartGates.StandardInventoryPending).ConfigureAwait(false);
            return false;
        }

        if (counted.Stopped)
        {
            return false;
        }

        if (counted.Owned > 0)
        {
            await PurgeResidueAsync(group, state, counted.AfterPurge, cancellationToken).ConfigureAwait(false);
            return false;
        }

        if (counted.Blocked)
        {
            await RecordGateAsync(group, state, StagePending, StandardKeysRemain).ConfigureAwait(false);
            return false;
        }

        return true;
    }

    // A walk that stops on a hold leaves the step to the next pass; a count begun after an earlier purge that still finds keys says they remain.
    private async Task PurgeResidueAsync(string group, StateRecord state, bool afterPurge, CancellationToken cancellationToken)
    {
        if (await GuardAsync(group, state.Id).ConfigureAwait(false) is not { } guard)
        {
            return;
        }

        // Every key is checked again as it is deleted: what passed the start can have changed owner since, and the purge deletes only a key that still passes. One that does not is left, and the step holds.
        // The rules are the ones the start stored in the state, so a leader with other settings than the one that started the move purges by what that start accepted.
        var recheck = guard with { StopWhenHeld = true, Revalidate = services.Facts.SidesOnInstances(group) ? null : PurgeRules.Of(state) };
        try
        {
            if (!await services.Data.PurgeStandardAsync(group, recheck, cancellationToken).ConfigureAwait(false))
            {
                return;
            }
        }
        catch (PurgeRefusedException refused)
        {
            // A key that is not safe to delete holds the step until it is gone: the alert names the key, and the state keeps no name.
            // A purge that could not do its work, such as one that lost its lease or could not confirm its count, says so with its reason and is run again.
            await RecordGateAsync(group, state, StagePending, refused.Unsafe ? StandardKeysUnsafe : $"{StandardPurgeFailed}:{refused.Code}").ConfigureAwait(false);
            return;
        }

        _standard.Purged(group, state.Id);
        await RecordGateAsync(group, state, StagePending, afterPurge ? StandardKeysRemain : StartGates.StandardInventoryPending).ConfigureAwait(false);
    }

    private async Task<bool> SweepStandardAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        if (await GuardAsync(group, state.Id).ConfigureAwait(false) is not { } sweep)
        {
            return false;
        }

        try
        {
            await services.Data.PurgeStandardAsync(group, sweep, cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (Exception ex) when (ex is PurgeRefusedException or RedisException or TimeoutException)
        {
            await RecordGateAsync(group, state, "stage_pending", $"release_sweep:{ex.Message}").ConfigureAwait(false);
            return false;
        }
    }

    // Null, with an alert, when the state moved on or the lease was taken over: nothing destructive may run.
    private async Task<DataGuard?> GuardAsync(string group, string id)
    {
        var fence = Fence(group);
        var held = await services.Scripts.GuardAsync(services.Names.State(group), id, fence).ConfigureAwait(false);
        if (held == MoveScripts.Written)
        {
            return new DataGuard(id, fence);
        }

        Notify(group, held == MoveScripts.LeaseNotHeld ? "lease_lost" : "state_moved", "purge refused");
        return null;
    }

    private async Task AfterCompletedAsync(string group, TransitionSpec spec, string token, long ep, string id, CancellationToken cancellationToken)
    {
        if (spec.PostFields is { Count: > 0 } || spec.PostDelete is { Count: > 0 })
        {
            // The reverse inventory is evidence for the release only when it was written under the identity it was taken for.
            IReadOnlyList<(string Field, string Value)> fields = spec.Code == "X9" ? [.. spec.PostFields ?? [], (StateFields.ResidueId, id)] : spec.PostFields ?? [];
            await services.Scripts.FieldsAsync(services.Names.State(group), id, fields, spec.PostDelete ?? [], Fence(group)).ConfigureAwait(false);
        }

        if (spec.ReleaseClaim && token.Length > 0 && Settle(group, await services.Claim.ReleaseIdleAsync(group, token, Fence(group), cancellationToken).ConfigureAwait(false)) == ClaimOutcome.Failed)
        {
            Notify(group, "claim_release_failed", $"{token}:{ep}");
        }
    }

    private async Task<TransitionResult?> AbandonAsync(string group, StateRecord state, StepInput input, CancellationToken cancellationToken)
    {
        var acknowledged = input.Fresh.Any(a => a.Acknowledges(group, state));
        var ep = state.Ep + 1;
        var token = state.Claim;
        var abandoning = StepPlanner.Classify(state) == "X1" && token.Length > 0;

        // Only an open claim has a certificate to give; one that never opened is released idle and its token dropped from the state.
        var status = abandoning ? await AbandonClaimStatusAsync(group, state, acknowledged, cancellationToken).ConfigureAwait(false) : ClaimStatus.Absent;
        if (status is ClaimStatus.Unknown or ClaimStatus.Mixed)
        {
            await RecordGateAsync(group, state, "claim_status_pending", status == ClaimStatus.Mixed ? "the instance claim records disagree" : "the move claim status is unavailable").ConfigureAwait(false);
            return null;
        }

        var spec = new TransitionSpec("X12", KeyMoveStates.Off, "none", 0, WayBack: true, ReleaseClaim: status == ClaimStatus.Open);
        var abandonedAt = time.GetUtcNow().ToUnixTimeMilliseconds();
        var recovering = await RecoveringAsync(group, SequenceFor(group, spec, token, ep, state), input, cancellationToken).ConfigureAwait(false);
        var result = await services.Sequence.AbandonAsync(group, acknowledged, abandonedAt, recovering, cancellationToken).ConfigureAwait(false);
        if (result.Outcome == TransitionOutcome.AbandonRefused)
        {
            // The commit began or a node acknowledged: the transition is completed, and the flag is read again from the new state.
            return await ResumeAsync(group, state, input, false, cancellationToken).ConfigureAwait(false);
        }

        if (result.Outcome == TransitionOutcome.Completed && abandoning && status != ClaimStatus.Absent)
        {
            var released = Settle(group, await services.Claim.ReleaseIdleAsync(group, token, Fence(group), cancellationToken).ConfigureAwait(false));
            if (status == ClaimStatus.Pending && released == ClaimOutcome.Done && await services.Store.ReadAsync(group, cancellationToken).ConfigureAwait(false) is { } abandoned)
            {
                await services.Scripts.FieldsAsync(services.Names.State(group), abandoned.Id, [], [StateFields.Claim], Fence(group)).ConfigureAwait(false);
            }
        }

        return result;
    }

    private async Task<ClaimStatus> AbandonClaimStatusAsync(string group, StateRecord state, bool acknowledged, CancellationToken cancellationToken)
    {
        var status = await services.Claim.StatusAsync(group, state.Claim, cancellationToken).ConfigureAwait(false);
        if (status != ClaimStatus.Mixed || acknowledged || state.Durable || state.Field(StateFields.CommitBegun) == state.Id)
        {
            return status;
        }

        var fence = Fence(group);
        return await services.Scripts.GuardAsync(services.Names.State(group), state.Id, fence).ConfigureAwait(false) == MoveScripts.Written &&
            await services.Claim.ReconcileAbandonAsync(group, state.Claim, fence, cancellationToken).ConfigureAwait(false) ? ClaimStatus.Open : status;
    }

    private async Task<TransitionResult?> ResumePendingAsync(string group, StateRecord state, StepInput input, GroupMemory memory, CancellationToken cancellationToken)
    {
        var result = await ResumeAsync(group, state, input, true, cancellationToken).ConfigureAwait(false);
        memory.NoteEvidence(result, state.Identity);
        return result;
    }

    private async Task<TransitionResult?> ResumeAsync(string group, StateRecord state, StepInput input, bool recheck, CancellationToken cancellationToken)
    {
        var kind = StepPlanner.Classify(state);
        var status = state.State == KeyMoveStates.Off && state.Claim.Length > 0
            ? await services.Claim.StatusAsync(group, state.Claim, cancellationToken).ConfigureAwait(false)
            : ClaimStatus.Absent;
        if (status is ClaimStatus.Unknown or ClaimStatus.Mixed)
        {
            await RecordGateAsync(group, state, "claim_status_pending", status == ClaimStatus.Mixed ? "the instance claim records disagree" : "the move claim status is unavailable").ConfigureAwait(false);
            return null;
        }

        var spec = SpecForResume(state, kind, status, recheck);
        var sequence = await RecoveringAsync(group, SequenceFor(group, spec, state.Claim, state.Ep, state), input, cancellationToken).ConfigureAwait(false);
        var result = await services.Sequence.ResumeAsync(group, sequence, cancellationToken).ConfigureAwait(false);
        // Only a resume that checks the views again carries the commit hook, so only that one confirms a clean settle.
        if (recheck && IsCleanExitSettle(result) && services.Sequence is IStagedExitSequence exits)
        {
            result = await exits.ConfirmExitAsync(group, sequence, cancellationToken).ConfigureAwait(false);
        }

        if (recheck && result.Outcome == TransitionOutcome.StateChanged && result.Detail is ViewsFell or ClaimRefused)
        {
            // Before the commit nothing was acted on, so the transition is abandoned; the abandon falls back to completion once the commit began.
            return await AbandonAsync(group, state, input, cancellationToken).ConfigureAwait(false);
        }

        if (result.Outcome != TransitionOutcome.Completed)
        {
            return result;
        }

        // A resumed start leaves the state durable with its alert in the field, which the next step raises.
        await AfterResumedAsync(group, state, kind, spec, cancellationToken).ConfigureAwait(false);
        return result;
    }

    private async Task AfterResumedAsync(string group, StateRecord state, string? kind, TransitionSpec spec, CancellationToken cancellationToken)
    {
        if (spec.ReleaseClaim)
        {
            Settle(group, await services.Claim.ReleaseIdleAsync(group, state.Claim, Fence(group), cancellationToken).ConfigureAwait(false));
        }

        if (kind == "X7" && !state.Durable)
        {
            CountForceReverse(group, ForceReverseGates(state));
        }
    }
}
