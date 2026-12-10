using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    internal const string ExitOutsideSettle = "a two-copy exit commits only through its published settle";
    private const string RecoveryExitProven = "wr:exit-known";

    public TransitionResult? CheckPreparation(StateRecord state, string target, string direction)
    {
        if (IsWitnessExit(target, direction, state.State, state.Direction))
        {
            return StagedExitBlocked();
        }

        return InstanceWitness.IsCheckpointEntry(target, direction, state.State, state.Direction) ? CheckpointTopologyFailure() : null;
    }

    private static bool IsWitnessExit(string target, string direction, string prior, string priorDirection) =>
        InstanceWitness.IsTwoCopyStage(prior, priorDirection) && !InstanceWitness.IsTwoCopyStage(target, direction);

    // A plain transition never commits a two-copy exit; the exit publication and its confirmation do.
    private static bool ExitRequiresWitnessGate(string target, string direction, string previous) =>
        previous.Split(':') is [var prior, var priorDirection, ..] && IsWitnessExit(target, direction, prior, priorDirection);

    private static bool LegalNamedSuccessor(StateTarget target)
    {
        var next = (target.State, target.Direction);
        var prior = target.Prev.Split(':');
        var current = (prior[0], prior[1]);
        if (next == current)
        {
            return true;
        }

        return current switch
        {
            (KeyMoveStates.Off, "none") => next is (KeyMoveStates.Preparing, "fwd"),
            (KeyMoveStates.Preparing, "fwd") => next is (KeyMoveStates.Off, "none") or (KeyMoveStates.Switching or KeyMoveStates.Copying, "fwd"),
            (KeyMoveStates.Switching, "fwd") => next is (KeyMoveStates.Off, "none") or (KeyMoveStates.Copying, "fwd"),
            (KeyMoveStates.Copying, "fwd") => next is (KeyMoveStates.Copied, "fwd") or (KeyMoveStates.Preparing, "rev"),
            (KeyMoveStates.Copied, "fwd") => next is (KeyMoveStates.Copying or KeyMoveStates.Done, "fwd") or (KeyMoveStates.Preparing, "rev"),
            (KeyMoveStates.Preparing or KeyMoveStates.Switching, "rev") => next is (KeyMoveStates.Copying, "rev"),
            (KeyMoveStates.Copying, "rev") => next is (KeyMoveStates.Copied, "rev"),
            (KeyMoveStates.Copied, "rev") or (KeyMoveStates.Done, "fwd") => next is (KeyMoveStates.Off, "none"),
            _ => false,
        };
    }

    private static StateTarget RecordWitnessRequirements(StateTarget target, StateRecord? stored)
    {
        if (stored is { Durable: true, State: KeyMoveStates.Off, Direction: "none", NPop: 0 })
        {
            target = target with { Set = [.. target.Set ?? [], (StateFields.OffPredecessorProof, stored.Id)] };
        }

        if (target.Recovery || target.QuarantineWitnessRepair ||
            target.Set?.Contains((InstanceWitness.RepairIdentity, target.Id)) == true)
        {
            target = target with { Set = [.. target.Set ?? [], (StateFields.RecoveryHoldIdentity, target.Id)] };
        }

        if (target.QuarantineWitnessRepair)
        {
            return target with { Set = [.. target.Set ?? [], (InstanceWitness.QuarantineIdentity, target.Id)] };
        }

        if (target.ReleaseWitnessQuarantine is not null)
        {
            return target with
            {
                Clear = [.. target.Clear ?? [], InstanceWitness.QuarantinedRepair],
                Set = [.. target.Set ?? [], (InstanceWitness.QuarantineRelease, target.Id), (RecoveryExitProven, target.Id)],
            };
        }

        if (target.State is KeyMoveStates.Done or KeyMoveStates.Off)
        {
            return target with { Set = [.. target.Set ?? [], (RecoveryExitProven, target.Id)] };
        }

        if (!InstanceWitness.IsTwoCopyStage(target.State, target.Direction))
        {
            return target;
        }

        var required = target.Recovery || (stored switch
        {
            { Durable: true } => InstanceWitness.IsCheckpointEntry(target.State, target.Direction, stored.State, stored.Direction),
            { } => InstanceWitness.NeedsCheckpoint(stored) ||
                InstanceWitness.IsCheckpointEntry(target.State, target.Direction, stored.Prev),
            _ => InstanceWitness.IsCheckpointEntry(target.State, target.Direction, target.Prev),
        });
        // Keep the obligation across fresh identities, including recovery that uses committed controls as its Prev.
        var checkpoint = required ? target.Id : "none:" + target.Id;
        return target with { Set = [.. (target.Set ?? []).Where(field => field.Field != InstanceWitness.EntryCheckpoint), (InstanceWitness.EntryCheckpoint, checkpoint)] };
    }

    private static bool ApprovedQuarantineRequest(StateTarget target, StateRecord? stored)
    {
        if (stored is null)
        {
            return target.QuarantineWitnessRepair && target.UnprovenWitnessRepair;
        }

        return InstanceWitness.IsQuarantined(stored) && target.ReleaseWitnessQuarantine == stored.Id &&
            target.State == stored.State && target.Direction == stored.Direction && target.NPop == stored.NPop;
    }

    private static bool MatchesGatedEntryRepair(StateRecord pending, StateExpectation expected, StateTarget target) =>
        InstanceWitness.CanJoinGatedEntry(pending) && expected == StateExpectation.Holding(pending.Ep, pending.Id, 0) &&
        target is { State: KeyMoveStates.Copying, Direction: "fwd", NPop: 1, Recovery: false, Caches: null, MoveId: null, Claim: null, Move: null, HoldOp: null, Release: null } &&
        target.Ep == pending.Ep + 1 && target.Prev == pending.Prev && target.Set is { } fields &&
        fields.Contains((InstanceWitness.JoinedEntry, pending.Id)) && fields.Contains((InstanceWitness.RepairIdentity, target.Id)) &&
        fields.Contains((InstanceWitness.EntryCheckpoint, target.Id));

    private TransitionResult? WitnessRepairBlocked(StateTarget target, StateRecord? stored)
    {
        if (stored is not null && InstanceWitness.IsQuarantined(stored))
        {
            return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "the group is quarantined after its witness repair state was lost");
        }

        if (target.ReleaseWitnessQuarantine is not null)
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: "the quarantine identity changed before release");
        }

        if (stored is { Durable: false } && stored.Field(InstanceWitness.QuarantineRelease) == stored.Id)
        {
            return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "resume the checkpoint for the quarantined recovery before replacing its identity");
        }

        if (target.UnprovenWitnessRepair ||
            target.Recovery && stored is { Durable: false } && stored.Field(InstanceWitness.RepairIdentity) == stored.Id)
        {
            var detail = stored is null
                ? "the witness repair state was lost and publication cannot be proven; an operator can quarantine the surviving repair identity"
                : "the pending witness repair must be resumed before replacing its identity";
            report?.Invoke(BarrierStuckAlert, detail);
            return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: detail);
        }

        return null;
    }

    private async Task<TransitionResult?> CheckPendingReplacementAsync(
        string group, StateRecord? stored, StateExpectation expected, StateTarget target, Episode episode, CancellationToken cancellationToken)
    {
        if (stored is not { Durable: false } || stored.Id == target.Id || !RequiresGate(stored) || (expected.Abandon && !target.Recovery))
        {
            return null;
        }

        if (!MatchesGatedEntryRepair(stored, expected, target) || episode.Sequence.Fence is null || episode.Sequence.RecheckInstanceGate is not { } recheck)
        {
            return GateBlocked();
        }

        if (!dstState.CanProveWrites)
        {
            return AdminRequired();
        }

        if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is { } lost)
        {
            return lost;
        }

        await RefreshApprovalAsync(group, stored, episode, recheck, cancellationToken).ConfigureAwait(false);
        if (await CheckPendingGateAsync(group, stored, episode, cancellationToken).ConfigureAwait(false) is { } refused)
        {
            return refused;
        }

        // The approval belongs to the old pending identity. The replacement must obtain its own before any control writes.
        episode.JoinsGatedEntry = true;
        episode.Approval = null;
        return null;
    }

    private TransitionResult? WitnessTransitionBlocked(StateTarget target, StateRecord? stored, bool reselect)
    {
        if (ApprovedQuarantineRequest(target, stored))
        {
            return null;
        }

        if (WitnessRepairBlocked(target, stored) is { } repairBlocked)
        {
            return repairBlocked;
        }

        if (target.Recovery && stored is { Durable: false } && !reselect)
        {
            const string detail = "the pending transition must be resumed before replacing its identity";
            report?.Invoke(BarrierStuckAlert, detail);
            return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: detail);
        }

        if (target.NamedRecovery && !target.Prev.EndsWith(":0", StringComparison.Ordinal) && !LegalNamedSuccessor(target))
        {
            const string detail = "the named recovery stage is not a legal successor of the newest durable evidence";
            report?.Invoke(BarrierStuckAlert, detail);
            return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: detail);
        }

        var unproven = target.UnprovenWitnessExit ||
            (target.Recovery && stored is null && target.Prev.EndsWith(":0", StringComparison.Ordinal));
        return WitnessExitBlocked(target.State, target.Direction, target.Prev, unproven, stored);
    }

    private TransitionResult StagedExitBlocked()
    {
        const string detail = "the two-copy exit is disabled pending a staged witness gate";
        report?.Invoke(BarrierStuckAlert, detail);
        return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: detail);
    }

    private TransitionResult? WitnessExitBlocked(string target, string direction, string previous, bool unproven, StateRecord? stored = null)
    {
        if (ExitRequiresWitnessGate(target, direction, previous) ||
            stored is { Durable: true } && IsWitnessExit(target, direction, stored.State, stored.Direction) ||
            stored is { Durable: false } && ExitRequiresWitnessGate(target, direction, stored.Prev))
        {
            report?.Invoke(BarrierStuckAlert, ExitOutsideSettle);
            return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: ExitOutsideSettle);
        }

        if (unproven && target is KeyMoveStates.Done or KeyMoveStates.Off)
        {
            const string detail = "the terminal state has no surviving proof of adoption";
            report?.Invoke("witness_exit_recovery_unproven", detail);
            return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: detail);
        }

        return null;
    }

    private TransitionResult? CheckpointTopologyFailure() => placement.Names(RecordSide.Src).NeedsContractSlotIndex
        ? new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "a group checkpoint requires a single Src control slot")
        : null;

    private TransitionResult? WitnessCompletionGate(Episode episode, bool checkpoint, bool repair) =>
        (checkpoint ? CheckpointTopologyFailure() : null) ?? (repair && episode.Sequence.Fence is null ? DestinationLeaseLost() : null);

    private async Task<TransitionResult?> CompleteWitnessWorkAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        var repair = state.Field(InstanceWitness.RepairIdentity) == state.Id || state.Field(InstanceWitness.QuarantineRelease) == state.Id;
        var checkpoint = InstanceWitness.NeedsCheckpoint(state);
        if (!repair && !checkpoint)
        {
            return null;
        }

        if (WitnessCompletionGate(episode, checkpoint, repair) is { } gateFailure)
        {
            return gateFailure;
        }

        TransitionResult? lost = null;
        async Task<bool> CheckLease()
        {
            var failure = await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false);
            if (failure is not null)
            {
                Interlocked.CompareExchange(ref lost, failure, null);
            }

            return Volatile.Read(ref lost) is null;
        }

        try
        {
            if (!await CheckLease().ConfigureAwait(false))
            {
                return Volatile.Read(ref lost);
            }

            var witness = placement.Witnesses(generations, time);
            if (repair && await CompleteRepairAsync(group, state, episode, witness, CheckLease, cancellationToken).ConfigureAwait(false) is { } blocked)
            {
                return Volatile.Read(ref lost) ?? blocked;
            }

            if (checkpoint && !await witness.CheckpointAsync(group, state.Id, CheckLease, cancellationToken).ConfigureAwait(false))
            {
                return Volatile.Read(ref lost) ?? new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "the checkpoint is unproven; the state remains unadoptable");
            }

            return await CheckLease().ConfigureAwait(false) ? null : Volatile.Read(ref lost);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return Volatile.Read(ref lost) ?? new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: ex.Message);
        }
    }

    private async Task<TransitionResult?> CompleteRepairAsync(
        string group, StateRecord state, Episode episode, InstanceWitness witness, Func<Task<bool>> holdsLease, CancellationToken cancellationToken)
    {
        if (state.Field(InstanceWitness.QuarantineRelease) == state.Id)
        {
            return await RepairQuarantineSideAsync(group, state, witness, episode, holdsLease, cancellationToken).ConfigureAwait(false);
        }

        return await witness.FinishRepairAsync(group, state, episode.Sequence, holdsLease, cancellationToken).ConfigureAwait(false)
            ? null
            : new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "the witness repair is incomplete; the state remains unadoptable");
    }
}
