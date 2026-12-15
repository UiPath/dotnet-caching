using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class InstanceWitness
{
    internal const string QuarantineIdentity = StateFields.WitnessQuarantine;
    internal const string QuarantineRelease = StateFields.WitnessQuarantineRelease;
    internal const string QuarantinedRepair = "wr:quarantined-repair";
    internal const string JoinedEntry = "wr:joined-entry";
    private const string RepairSlot = "wr:slot";

    internal static bool NeedsCheckpoint(StateRecord state) =>
        HasEntryObligation(state) || state.Field(QuarantineRelease) == state.Id ||
        state.Field(RepairIdentity) == state.Id && state.Field(RepairSlot).Length != 0;

    internal static bool CanJoinGatedEntry(StateRecord state) =>
        !state.Durable && IsGatedForwardEntry(state) && state.Field(StateFields.CommitBegun) == state.Id &&
        state.Field(RepairIdentity) != state.Id && InstanceGateApproval.PreviousState(state) is { } prior && prior.Ep == state.Ep - 1;

    internal static bool IsJoinedGatedEntryRepair(StateRecord state) =>
        IsGatedForwardEntry(state) && state.Field(RepairIdentity) == state.Id &&
        state.Field(JoinedEntry) is { Length: > 0 } entry && entry != state.Id;

    internal static bool IsQuarantined(StateRecord state) => state.Field(QuarantineIdentity) == state.Id;

    /// <summary>Starts a repair under the Dst lease. The transition records its work so a successor can resume it.</summary>
    internal async Task<TransitionResult> RepairAsync(
        string group, string logical, RecordSide side, StateRecord state, ITransitionSequence sequence, SequenceOptions options, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrEmpty(logical);
        if (!HoldsRepairLease(group, options))
        {
            return new TransitionResult(TransitionOutcome.LeaseLost);
        }

        if (RepairAlreadyPending(state) is { } pending)
        {
            return pending;
        }

        if (!CanStartRepair(state) || !await KeyRolledAsync(group, logical, side, state.Id, cancellationToken).ConfigureAwait(false))
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: "the key is not rolled under this identity");
        }

        return await StartRepairAsync(group, logical, string.Empty, side, state, sequence, options, cancellationToken).ConfigureAwait(false);
    }

    internal async Task<bool> FinishRepairAsync(string group, StateRecord state, SequenceOptions options, Func<Task<bool>> holdsLease, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (RepairSideFor(state) is not { } side)
        {
            return false;
        }

        var release = state.Field(QuarantineRelease) == state.Id;
        var scope = state.Field(RepairSlot);
        if (scope.Length != 0)
        {
            if (ReadRepairSlots(scope, placement.Names(side).SlotSet()) is not { } slots ||
                !await FinishCheckpointRepairAsync(group, side, state, slots, options, holdsLease, cancellationToken).ConfigureAwait(false))
            {
                return false;
            }
        }
        else if (!release && !await FinishKeyRepairAsync(group, state, holdsLease, cancellationToken).ConfigureAwait(false))
        {
            return false;
        }

        if (HasEntryObligation(state))
        {
            return await FinishEntryRepairsAsync(group, state, side, options, holdsLease, cancellationToken).ConfigureAwait(false);
        }

        return !release || await RepairIndexedRollsAsync(group, state, side, holdsLease, cancellationToken).ConfigureAwait(false);
    }

    private static bool IsGatedForwardEntry(StateRecord state) =>
        state is { State: KeyMoveStates.Copying, Direction: "fwd", NPop: 1 } && state.Field(StateFields.GatedTransit) == state.Id &&
        state.Field(EntryCheckpoint) == state.Id && InstanceGateApproval.Transition(state.Prev, state.State, state.Direction, state.NPop) is "X3" or "X3o";

    private static bool HasPendingCheckpoint(StateRecord state) =>
        !state.Durable && state.Field(StateFields.CommitBegun) == state.Id &&
        NeedsCheckpoint(state);

    private static bool CanStartRepair(StateRecord state) =>
        state is { Durable: true, State: KeyMoveStates.Done or KeyMoveStates.Off } ||
        (state.Durable || HasPendingCheckpoint(state)) &&
        (state.State is KeyMoveStates.Copying or KeyMoveStates.Copied ||
         state.Direction == "rev" && state.State is KeyMoveStates.Preparing or KeyMoveStates.Switching);

    private static TransitionResult? RepairAlreadyPending(StateRecord state) =>
        !state.Durable && state.Field(RepairIdentity) == state.Id
            ? new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "resume the unfinished witness repair before starting another")
            : null;

    private async Task<bool> FinishEntryRepairsAsync(
        string group, StateRecord state, RecordSide side, SequenceOptions options, Func<Task<bool>> holdsLease, CancellationToken cancellationToken)
    {
        return await RepairSideAsync(side).ConfigureAwait(false) && await RepairSideAsync(Other(side)).ConfigureAwait(false);

        async Task<bool> RepairSideAsync(RecordSide affected)
        {
            var firstSlot = placement.Names(affected).SlotSet()[0];
            var rolled = await FindRolledCheckpointSlotsAsync(group, affected, firstSlot, state.Id, cancellationToken).ConfigureAwait(false);
            return rolled is not null &&
                (rolled.Length == 0 || await FinishCheckpointRepairAsync(group, affected, state, [.. rolled], options, holdsLease, cancellationToken).ConfigureAwait(false)) &&
                await RepairIndexedRollsAsync(group, state, affected, holdsLease, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task<bool> RepairIndexedRollsAsync(string group, StateRecord state, RecordSide side, Func<Task<bool>> holdsLease, CancellationToken cancellationToken, HashSet<int>? scope = null)
    {
        var rolled = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        return await VisitWitnessKeysAsync(group, InspectAsync, cancellationToken, side == RecordSide.Dst ? scope : null).ConfigureAwait(false) &&
            await FlushCheckpointKeysAsync(group, rolled.Keys, side, state, holdsLease, cancellationToken).ConfigureAwait(false);

        async Task<bool> InspectAsync(string key)
        {
            if (scope is not null && !scope.Contains(placement.Names(side).SlotOfContractKey(key)))
            {
                return true;
            }

            var missing = await ReadKeyRollAsync(group, key, side, state.Id, cancellationToken).ConfigureAwait(false);
            if (missing == true)
            {
                rolled.TryAdd(key, 0);
            }

            return missing.HasValue;
        }
    }

    private Task<TransitionResult> StartRepairAsync(
        string group, string logical, string slot, RecordSide side, StateRecord state, ITransitionSequence sequence, SequenceOptions options, CancellationToken cancellationToken)
    {
        var target = CreateRepairRecord(state, logical, side);
        var checkpoint = !state.Durable && HasEntryObligation(state) ? target.Id : string.Empty;
        target = target with { Set = [.. target.Set!, (RepairSlot, slot), (EntryCheckpoint, checkpoint)] };
        if (CanJoinGatedEntry(state))
        {
            // Carry the gate's committed predecessor across the extra epoch used to fence the repair.
            target = target with { Prev = state.Prev, Set = [.. target.Set, (JoinedEntry, state.Id)] };
        }

        return sequence.RunAsync(group, StateExpectation.Holding(state.Ep, state.Id, state.Durable ? 1 : 0), target, options, cancellationToken);
    }

    private bool HoldsRepairLease(string group, SequenceOptions options) =>
        options.Fence is { } fence && fence.Key == placement.Lead(group).Key && options.HoldsLease?.Invoke() == true;

    private async Task<bool> KeyRolledAsync(string group, string logical, RecordSide side, string id, CancellationToken cancellationToken) =>
        await ReadKeyRollAsync(group, logical, side, id, cancellationToken).ConfigureAwait(false) == true;

    private async Task<bool?> ReadKeyRollAsync(string group, string logical, RecordSide side, string id, CancellationToken cancellationToken)
    {
        if (await SamplePairAsync(Keys(group, logical, RecordSide.Src), Keys(group, logical, RecordSide.Dst), id, cancellationToken).ConfigureAwait(false) is not { } pair)
        {
            return null;
        }

        var (local, peer) = side == RecordSide.Src ? (pair.Src, pair.Dst) : (pair.Dst, pair.Src);
        if (local.Key.Covers(peer.Key))
        {
            return false;
        }

        if (await ConfirmSampleAsync(side, Keys(group, logical, side), id, cancellationToken).ConfigureAwait(false) is not { } confirmed)
        {
            return null;
        }

        return await StillWitnessedAsync(group, logical, side, Missing(peer.Key.PeerWitnesses, confirmed.Key.Tokens), id, cancellationToken).ConfigureAwait(false) is { } rolled
            ? rolled.Length > 0
            : null;
    }
}
