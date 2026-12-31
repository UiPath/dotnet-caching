using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

// Rechecking both generations narrows the race before DURABLE. The two servers cannot perform the recheck and write atomically.
internal sealed partial class InstanceTransitionSequence(
    MovePlacement placement,
    SideConnections conns,
    ServerRecordWriter dstState,
    ServerRecordWriter src,
    Func<EndPoint, ServerRecordWriter> dstMasters,
    MoveViews views,
    IGenerationSource generations,
    KeyMoveStateOptions options,
    TimeProvider time,
    Action<string, string>? report = null,
    ContractJournal? contracts = null,
    IReadOnlyList<GroupRegistration>? registrations = null,
    Func<string, CancellationToken, Task<long?>>? readFencedEpochFloor = null,
    Func<string, LeaderLease?>? nodeLease = null,
    GroupGate? groups = null) : ITransitionSequence, IStagedExitSequence
{
    internal const string ForceInitRefusedAlert = "force_init_refused";
    internal const string EnableRefusedAlert = "enable_refused";
    internal const string ForceInitReplacedAlert = "force_init_replaced";
    internal const string ContractHoldDetail = "checked keys need reconciliation";
    internal const string GateBlockedDetail = "the pending transition needs current gate evidence";
    private const string RecordSurvives = "record_survives";
    private const string LeaseLostReason = "lease_lost";
    private const string PendingKept = "pending_kept";
    private const string ControlKept = "control_kept";
    private const string GenerationChanged = "generation_changed";
    private const string RedisUnavailable = "redis_unavailable";
    private const string BarrierStuckAlert = "barrier_stuck";
    private const string GuardedActivationDetail = "the destination cannot guard claim activation with EVAL";
    private const CommandFlags Master = CommandFlags.DemandMaster;

    private FinalVerification? _lastFinal;

    /// <summary>The part of an approval that the marker, the control commits and the Redis TIME read of the state write must all fit in.</summary>
    internal static TimeSpan CommitReserve { get; } = TimeSpan.FromMilliseconds(500);

    internal FinalVerification? LastFinal => Volatile.Read(ref _lastFinal);

    public Task<bool> CanActivateClaimAsync(string group, bool bindPublication, CancellationToken cancellationToken) =>
        dstState.CanGuardActivationAsync(cancellationToken, Guard(RecordSide.Dst, group, null));

    public async Task<TransitionResult> RunAsync(string group, StateExpectation expected, StateTarget target, SequenceOptions? sequence, CancellationToken cancellationToken)
    {
        if (!PrepareQuarantineOptions(target, sequence, out sequence))
        {
            return DestinationLeaseLost();
        }

        var episode = StartEpisode(group, sequence);
        if (await CheckStartAsync(group, episode, cancellationToken).ConfigureAwait(false) is { } blocked)
        {
            return blocked;
        }

        var stored = await ReadStateAsync(group, cancellationToken).ConfigureAwait(false);
        if (await CheckPendingReplacementAsync(group, stored, expected, target, episode, cancellationToken).ConfigureAwait(false) is { } gateRefusal)
        {
            return gateRefusal;
        }

        var reselect = target.ReleaseWitnessQuarantine is null && stored is { Durable: false } && RecoveryAdmission.Required(stored) &&
            target.Set?.Contains((StateFields.RecoveryAdmissionId, target.Id)) == true;
        if (reselect)
        {
            if (stored!.Field(StateFields.CommitBegun) == stored.Id ||
                await AnyCommittedAsync(group, stored.Ep, cancellationToken, abandoning: true).ConfigureAwait(false) != false ||
                await KeptEnteredExitAsync(group, stored, cancellationToken).ConfigureAwait(false) != false)
            {
                return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "the previously admitted stage already began commit");
            }

            expected = expected with { Abandon = true };
        }

        var (gate, validShape) = InstanceGateApproval.ClassifyTransition(target.Prev, target.State, target.Direction, target.NPop);
        if (gate is not null && !validShape)
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: "the gated transition has an invalid direction or population");
        }

        if (WitnessTransitionBlocked(target, stored, reselect) is { } witnessRefusal)
        {
            return witnessRefusal;
        }

        if (target.ReleaseWitnessQuarantine is not null && stored is { } quarantine)
        {
            var (prepared, refused) = await PrepareQuarantineReleaseAsync(group, quarantine, target, episode, cancellationToken).ConfigureAwait(false);
            if (refused is not null)
            {
                return refused;
            }

            target = prepared;
        }

        return await TransitAndCompleteAsync(group, expected, target, stored, episode, requiresApproval: gate is not null, cancellationToken).ConfigureAwait(false);
    }

    public async Task<TransitionResult> AbandonAsync(string group, bool advertAcknowledges, long updatedAt, SequenceOptions? sequence, CancellationToken cancellationToken)
    {
        ValidateLease(group, sequence);
        var state = await ReadStateAsync(group, cancellationToken).ConfigureAwait(false);
        if (state is null || state.Durable || advertAcknowledges || state.Field(StateFields.CommitBegun) == state.Id ||
            state.Field(StateFields.FreshInstance) == state.Id || state.Field(StateFields.RecoveryHoldIdentity) == state.Id ||
            state.Field(InstanceWitness.RepairIdentity) == state.Id ||
            InstanceWitness.IsQuarantined(state) || state.Field(InstanceWitness.QuarantineRelease) == state.Id)
        {
            return new TransitionResult(TransitionOutcome.AbandonRefused, Detail: "the transition is committed, acknowledged, absent or requires recovery");
        }

        if (await KeptEnteredExitAsync(group, state, cancellationToken).ConfigureAwait(false) != false)
        {
            return new TransitionResult(TransitionOutcome.AbandonRefused, Detail: ExitKeptEntered);
        }

        var committed = await AnyCommittedAsync(group, state.Ep, cancellationToken, abandoning: true).ConfigureAwait(false);
        if (committed is null)
        {
            report?.Invoke(BarrierStuckAlert, "a server could not be read for the abandon");
            return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "a server could not be read, so the abandon cannot be checked");
        }

        if (committed == true)
        {
            return new TransitionResult(TransitionOutcome.AbandonRefused, Detail: "a control record is committed at this epoch or has a newer epoch");
        }

        if (InstanceGateApproval.PreviousState(state) is not { } prior)
        {
            return new TransitionResult(TransitionOutcome.AbandonRefused, Detail: "the pending predecessor is invalid");
        }

        var target = new StateTarget(prior.State, prior.Direction, prior.NPop, state.Ep + 1, MoveScripts.NewNonce(), state.Prev, updatedAt);
        var abandonment = (sequence ?? new SequenceOptions()) with { SkipAtOnce = true, WayBack = true, GateApproval = null };
        return await RunAsync(group, StateExpectation.Holding(state.Ep, state.Id, 0, abandon: true), target, abandonment, cancellationToken).ConfigureAwait(false);
    }

    public async Task<TransitionResult> ResumeAsync(string group, SequenceOptions? sequence, CancellationToken cancellationToken)
    {
        var episode = StartEpisode(group, sequence);
        episode.Approval = null;
        return await CompleteAsync(group, episode, null, readCommitEvidence: true, cancellationToken).ConfigureAwait(false);
    }

    internal async Task<bool> RepairPublishedOffAsync(string group, StateRecord expected, SequenceOptions? sequence, CancellationToken cancellationToken)
    {
        var episode = StartEpisode(group, sequence);
        return await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is null &&
            await ReadStateAsync(group, cancellationToken).ConfigureAwait(false) is { Durable: true, State: KeyMoveStates.Off } current &&
            current.Identity == expected.Identity && current.Claim == expected.Claim && current.Release == expected.Release &&
            await SyncStepAsync(group, current, episode, cancellationToken).ConfigureAwait(false) is null &&
            await CommitStepAsync(group, current, episode, cancellationToken).ConfigureAwait(false) is null &&
            await RecheckAsync(episode, cancellationToken).ConfigureAwait(false) &&
            await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is null;
    }

    internal Task<GenerationPair?> ReadRecoveryGenerationAsync(CancellationToken cancellationToken) => generations.ReadPairAsync(cancellationToken);

    private static TransitionResult AdmissionChanged() =>
        new(TransitionOutcome.StateChanged, Detail: "reassert the stage from the current control identities and generations");

    private static TransitionResult? LeaseLost(Episode episode) =>
        episode.Sequence.HoldsLease is { } holds && !holds() ? new TransitionResult(TransitionOutcome.LeaseLost, Detail: "the controller no longer holds the lease") : null;

    private static TransitionResult DestinationLeaseLost() =>
        new(TransitionOutcome.LeaseLost, Detail: "the destination lease could not be verified");

    private static TransitionResult ContractHold() =>
        new(TransitionOutcome.BarrierStuck, Detail: ContractHoldDetail);

    // The reasons follow the sentence, so a caller that reads the alerts sees what holds the transition. A gate that refused nothing gave evidence that ran out or was of another generation, unless the caller says otherwise.
    private static TransitionResult GateBlocked(Episode episode, bool ranOut = true) => new(
        TransitionOutcome.BarrierStuck,
        Detail: episode.GateFailures.Count == 0 ? GateBlockedDetail : $"{GateBlockedDetail}: {string.Join(',', episode.GateFailures)}",
        NeedsGateEvidence: true)
    {
        RetriesAtOnce = episode.GateFailures.Count == 0 ? ranOut : PendingRecheck.ComesByItself(episode.GateFailures),
    };

    private static TransitionResult AdminRequired() =>
        new(TransitionOutcome.BarrierStuck, Detail: "destination_barrier_admin_required");

    private static bool RequiresGate(StateRecord state) =>
        state.Field(StateFields.GatedTransit) == state.Id ||
        InstanceGateApproval.ClassifyTransition(state.Prev, state.State, state.Direction, state.NPop).Name is not null;

    private static async Task RefreshApprovalAsync(string group, StateRecord state, Episode episode, Func<string, StateRecord, CancellationToken, Task<InstanceGateDecision>> recheck, CancellationToken cancellationToken)
    {
        var decision = await recheck(group, IsPastAbandon(state, episode) ? WithCommitMarker(state) : state, cancellationToken).ConfigureAwait(false);
        episode.Approval = decision.Failures.Count == 0 ? decision.Approval : null;
        episode.GateFailures = decision.Failures;
    }

    // A committed control, an entered exit or the entry a repair joined proves what the marker of the state would, which can be lost or not be read yet.
    private static bool IsPastAbandon(StateRecord state, Episode episode) =>
        episode.PastMarker || episode.ExitEntered || InstanceWitness.IsJoinedGatedEntryRepair(state);

    private static StateRecord WithCommitMarker(StateRecord state) =>
        state.HasBegunCommit ? state : state with { Values = new Dictionary<string, string>(state.Values ?? new Dictionary<string, string>(), StringComparer.Ordinal) { [StateFields.CommitBegun] = state.Id } };

    // Nothing is called off past the marker, so an approval that would run out before the state commits is renewed here, or stops the transition while it can still be abandoned.
    private static async Task<TransitionResult?> CheckApprovalReserveAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.PastMarker || ApprovalOutlasts(episode, CommitReserve))
        {
            return null;
        }

        if (episode.Sequence.RecheckInstanceGate is { } recheck)
        {
            await RefreshApprovalAsync(group, state, episode, recheck, cancellationToken).ConfigureAwait(false);
        }

        // A step that cannot be abandoned goes on with what is left: a stop would only keep it pending.
        return IsPastAbandon(state, episode) || episode.Approval?.Outlasts(CommitReserve) == true ? null : GateBlocked(episode);
    }

    // The hook can open or restore the claim. Read both exact OPEN records before the transition
    // writes the marker that prevents abandonment.
    private static async Task<TransitionResult?> CheckApprovedClaimsAsync(Episode episode, CancellationToken cancellationToken) =>
        episode.AlreadyDurable || episode.Approval?.ReadOpenClaims is not { } readClaims ||
        await readClaims(cancellationToken).ConfigureAwait(false) ? null : GateBlocked(episode, ranOut: false);

    private static bool ValidPendingPredecessor(StateRecord state)
    {
        if (state is { State: KeyMoveStates.Off, Direction: "none", NPop: 0 } && state.Field(StateFields.FreshInstance) == state.Id)
        {
            // A fresh bootstrap has no predecessor. Its tuple is bound to the identity that INIT wrote.
            return !RequiresGate(state) && state.Prev == StateRecord.FormatPrev(state.State, state.Direction, state.NPop, state.Ep, state.Id);
        }

        return InstanceGateApproval.PreviousState(state) is { } prior &&
            (!RequiresGate(state) || (InstanceGateApproval.PreviousEpochMatches(state, prior) && InstanceGateApproval.Transition(state.Prev, state.State, state.Direction, state.NPop) is not null));
    }

    private static async Task<bool> RefreshOnRetryAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.AlreadyDurable || !RequiresGate(state))
        {
            return true;
        }

        if (episode.GateRefreshed || episode.Sequence.RecheckInstanceGate is not { } recheck)
        {
            return false;
        }

        episode.GateRefreshed = true;
        await RefreshApprovalAsync(group, state, episode, recheck, cancellationToken).ConfigureAwait(false);
        return true;
    }

    private TransitionResult? PendingStateRefusal(StateRecord state)
    {
        if (state.Durable)
        {
            return null;
        }

        if (!ValidPendingPredecessor(state))
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: "the pending predecessor is invalid");
        }

        return RequiresGate(state) && !dstState.CanProveWrites ? AdminRequired() : null;
    }

    private async Task<TransitionResult> TransitAndCompleteAsync(
        string group, StateExpectation expected, StateTarget target, StateRecord? stored, Episode episode, bool requiresApproval, CancellationToken cancellationToken)
    {
        var prepared = RecordWitnessRequirements(target, stored);
        if (prepared.Set?.Contains((InstanceWitness.EntryCheckpoint, target.Id)) == true && CheckpointTopologyFailure() is { } topology)
        {
            return topology;
        }

        if (!episode.JoinsGatedEntry &&
            await CheckTransitGateAsync(group, expected, target, episode, requiresApproval, cancellationToken).ConfigureAwait(false) is { } gateFailure)
        {
            return gateFailure;
        }

        if (episode.Approval is not null || episode.JoinsGatedEntry)
        {
            prepared = prepared with { Set = [.. prepared.Set ?? [], (StateFields.GatedTransit, target.Id)] };
        }

        target = prepared;
        episode.Admission = target.Admission;
        var key = placement.State(group).Key;
        var write = await WriteStateAsync(episode,
            gate => MoveScripts.TransitOp(key, expected, target, episode.Sequence.Fence, bindPredecessor: expected.Durable == 1, gate),
            cancellationToken).ConfigureAwait(false);
        var stopped = await TransitRefusalAsync(group, target, episode, write, cancellationToken).ConfigureAwait(false);
        var result = stopped ?? await CompleteAsync(group, episode, target.Id, readCommitEvidence: write.Code != MoveScripts.Written, cancellationToken).ConfigureAwait(false);

        // The code is that of the last attempt, and one before it may have applied.
        return result.AfterTransit(write.Attempts > 1 || write.Uncertain is not null || write.Code is MoveScripts.Written or MoveScripts.Repeated);
    }

    private async Task<TransitionResult?> CheckTransitGateAsync(
        string group, StateExpectation expected, StateTarget target, Episode episode, bool requiresApproval, CancellationToken cancellationToken)
    {
        if (episode.Approval is not { } approval)
        {
            return requiresApproval
                ? new TransitionResult(TransitionOutcome.StateChanged, Detail: "this TRANSIT requires gate approval")
                : null;
        }

        if (!dstState.CanProveWrites)
        {
            return AdminRequired();
        }

        if (approval.ReadOpenClaims is null)
        {
            return GateBlocked(episode, ranOut: false);
        }

        return approval.Matches(group, expected, target) && await ApprovalIsCurrentAsync(approval, cancellationToken).ConfigureAwait(false)
            ? null
            : new TransitionResult(TransitionOutcome.StateChanged, Detail: "the gate evidence no longer authorizes this TRANSIT");
    }

    private async Task<TransitionResult?> TransitRefusalAsync(string group, StateTarget target, Episode episode, RecordWrite write, CancellationToken cancellationToken)
    {
        if (write.Code == MoveScripts.LeaseNotHeld)
        {
            return new TransitionResult(TransitionOutcome.LeaseLost, Detail: "the server found the lease held by another controller");
        }

        if (write.Code == MoveScripts.GateExpired)
        {
            return GateBlocked(episode);
        }

        if (write.Code != RecordWrite.NoCode && write.Code is not (MoveScripts.Written or MoveScripts.Repeated))
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: "the stored state is not the one this transition replaces");
        }

        if (!write.Confirmed)
        {
            if (write.Uncertain is not null)
            {
                // An EXEC that may have applied is never sent again: the state is read back, and a stuck transition is resumed from what it shows.
                var applied = await ReadStateAsync(group, cancellationToken).ConfigureAwait(false) is { } now && now.Id == target.Id;
                report?.Invoke(BarrierStuckAlert, $"the TRANSIT write is uncertain ({(applied ? "applied" : "not applied")}): {write.Uncertain.GetType().Name}");
            }

            if (Ladder(episode, write, RecordSide.Dst, "the TRANSIT write of the state") is { } stuck)
            {
                return stuck with { TransitUncertain = write.Uncertain is not null };
            }
        }

        return null;
    }

    private async Task<bool> ApprovalIsCurrentAsync(InstanceGateApproval approval, CancellationToken cancellationToken) =>
        ReferenceEquals(time, approval.Clock) && approval.Remaining() > TimeSpan.Zero &&
        await generations.ReadAsync(RecordSide.Dst, cancellationToken).ConfigureAwait(false) == approval.Generations.Dst &&
        await generations.ReadAsync(RecordSide.Src, cancellationToken).ConfigureAwait(false) == approval.Generations.Src &&
        approval.Remaining() > TimeSpan.Zero;

    private Episode StartEpisode(string group, SequenceOptions? sequence)
    {
        ValidateLease(group, sequence);
        return new Episode(sequence ?? new SequenceOptions(), views.Changes.SourceCurrent, views.Changes.DestinationCurrent);
    }

    private void ValidateLease(string group, SequenceOptions? sequence)
    {
        if ((sequence?.HoldsLease is null) != (sequence?.Fence is null))
        {
            throw new ArgumentException("Supply both the lease validity check and the destination fence.", nameof(sequence));
        }

        if (sequence?.Fence is { } fence && fence.Key != placement.Lead(group).Key)
        {
            throw new ArgumentException("The lease must be for this group on the destination.", nameof(sequence));
        }
    }

    // EPSYNC and COMMIT can target a different server or slot. Check the destination lease before dispatch.
    // In-flight messages still face the identity check, and an epoch never goes down.
    private Task<TransitionResult?> CheckLeaseAsync(Episode episode, CancellationToken cancellationToken) =>
        CheckLeaseAsync(episode, DestinationLeaseLost(), cancellationToken);

    // A lease that cannot be read is not a lease another node holds; the caller says what an unread lease means at its step.
    private async Task<TransitionResult?> CheckLeaseAsync(Episode episode, TransitionResult unread, CancellationToken cancellationToken)
    {
        if (LeaseLost(episode) is { } lost)
        {
            return lost;
        }

        if (episode.Sequence.Fence is not { } fence)
        {
            return null;
        }

        try
        {
            var held = await conns.Barrier(RecordSide.Dst).StringGetAsync(fence.Key, Master).WaitAsync(cancellationToken).ConfigureAwait(false);
            return held == fence.Token ? LeaseLost(episode) : DestinationLeaseLost();
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return unread;
        }
    }

    private async Task<TransitionResult> CompleteAsync(string group, Episode episode, string? expectedId, bool readCommitEvidence, CancellationToken cancellationToken)
    {
        if (await HeldByContractAsync(group, episode, cancellationToken).ConfigureAwait(false))
        {
            return ContractHold();
        }

        var state = await ReadStateAsync(group, cancellationToken).ConfigureAwait(false);
        if (state is null || (expectedId is not null && state.Id != expectedId))
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: "the stored state is not the one being completed");
        }

        if (PendingStateRefusal(state) is { } refusal)
        {
            return refusal;
        }

        if (InstanceWitness.IsQuarantined(state))
        {
            return await FenceWitnessQuarantineAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
        }

        if (ExitSettleRecord.Of(state) is { } settle)
        {
            return await ResumeOpenExitAsync(group, state, settle, episode, cancellationToken).ConfigureAwait(false);
        }

        if (ExitSettleRecord.Released(state) is { } released)
        {
            return await EnterReleasedExitAsync(group, state, released, episode, cancellationToken).ConfigureAwait(false);
        }

        // A surviving commit record proves the transition crossed the no-abandon boundary even if the state lost its marker.
        if (state.Field(StateFields.CommitBegun) == state.Id ||
            (readCommitEvidence && !state.Durable && await AnyCommittedAsync(group, state.Ep, cancellationToken, state.Id).ConfigureAwait(false) == true))
        {
            episode.PastMarker = true;
        }

        // A durable state may be one whose DURABLE reply or WAIT was lost: the write and its WAIT are repeated, never trusted.
        if (state.Durable)
        {
            episode.PastMarker = true;
            episode.AlreadyDurable = true;
            return await RepeatDurableAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
        }

        return await CompletePendingAsync(group, state, episode, expectedId is null, cancellationToken).ConfigureAwait(false);
    }

    private async Task<TransitionResult> CompletePendingAsync(string group, StateRecord state, Episode episode, bool resume, CancellationToken cancellationToken)
    {
        var (pending, refused) = await ReadmitBootstrapIfNeededAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
        if (refused is not null)
        {
            return refused;
        }

        if ((resume || episode.JoinsGatedEntry) && RequiresGate(pending))
        {
            // The marker controls abandonment. Every unpublished gated state still needs current evidence.
            if (episode.Sequence.RecheckInstanceGate is not { } recheck)
            {
                return GateBlocked(episode, ranOut: false);
            }

            episode.GateRefreshed = true;
            await RefreshApprovalAsync(group, pending, episode, recheck, cancellationToken).ConfigureAwait(false);
        }

        return await VerifyAndPublishAsync(group, pending, episode, cancellationToken).ConfigureAwait(false);
    }

    private async Task<TransitionResult> RepeatDurableAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is { } lost)
        {
            return lost;
        }

        var check = await VerifyCommittedRecordsAsync(group, CommittedPhase(state), episode, cancellationToken, repair: false).ConfigureAwait(false);
        if (check?.Outcome == TransitionOutcome.CommitIncomplete ||
            (check is null && !await RecheckAsync(episode, cancellationToken).ConfigureAwait(false)))
        {
            return await VerifyAndPublishAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
        }

        return check ?? await DurableStepAsync(group, state, episode, cancellationToken).ConfigureAwait(false)
            ?? await VerifyAndPublishAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
    }

    private async Task<TransitionResult> VerifyAndPublishAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (!state.Durable && ExitSettleRecord.ConfirmedGeneration(state) is null &&
            WitnessExitBlocked(state.State, state.Direction, state.Prev, state.Field(RecoveryExitProven) != state.Id) is { } exit)
        {
            return exit;
        }

        for (var round = 0; round < options.BarrierRetries; round++)
        {
            episode.Final = null;
            if (await CommitRecordsAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is { } blocked)
            {
                return blocked;
            }

            if (await CompleteBeforePublicationAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is { } halted)
            {
                return halted;
            }

            if (await PublishVerifiedAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is { } result)
            {
                return result;
            }

            if (!await RefreshOnRetryAsync(group, state, episode, cancellationToken).ConfigureAwait(false))
            {
                return GateBlocked(episode);
            }

            episode.Blocked = "a generation changed or cannot be read since the final verification";
        }

        return Blocked(episode);
    }

    private async Task<TransitionResult?> PublishVerifiedAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (!await RecheckAsync(episode, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        // The control writes and the witness scan can outlast the approval that authorized them.
        if (episode.AlreadyDurable || !RequiresGate(state) || episode.Sequence.RecheckInstanceGate is not { } recheck)
        {
            return await DurableStepAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
        }

        if (episode.Approval?.Remaining() > TimeSpan.Zero &&
            await DurableStepAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is var result && result is not { NeedsGateEvidence: true })
        {
            return result;
        }

        // The final checks or the Redis deadline can use up the little lifetime the approval had left.
        await RefreshApprovalAsync(group, state, episode, recheck, cancellationToken).ConfigureAwait(false);
        return await DurableStepAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
    }

    private async Task<TransitionResult?> CompleteBeforePublicationAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.AlreadyDurable)
        {
            return null;
        }

        return await VerifyBootstrapSpendAsync(group, state, episode, cancellationToken).ConfigureAwait(false)
            ?? await CompleteWitnessWorkAsync(group, state, episode, cancellationToken).ConfigureAwait(false)
            ?? (episode.Sequence.BeforeDurable is { } hook ? await hook(cancellationToken).ConfigureAwait(false) : null);
    }

    private async Task<TransitionResult?> CommitRecordsAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (await ConfirmBootstrapEnrollmentAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is { } enrollmentBlocked)
        {
            return enrollmentBlocked;
        }

        for (var attempt = 0; attempt < options.BarrierRetries; attempt++)
        {
            episode.Blocked = null;
            if (await StartCommitAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is { } stopped)
            {
                if (episode.RefreshAdmission)
                {
                    continue;
                }

                return stopped;
            }

            if (await CheckPendingGateAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is { } gated)
            {
                return gated;
            }

            var result = await CommitStepAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
            if (result is null || result.Outcome != TransitionOutcome.CommitIncomplete)
            {
                return result;
            }
        }

        return Blocked(episode);
    }

    private async Task<TransitionResult?> StartCommitAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (LeaseLost(episode) is { } beforeSync)
        {
            return beforeSync;
        }

        if (await CheckPendingGateAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is { } gated)
        {
            return gated;
        }

        if (await PrepareRecoveryAdmissionAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is { } admissionFailure)
        {
            return admissionFailure;
        }

        if (await SyncStepAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is { } syncFailure)
        {
            return syncFailure;
        }

        if (LeaseLost(episode) is { } beforeCommit)
        {
            return beforeCommit;
        }

        if (!episode.AlreadyDurable && !episode.ExitEntered && episode.Sequence.BeforeCommit is { } hook)
        {
            // The marker guard accepts the claims against this same generation pair.
            if (episode.Sequence.AfterMarker is not null)
            {
                episode.ClaimGenerations = await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false);
                if (episode.ClaimGenerations is null)
                {
                    return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "the claim generations could not be read before OPEN");
                }
            }

            if (await hook(cancellationToken).ConfigureAwait(false) is { } stopped)
            {
                return stopped;
            }
        }

        return await CheckAdmissionBeforeMarkerAsync(episode, cancellationToken).ConfigureAwait(false)
            ?? await CheckApprovalReserveAsync(group, state, episode, cancellationToken).ConfigureAwait(false)
            ?? await CheckPendingGateAsync(group, state, episode, cancellationToken).ConfigureAwait(false)
            ?? await CheckApprovedClaimsAsync(episode, cancellationToken).ConfigureAwait(false)
            ?? await CommitBeginStepAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
    }

    private async Task<TransitionResult?> CheckAdmissionBeforeMarkerAsync(Episode episode, CancellationToken cancellationToken)
    {
        if (await AdmissionStillCurrentAsync(episode, cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        episode.RefreshAdmission = episode.PastMarker;
        return episode.PastMarker ? new TransitionResult(TransitionOutcome.CommitIncomplete) : AdmissionChanged();
    }

    private async Task<TransitionResult?> CheckPendingGateAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.AlreadyDurable || (!RequiresGate(state) && episode.Approval is null))
        {
            return null;
        }

        return episode.Approval is { ReadOpenClaims: not null } approval && approval.Matches(group, state) &&
            await ApprovalIsCurrentAsync(approval, cancellationToken).ConfigureAwait(false)
            ? null
            : GateBlocked(episode, ranOut: episode.Approval is { ReadOpenClaims: not null });
    }

    // A resumable stop, reported once: the stop of a sequence that is blocked is never Completed, and past the marker never an abort.
    private TransitionResult Blocked(Episode episode)
    {
        if (episode.Blocked is not { } why)
        {
            return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "a control record would not take the commit marker");
        }

        report?.Invoke(BarrierStuckAlert, why);
        return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: why);
    }

    // Both generations now, against the pair the final verification recorded; unknown is a mismatch.
    private async Task<bool> RecheckAsync(Episode episode, CancellationToken cancellationToken) =>
        episode.Final is { } final && await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is { } now && now == final.Generations &&
        (episode.Admission is null || episode.Admission.Generations == now);

    private async Task<bool> AdmissionStillCurrentAsync(Episode episode, CancellationToken cancellationToken) =>
        episode.Admission is null || await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) == episode.Admission.Generations;

    // On a side with a mark, the script that binds a generation proves it with a receipt.
    private MarkGuard? Guard(RecordSide side, string group, ServerGeneration? expected) => placement.Marks?.Guard(side, group, expected);

    private async Task<ServerGeneration?> ReadPrimaryGenerationAsync(RecordSide side, IServer server, CancellationToken cancellationToken) => placement.Marks is { } marks
        ? await marks.ReadRecordOwnerAsync(side, server, cancellationToken).ConfigureAwait(false)
        : RedisGenerationInfo.ParsePrimary(await RedisGenerationInfo.ReadAsync(server, cancellationToken).ConfigureAwait(false));

    private async Task<TransitionResult?> CommitBeginStepAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        var key = placement.State(group).Key;
        // A claim hook needs a write receipt from this connection even when the marker survived.
        // A gated resend writes the marker again too, so it checks the holds placed since a lost reply.
        var refreshMarkerProof = episode.Sequence.AfterMarker is not null;
        var guarded = refreshMarkerProof && !episode.PastMarker;
        var write = await WriteStateAsync(
            episode,
            gate => MoveScripts.CommitBeginOp(key, state.Id, episode.Sequence.Fence, guarded, gate, refreshMarkerProof || gate is not null)
                .Under(guarded ? Guard(RecordSide.Dst, group, null) : null),
            cancellationToken,
            reserve: IsPastAbandon(state, episode) ? TimeSpan.Zero : CommitReserve).ConfigureAwait(false);
        if (MarkerRefusal(episode, write) is { } refused)
        {
            return refused;
        }

        if (!write.Confirmed && Ladder(episode, write, RecordSide.Dst, "the commit marker") is { } stuck)
        {
            return stuck;
        }

        // Confirmed, or skipped by a way-back or an operator: the marker is written, so an abandon of this identity is refused from here on.
        episode.PastMarker = write.Code is MoveScripts.Written or MoveScripts.Repeated || episode.PastMarker;

        // The guard of the caller sees the generation the marker was written in; the marker stays, so the stop is resumable and the next attempt repairs and writes it again.
        episode.MarkerProof = write.Proof;
        return !episode.AlreadyDurable && episode.Sequence.AfterMarker is { } guard ? await guard(write.Proof, cancellationToken).ConfigureAwait(false) : null;
    }

    // Null when the marker was written, or when nothing tells that it was not.
    private TransitionResult? MarkerRefusal(Episode episode, RecordWrite write) => write.Code switch
    {
        RecordWrite.NoCode or MoveScripts.Written or MoveScripts.Repeated => null,
        MoveScripts.LeaseNotHeld => new TransitionResult(TransitionOutcome.LeaseLost, Detail: "the server found the lease held by another controller"),
        MoveScripts.DurableGenerationUnverified => GuardedActivationUnavailable(),
        MoveScripts.GateExpired => GateBlocked(episode),
        _ => new TransitionResult(TransitionOutcome.StateChanged, Detail: "the identity was replaced before its commit began"),
    };

    private async Task<(TransitionResult? Stop, ConnectionProof? Proof)> PrepareClaimActivationAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.AlreadyDurable || episode.Sequence.AfterMarker is not { } settle)
        {
            return (null, null);
        }

        // The destination acknowledges the commit on its verified primary while dur is still zero.
        var key = placement.State(group).Key;
        var write = await WriteStateAsync(
            episode,
            gate => MoveScripts.DurableOp(key, state.Id, episode.Sequence.Release, episode.Sequence.Fence, stage: true, gate: gate),
            cancellationToken).ConfigureAwait(false);
        if (write.Code == MoveScripts.LeaseNotHeld)
        {
            return (DestinationLeaseLost(), null);
        }

        if (write.Code == MoveScripts.GateExpired)
        {
            return (GateBlocked(episode), null);
        }

        if (write.Code != MoveScripts.Written || write.Proof is not { } proof || episode.Final is not { } final ||
            !generations.MatchesProof(RecordSide.Dst, final.Generations.Dst, proof))
        {
            return (ActivationStuck("the destination commit could not be bound to the verified generation"), null);
        }

        // A Src promotion can occur during the last Dst read or while the staged write is in flight.
        // A failed settlement leaves dur=0 so Resume can repair OPEN before activating this identity.
        var stopped = await settle(episode.MarkerProof, cancellationToken).ConfigureAwait(false);
        return (stopped, proof);
    }

    private async Task<TransitionResult?> DurableGuardAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (LeaseLost(episode) is { } expired)
        {
            return expired;
        }

        if (await CheckPendingGateAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is { } gated)
        {
            return gated;
        }

        return !episode.AlreadyDurable && episode.Approval is { } approval && episode.Final?.Generations != approval.Generations ? GateBlocked(episode) : null;
    }

    private Task<RecordWrite> WriteDurableAsync(string group, StateRecord state, Episode episode, ConnectionProof? proof, BoundControl? control, CancellationToken cancellationToken)
    {
        var key = placement.State(group).Key;
        var owner = episode.Final?.DestinationOwner;
        var guard = (owner?.Generation ?? proof?.Generation) is { } bound ? Guard(RecordSide.Dst, group, bound) : null;
        return WriteStateAsync(
            episode,
            gate => MoveScripts.DurableOp(key, state.Id, episode.Sequence.Release, episode.Sequence.Fence, owner?.Generation, generation: proof, gate: gate, control: control).Under(guard),
            cancellationToken,
            owner is { } primary ? server => VerifyOwnerAsync(server, primary, episode, cancellationToken) : null);
    }

    private async Task<RecordWrite> WriteStateAsync(Episode episode, Func<InstanceGateWrite?, RecordOp> plan, CancellationToken cancellationToken, Func<IServer, Task<bool>>? verifyOwner = null, TimeSpan reserve = default)
    {
        InstanceGateWrite? gate = null;
        if (!episode.AlreadyDurable && episode.Approval is { } approval)
        {
            if (await dstState.ReadOwnerTimeAsync(cancellationToken).ConfigureAwait(false) is not { } redisTime ||
                approval.ForWrite(redisTime, reserve) is not { } authorizedWrite)
            {
                return new RecordWrite(BarrierOutcome.NotConfirmed, MoveScripts.GateExpired, null, 0);
            }

            gate = authorizedWrite;
        }

        var operation = plan(gate);
        return verifyOwner is null
            ? await dstState.RunAsync(operation, episode.WayBack).ConfigureAwait(false)
            : await dstState.RunFencedAsync(operation, verifyOwner).ConfigureAwait(false);
    }

    private async Task<bool> VerifyOwnerAsync(IServer server, (EndPoint Endpoint, ServerGeneration Generation) expected, Episode episode, CancellationToken cancellationToken) =>
        EndPointMatch.Same(server.EndPoint, expected.Endpoint) &&
        episode.Approval is { ReadOpenClaims: { } readClaims } approval && await readClaims(cancellationToken).ConfigureAwait(false) &&
        await generations.ReadAsync(RecordSide.Dst, cancellationToken).ConfigureAwait(false) == episode.Final!.Generations.Dst &&
        await generations.ReadAsync(RecordSide.Src, cancellationToken).ConfigureAwait(false) == episode.Final.Generations.Src &&
        await ReadPrimaryGenerationAsync(RecordSide.Dst, server, cancellationToken).ConfigureAwait(false) == expected.Generation &&
        approval.Remaining() > TimeSpan.Zero;

    private async Task<TransitionResult?> DurableStepAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (await DurableGuardAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is { } refused)
        {
            return refused;
        }

        if (IsPendingBootstrap(state))
        {
            return await PublishBoundAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
        }

        var (stopped, proof) = await PrepareClaimActivationAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
        if (stopped is not null)
        {
            return stopped;
        }

        // Every recovery publishes only over a committed Dst control, checked in the same operation as the write.
        BoundControl? control = null;
        if (RecoveryAdmission.Required(state))
        {
            if (BoundPublicationControl(group) is not { } key)
            {
                return ActivationStuck("the publication requires one Dst control that can be checked with the state");
            }

            control = new BoundControl(key, state.Ep, state.State, state.Direction, state.NPop);
        }

        // The script checks one primary generation, so the settled claim and the approved owner must name the same one.
        if (proof is { } settled && episode.Final?.DestinationOwner is { } owner &&
            (owner.Generation.RunId != settled.RunId || owner.Generation.ReplicationId != settled.ReplicationId))
        {
            return ActivationStuck("the approved destination owner is not the settled generation");
        }

        var write = await WriteDurableAsync(group, state, episode, proof, control, cancellationToken).ConfigureAwait(false);
        return control is not null && write.Code == MoveScripts.ExpectationFailed
            ? await BoundRefusalAsync(group, state, cancellationToken).ConfigureAwait(false)
            : await CompleteDurableWriteAsync(group, state, episode, proof, write, cancellationToken).ConfigureAwait(false);
    }

    // A changed id or a quarantine mark refuses the write as it does without a control, so only a state that still holds blames the control.
    private async Task<TransitionResult> BoundRefusalAsync(string group, StateRecord state, CancellationToken cancellationToken) =>
        await ReadStateAsync(group, cancellationToken).ConfigureAwait(false) is { } stored && stored.Id == state.Id && !InstanceWitness.IsQuarantined(stored)
            ? ActivationStuck("the publication must reverify the committed Dst control")
            : new TransitionResult(TransitionOutcome.StateChanged, Detail: "the stored id changed before DURABLE");

    private RedisKey? BoundPublicationControl(string group)
    {
        var names = placement.Names(RecordSide.Dst);
        if (!names.Cluster)
        {
            return names.Control(group, 0);
        }

        // A bootstrap must publish in the same Redis operation that checks its Dst control.
        var stateSlot = HashSlot.Of(placement.State(group).Key.ToString());
        return !names.NeedsContractSlotIndex && names.FixedContractSlot == stateSlot ? names.Control(group, stateSlot) : (RedisKey?)null;
    }

    private async Task<TransitionResult> PublishBoundAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.Sequence.Fence is null)
        {
            return DestinationLeaseLost();
        }

        if (BoundPublicationControl(group) is not { } control || episode.Final is not { } final)
        {
            return ActivationStuck("the publication requires one Dst control that can be checked with the state");
        }

        var publication = new BoundPublication(
            placement.State(group).Key, control, episode.Sequence.Fence, state.Ep, state.Id, final.Generations.Dst, state.State, state.Direction, state.NPop, IsPendingBootstrap(state), episode.Sequence.Release)
        {
            Guard = Guard(RecordSide.Dst, group, final.Generations.Dst),
        };
        var write = await dstState.RunBoundPublicationAsync(
            publication,
            _ => RecheckAsync(episode, cancellationToken),
            (endpoint, ct) => conns.WatchControlAsync(RecordSide.Dst, endpoint, ct),
            cancellationToken).ConfigureAwait(false);
        return await CompleteDurableWriteAsync(group, state, episode, null, write, cancellationToken).ConfigureAwait(false)
            ?? ActivationStuck("the publication must reverify the committed Dst control after promotion");
    }

    private async Task<TransitionResult?> CompleteDurableWriteAsync(string group, StateRecord state, Episode episode, ConnectionProof? proof, RecordWrite write, CancellationToken cancellationToken)
    {
        if (write.Outcome == BarrierOutcome.OwnerChanged || write.Code == MoveScripts.DurableOwnerChanged)
        {
            // A settled claim is repaired by Resume, so only an unclaimed move verifies again here.
            return proof is null ? null : ActivationStuck("the destination activation could not verify the settled generation");
        }

        if (write.Code == MoveScripts.GateExpired)
        {
            return GateBlocked(episode);
        }

        if (write.Code == MoveScripts.LeaseNotHeld)
        {
            return DestinationLeaseLost();
        }

        if (write.Code == MoveScripts.DurableGenerationUnverified)
        {
            return ActivationStuck("the destination activation could not verify the settled generation");
        }

        if (write.Code != RecordWrite.NoCode && write.Code != MoveScripts.Written)
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: "the stored id changed before DURABLE");
        }

        if (proof is { } expected && !expected.SameGeneration(write.Proof))
        {
            return ActivationStuck("the destination activation did not prove the settled generation");
        }

        if (write.Confirmed && write.Code == MoveScripts.Written)
        {
            return await FinishAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
        }

        return await SettleDurableAsync(group, state, episode, write, cancellationToken).ConfigureAwait(false);
    }

    private async Task<TransitionResult> SettleDurableAsync(string group, StateRecord state, Episode episode, RecordWrite write, CancellationToken cancellationToken)
    {
        // Not confirmed, or confirmed with no code to show it applied: the identity, dur and the release certificate are read back. Only a state that shows all of them
        // is complete (an unconfirmed WAIT after an applied write is wait_skipped); anything else is resumable, and never reported as done.
        var shown = await DurableShownAsync(group, state.Id, episode.Sequence.Release).ConfigureAwait(false) == true;

        // The completion after DURABLE needs the lease: without it the successor finishes, and the detail says whether DURABLE applied.
        if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is { } lost)
        {
            return shown ? lost with { Detail = "DURABLE is applied, but the lease was lost before the completion; the successor finishes it" } : lost;
        }

        if (!shown)
        {
            report?.Invoke(BarrierStuckAlert, "the DURABLE write of the state is not proven");
            return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "the DURABLE write is not proven applied; ResumeAsync repeats it");
        }

        if (!write.Confirmed)
        {
            NoteSkipped(episode, "the DURABLE write of the state");
        }

        return await FinishAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
    }

    private async Task<(EndPoint Endpoint, ServerGeneration Generation)?> ReadDestinationOwnerAsync(string group, CancellationToken cancellationToken)
    {
        var database = conns.Barrier(RecordSide.Dst);
        try
        {
            var endpoint = await database.IdentifyEndpointAsync(placement.State(group).Key, Master).WaitAsync(cancellationToken).ConfigureAwait(false);
            return endpoint is not null && await ReadPrimaryGenerationAsync(RecordSide.Dst, database.Multiplexer.GetServer(endpoint), cancellationToken).ConfigureAwait(false) is { } generation
                ? (endpoint, generation)
                : null;
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
        {
            return null;
        }
    }

    private async Task<TransitionResult> FinishAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (contracts is not null && episode.JournalAvailable == true && state.State is KeyMoveStates.Done or KeyMoveStates.Off)
        {
            try
            {
                if (!await contracts.CompleteAsync(group, cancellationToken).ConfigureAwait(false))
                {
                    report?.Invoke(BarrierStuckAlert, "A checked write arrived before token cleanup completed.");
                    return ContractHold();
                }
            }
            catch (Exception ex) when (ContractJournal.Unavailable(ex))
            {
                report?.Invoke("move_contract_hold_unconfirmed", "The token inventory could not be cleaned during group completion.");
            }
        }

        if (state.Field(InstanceWitness.QuarantineRelease) == state.Id)
        {
            report?.Invoke("witness_quarantine_released", "the checkpointed recovery is durable");
        }

        return new TransitionResult(TransitionOutcome.Completed, episode.WaitSkipped);
    }

    private async Task<bool> HeldByContractAsync(string group, Episode episode, CancellationToken cancellationToken)
    {
        if (contracts is null)
        {
            return false;
        }

        if (episode.JournalAvailable is null)
        {
            try
            {
                if (await contracts.HasUnfinishedAsync(group, cancellationToken).ConfigureAwait(false))
                {
                    return true;
                }

                episode.JournalAvailable = true;
            }
            catch (Exception ex) when (ContractJournal.Unavailable(ex))
            {
                episode.JournalAvailable = false;
            }
        }

        return episode.JournalAvailable == false && !episode.WayBack;
    }

    // Whether the Dst state shows this identity as durable with the release certificate DURABLE writes; null when it cannot be read.
    private async Task<bool?> DurableShownAsync(string group, string id, string release)
    {
        try
        {
            var read = StateRecord.Parse(await conns.Barrier(RecordSide.Dst).HashGetAllAsync(placement.State(group).Key, Master).ConfigureAwait(false));
            return read is not null && read.Id == id && read.Durable && (release.Length == 0 || read.Release == release);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }
    }

    private Task<StateRecord?> ReadStateAsync(string group, CancellationToken cancellationToken)
    {
        var (_, key) = placement.State(group);
        return ReadAsync();

        async Task<StateRecord?> ReadAsync() =>
            StateRecord.Parse(await conns.Barrier(RecordSide.Dst).HashGetAllAsync(key, Master).WaitAsync(cancellationToken).ConfigureAwait(false));
    }

    private void NoteSkipped(Episode episode, string what)
    {
        episode.WaitSkipped = true;
        report?.Invoke("wait_skipped", what);
    }

    private TransitionResult ActivationStuck(string detail) =>
        SequenceFailures.ActivationStuck(report, BarrierStuckAlert, detail);

    private TransitionResult GuardedActivationUnavailable() =>
        SequenceFailures.GuardedActivationUnavailable(report, GuardedActivationDetail);

    private async Task<TransitionResult?> CheckStartAsync(string group, Episode episode, CancellationToken cancellationToken)
    {
        if (await HeldByContractAsync(group, episode, cancellationToken).ConfigureAwait(false))
        {
            return ContractHold();
        }

        if (LeaseLost(episode) is { } lost)
        {
            return lost;
        }

        return episode.Sequence.AfterMarker is null || await CanActivateClaimAsync(group, bindPublication: true, cancellationToken).ConfigureAwait(false)
            ? null
            : GuardedActivationUnavailable();
    }

    // Confirmed or NoReplica go on. Anything else before the marker waits (barrier_stuck), unless the sequence is a way-back one or skips barriers; from the marker on it is wait_skipped.
    private TransitionResult? Ladder(Episode episode, RecordWrite write, RecordSide side, string what)
    {
        if (write.Confirmed)
        {
            return null;
        }

        if (episode.PastMarker || episode.Sequence.SkipBarriers || episode.Sequence.WayBack)
        {
            NoteSkipped(episode, what);
            return null;
        }

        return NotOnReplica(side, what);
    }

    private TransitionResult NotOnReplica(RecordSide side, string what)
    {
        report?.Invoke(BarrierStuckAlert, what);
        report?.Invoke("server_unreachable", side.ToString().ToLowerInvariant());
        return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: $"{what} is not on a replica of the {side} server");
    }

    private sealed class Episode(SequenceOptions sequence, long sourceMark, long destinationMark)
    {
        public SequenceOptions Sequence { get; } = sequence;

        public GenerationPair? ClaimGenerations { get; set; }

        public ConnectionProof? MarkerProof { get; set; }

        public long SourceMark { get; set; } = sourceMark;

        public long DestinationMark { get; set; } = destinationMark;

        public bool WaitSkipped { get; set; }

        public bool? JournalAvailable { get; set; } = sequence.ContractJournalAvailable;

        /// <summary>The final verification of the commit attempt in progress; null until one has covered both servers under unchanged generations.</summary>
        public FinalVerification? Final { get; set; }

        public RecoveryAdmission? Admission { get; set; }

        /// <summary>The admission a resume matched to the stored digest through the receipts of its own control writes, and that digest.</summary>
        public (RecoveryAdmission Admission, string Digest)? MatchedAdmission { get; set; }

        public bool RefreshAdmission { get; set; }

        public bool JoinsGatedEntry { get; set; }

        /// <summary>Why the last commit attempt could not reach the recheck, for the one alert of a sequence that stops blocked.</summary>
        public string? Blocked { get; set; }

        public InstanceGateApproval? Approval { get; set; } = sequence.GateApproval;

        public bool GateRefreshed { get; set; }

        /// <summary>What the last recheck of the gates refused; empty once one accepts.</summary>
        public IReadOnlyList<GateFailure> GateFailures { get; set; } = [];

        /// <summary>The commit marker is confirmed or this is a completion: from here on nothing aborts.</summary>
        public bool PastMarker { get; set; }

        /// <summary>The stored state is already durable: its hooks passed before DURABLE, so a repair rewrites the records without them.</summary>
        public bool AlreadyDurable { get; set; }

        /// <summary>Both sides entered the exit: its hooks ran before the kept enter, so the commit runs without them.</summary>
        public bool ExitEntered { get; set; }

        public bool WayBack => Sequence.WayBack || Sequence.SkipAtOnce;
    }
}
