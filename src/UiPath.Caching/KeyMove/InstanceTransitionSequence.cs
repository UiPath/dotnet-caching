using System.Net;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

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
    ContractJournal? contracts = null) : ITransitionSequence
{
    private const string BarrierStuckAlert = "barrier_stuck";
    private const CommandFlags Master = CommandFlags.DemandMaster;

    private FinalVerification? _lastFinal;

    internal FinalVerification? LastFinal => Volatile.Read(ref _lastFinal);

    public Task<bool> CanActivateClaimAsync(string group, bool bindPublication, CancellationToken cancellationToken) =>
        dstState.CanGuardActivationAsync(cancellationToken);

    public async Task<TransitionResult> RunAsync(string group, StateExpectation expected, StateTarget target, SequenceOptions? sequence, CancellationToken cancellationToken)
    {
        var episode = StartEpisode(group, sequence);
        if (await CheckStartAsync(group, episode, cancellationToken).ConfigureAwait(false) is { } blocked)
        {
            return blocked;
        }

        var key = placement.State(group).Key;
        var write = await dstState.RunAsync(MoveScripts.TransitOp(key, expected, target, episode.Sequence.Fence), episode.WayBack).ConfigureAwait(false);
        if (write.Code == MoveScripts.LeaseNotHeld)
        {
            return new TransitionResult(TransitionOutcome.LeaseLost, Detail: "the server found the lease held by another controller");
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
                return stuck;
            }
        }

        return await CompleteAsync(group, episode, target.Id, readCommitEvidence: write.Code != MoveScripts.Written, cancellationToken).ConfigureAwait(false);
    }

    public async Task<TransitionResult> AbandonAsync(string group, bool advertAcknowledges, long updatedAt, SequenceOptions? sequence, CancellationToken cancellationToken)
    {
        ValidateLease(group, sequence);
        var state = await ReadStateAsync(group, cancellationToken).ConfigureAwait(false);
        if (state is null || state.Durable || advertAcknowledges || state.Field(StateFields.CommitBegun) == state.Id)
        {
            return new TransitionResult(TransitionOutcome.AbandonRefused, Detail: "the transition is committed, acknowledged or absent");
        }

        var committed = await AnyCommittedAsync(group, state.Ep, cancellationToken).ConfigureAwait(false);
        if (committed is null)
        {
            report?.Invoke(BarrierStuckAlert, "a server could not be read for the abandon");
            return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: "a server could not be read, so the abandon cannot be checked");
        }

        if (committed == true)
        {
            return new TransitionResult(TransitionOutcome.AbandonRefused, Detail: "a control record already shows dur=1 at this ep");
        }

        var prev = state.Prev.Split(':');
        var target = new StateTarget(prev[0], prev[1], int.Parse(prev[2], System.Globalization.CultureInfo.InvariantCulture), state.Ep + 1, MoveScripts.NewNonce(), state.Prev, updatedAt);
        return await RunAsync(group, StateExpectation.Holding(state.Ep, state.Id, 0, abandon: true), target, (sequence ?? new SequenceOptions()) with { SkipAtOnce = true, WayBack = true }, cancellationToken).ConfigureAwait(false);
    }

    public async Task<TransitionResult> ResumeAsync(string group, SequenceOptions? sequence, CancellationToken cancellationToken)
    {
        var episode = StartEpisode(group, sequence);
        return await CompleteAsync(group, episode, null, readCommitEvidence: true, cancellationToken).ConfigureAwait(false);
    }

    private static TransitionResult? LeaseLost(Episode episode) =>
        episode.Sequence.HoldsLease is { } holds && !holds() ? new TransitionResult(TransitionOutcome.LeaseLost, Detail: "the controller no longer holds the lease") : null;

    private static TransitionResult DestinationLeaseLost() =>
        new(TransitionOutcome.LeaseLost, Detail: "the destination lease could not be verified");

    private static TransitionResult ContractHold() =>
        new(TransitionOutcome.BarrierStuck, Detail: "checked keys need reconciliation");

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
    private async Task<TransitionResult?> CheckLeaseAsync(Episode episode, CancellationToken cancellationToken)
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
            return DestinationLeaseLost();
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

        return await VerifyAndPublishAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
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

        return check ?? await DurableStepAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
    }

    private async Task<TransitionResult> VerifyAndPublishAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        var rechecked = false;
        for (var round = 0; round < options.BarrierRetries && !rechecked; round++)
        {
            episode.Final = null;
            if (await CommitRecordsAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is { } blocked)
            {
                return blocked;
            }

            if (!episode.AlreadyDurable && episode.Sequence.BeforeDurable is { } beforeDurable && await beforeDurable(cancellationToken).ConfigureAwait(false) is { } halted)
            {
                return halted;
            }

            // The recheck is a step of its own, just before DURABLE: a generation that differs or cannot be read means the verification may no longer hold.
            rechecked = await RecheckAsync(episode, cancellationToken).ConfigureAwait(false);
            if (!rechecked)
            {
                episode.Blocked = "a generation changed or cannot be read since the final verification";
            }
        }

        if (!rechecked)
        {
            return Blocked(episode);
        }

        return await DurableStepAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
    }

    private async Task<TransitionResult?> CommitRecordsAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        for (var attempt = 0; attempt < options.BarrierRetries; attempt++)
        {
            episode.Blocked = null;
            if (await StartCommitAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is { } stopped)
            {
                return stopped;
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

        if (await SyncStepAsync(group, state, episode, cancellationToken).ConfigureAwait(false) is { } syncFailure)
        {
            return syncFailure;
        }

        if (LeaseLost(episode) is { } beforeCommit)
        {
            return beforeCommit;
        }

        if (!episode.AlreadyDurable && episode.Sequence.BeforeCommit is { } hook)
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

        return await CommitBeginStepAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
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
        episode.Final is { } final && await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is { } now && now == final.Generations;

    private async Task<TransitionResult?> CommitBeginStepAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        var key = placement.State(group).Key;
        var guarded = episode.Sequence.AfterMarker is not null && !episode.PastMarker;
        var write = await dstState.RunAsync(MoveScripts.CommitBeginOp(key, state.Id, episode.Sequence.Fence, guarded), episode.WayBack).ConfigureAwait(false);
        if (write.Code == MoveScripts.LeaseNotHeld)
        {
            return new TransitionResult(TransitionOutcome.LeaseLost, Detail: "the server found the lease held by another controller");
        }

        if (write.Code == MoveScripts.DurableGenerationUnverified)
        {
            return GuardedActivationUnavailable();
        }

        if (write.Code != RecordWrite.NoCode && write.Code != MoveScripts.Written)
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: "the identity was replaced before its commit began");
        }

        if (!write.Confirmed && Ladder(episode, write, RecordSide.Dst, "the commit marker") is { } stuck)
        {
            return stuck;
        }

        // Confirmed, or skipped by a way-back or an operator: the marker is written, so an abandon of this identity is refused from here on.
        episode.PastMarker = write.Code == MoveScripts.Written || episode.PastMarker;

        // The guard of the caller sees the generation the marker was written in; the marker stays, so the stop is resumable and the next attempt repairs and writes it again.
        episode.MarkerProof = write.Proof;
        return !episode.AlreadyDurable && episode.Sequence.AfterMarker is { } guard ? await guard(write.Proof, cancellationToken).ConfigureAwait(false) : null;
    }

    private async Task<(TransitionResult? Stop, ConnectionProof? Proof)> PrepareClaimActivationAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.AlreadyDurable || episode.Sequence.AfterMarker is not { } settle)
        {
            return (null, null);
        }

        // The destination acknowledges the commit on its verified primary while dur is still zero.
        var key = placement.State(group).Key;
        var write = await dstState.RunAsync(MoveScripts.DurableOp(key, state.Id, episode.Sequence.Release, episode.Sequence.Fence, stage: true), episode.WayBack).ConfigureAwait(false);
        if (write.Code == MoveScripts.LeaseNotHeld)
        {
            return (DestinationLeaseLost(), null);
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

    private async Task<TransitionResult> DurableStepAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (LeaseLost(episode) is { } expired)
        {
            return expired;
        }

        var (stopped, proof) = await PrepareClaimActivationAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
        if (stopped is not null)
        {
            return stopped;
        }

        var key = placement.State(group).Key;
        var write = await dstState.RunAsync(MoveScripts.DurableOp(key, state.Id, episode.Sequence.Release, episode.Sequence.Fence, generation: proof), episode.WayBack).ConfigureAwait(false);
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

    private TransitionResult ActivationStuck(string detail)
    {
        report?.Invoke(BarrierStuckAlert, detail);
        return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: detail);
    }

    private TransitionResult GuardedActivationUnavailable()
    {
        report?.Invoke(KeyMoveGateIds.GuardedActivationUnavailable, "the destination cannot guard claim activation with EVAL");
        return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: KeyMoveGateIds.GuardedActivationUnavailable);
    }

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

        return episode.Sequence.AfterMarker is null || await dstState.CanGuardActivationAsync(cancellationToken).ConfigureAwait(false)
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

        /// <summary>Why the last commit attempt could not reach the recheck, for the one alert of a sequence that stops blocked.</summary>
        public string? Blocked { get; set; }

        /// <summary>The commit marker is confirmed or this is a completion: from here on nothing aborts.</summary>
        public bool PastMarker { get; set; }

        /// <summary>The stored state is already durable: its hooks passed before DURABLE, so a repair rewrites the records without them.</summary>
        public bool AlreadyDurable { get; set; }

        public bool WayBack => Sequence.WayBack || Sequence.SkipAtOnce;
    }
}
