using System.Globalization;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    private static bool PrepareQuarantineOptions(StateTarget target, SequenceOptions? sequence, out SequenceOptions? prepared)
    {
        prepared = sequence;
        if (!target.QuarantineWitnessRepair && target.ReleaseWitnessQuarantine is null)
        {
            return true;
        }

        if (sequence?.Fence is null)
        {
            return false;
        }

        prepared = new SequenceOptions(Fence: sequence.Fence, HoldsLease: sequence.HoldsLease, ReadWitnessRepairInventory: sequence.ReadWitnessRepairInventory);
        return true;
    }

    private static bool CanResumeQuarantine(StateRecord state, RecoveryAdmission admission)
    {
        var approved = state.Field(InstanceWitness.QuarantinedRepair);
        var epoch = state.Ep.ToString(CultureInfo.InvariantCulture);
        var controls = admission.Src.Values.Concat(admission.Dst.Values);
        return approved.Length != 0 && controls.Any(IsTarget) && controls.All(Allowed);

        bool IsTarget(RecoveryControlIdentity held) => held.Epoch == epoch && held.Id == state.Id;
        bool Allowed(RecoveryControlIdentity held) => !held.Present || IsTarget(held) || held.Id == approved && held.Repair == approved;
    }

    private async Task<TransitionResult?> PrepareQuarantineAdmissionAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.Admission is not null || !RecoveryAdmission.Required(state))
        {
            return await PrepareRecoveryAdmissionAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
        }

        if (await ReadRecoveryGenerationAsync(cancellationToken).ConfigureAwait(false) is not { } before ||
            await ReadRecoveryAdmissionAsync(group, state, before, pastMarker: false, cancellationToken).ConfigureAwait(false) is not { } refreshed ||
            refreshed.Digest != state.Field(StateFields.RecoveryAdmission) && !CanResumeQuarantine(state, refreshed))
        {
            return AdmissionChanged();
        }

        // The operator authorized fencing the recorded repair. A partially installed quarantine can finish with the same authority.
        episode.Admission = refreshed;
        return null;
    }

    private async Task<(StateTarget Target, TransitionResult? Refused)> PrepareQuarantineReleaseAsync(
        string group, StateRecord stored, StateTarget target, Episode episode, CancellationToken cancellationToken)
    {
        if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is { } lost)
        {
            return (target, lost);
        }

        var phase = SyncedPhase(stored);
        if (await VerifyCommittedRecordsAsync(group, phase, episode, cancellationToken, repair: false).ConfigureAwait(false) is { } refusal)
        {
            return (target, refusal);
        }

        try
        {
            var (prepared, verified) = await placement.Witnesses(generations, time).PrepareQuarantineReleaseAsync(group, stored, target, episode.Sequence, cancellationToken).ConfigureAwait(false);
            if (verified && await RecheckAsync(episode, cancellationToken).ConfigureAwait(false))
            {
                return (prepared, await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false));
            }
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return (target, new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: ex.Message));
        }

        return (target, new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "the quarantine still has unproven witness evidence"));
    }

    private async Task<TransitionResult> FenceWitnessQuarantineAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.Sequence.Fence is not { } fence)
        {
            return DestinationLeaseLost();
        }

        if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is { } lost)
        {
            return lost;
        }

        episode = new Episode(new SequenceOptions(Fence: fence, HoldsLease: episode.Sequence.HoldsLease), episode.SourceMark, episode.DestinationMark)
        {
            Admission = episode.Admission,
        };
        // A quarantine installs controls with CTLSYNC only. Their pending identity fences data operations until release.
        var phase = SyncedPhase(state);
        var verified = await VerifyCommittedRecordsAsync(group, phase, episode, cancellationToken, repair: false).ConfigureAwait(false);
        if (verified?.Outcome == TransitionOutcome.CommitIncomplete)
        {
            verified = await PrepareQuarantineAdmissionAsync(group, state, episode, cancellationToken).ConfigureAwait(false) ??
                await SyncStepAsync(group, state, episode, cancellationToken).ConfigureAwait(false) ??
                await VerifyCommittedRecordsAsync(group, phase, episode, cancellationToken, repair: false).ConfigureAwait(false);
        }

        if (verified is not null)
        {
            return verified;
        }

        if (!await RecheckAsync(episode, cancellationToken).ConfigureAwait(false))
        {
            return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "the quarantine fence changed during verification");
        }

        return await ReportQuarantineAsync(group, state, fence).ConfigureAwait(false);
    }

    private async Task<TransitionResult> ReportQuarantineAsync(string group, StateRecord state, LeaseFence fence)
    {
        const string detail = "both controls are fenced and the group stays unpublished";
        try
        {
            var code = await placement.WitnessScripts(RecordSide.Dst)
                .MarkQuarantineReportedAsync(placement.State(group).Key, state.Id, fence).ConfigureAwait(false);
            switch (code)
            {
                case MoveScripts.Written:
                    report?.Invoke("witness_repair_quarantined", detail);
                    break;
                case MoveScripts.Repeated:
                    break;
                case MoveScripts.LeaseNotHeld:
                    return DestinationLeaseLost();
                default:
                    return new TransitionResult(TransitionOutcome.StateChanged, Detail: "the quarantine identity changed before reporting");
            }

            return new TransitionResult(TransitionOutcome.WitnessRepairQuarantined, Detail: detail);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: ex.Message);
        }
    }

    private async Task<TransitionResult?> RepairQuarantineSideAsync(
        string group, StateRecord state, InstanceWitness witness, Episode episode, Func<Task<bool>> holdsLease, CancellationToken cancellationToken)
    {
        if (await RefreshReleaseScopeAsync(group, state, witness, episode, cancellationToken).ConfigureAwait(false) is { } refreshed)
        {
            return refreshed;
        }

        var source = InstanceWitness.NeedsReleaseSide(state, RecordSide.Src);
        var destination = InstanceWitness.NeedsReleaseSide(state, RecordSide.Dst);
        if (!source && !destination)
        {
            return null;
        }

        var side = source ? RecordSide.Src : RecordSide.Dst;
        if (episode.Sequence.Fence is not { } fence ||
            !await witness.FinishReleaseSideAsync(group, state, side, episode.Sequence, holdsLease, cancellationToken).ConfigureAwait(false) ||
            !await holdsLease().ConfigureAwait(false))
        {
            return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "the quarantine side repair is unproven");
        }

        var progress = MoveScripts.PendingIdentityFieldOp(placement.State(group).Key, state.Id, InstanceWitness.QuarantineRelease, InstanceWitness.ReleaseProgress(side), fence);
        var write = await dstState.RunAsync(progress, wayBack: false).ConfigureAwait(false);
        return write is { Confirmed: true, Code: MoveScripts.Written } && !(source && destination)
            ? null
            : new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "the quarantine release is pending side repair or confirmation");
    }

    private async Task<TransitionResult?> RefreshReleaseScopeAsync(
        string group, StateRecord state, InstanceWitness witness, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.Sequence.Fence is not { } fence ||
            await witness.ReadReleaseChangesAsync(group, state, episode.Sequence, cancellationToken).ConfigureAwait(false) is not { } changes ||
            !await RecheckAsync(episode, cancellationToken).ConfigureAwait(false))
        {
            return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "the quarantine scope needs a stable witness inventory");
        }

        foreach (var change in changes)
        {
            if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is { } lost)
            {
                return lost;
            }

            var op = MoveScripts.ReviseReleaseScopeOp(placement.State(group).Key, state.Id, change, fence);
            if (await dstState.RunAsync(op, wayBack: false).ConfigureAwait(false) is not { Confirmed: true, Code: MoveScripts.Written })
            {
                return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "the revised quarantine scope is unconfirmed");
            }
        }

        return changes.Length == 0 ? null : new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "resume the quarantine release with its revised scope");
    }
}
