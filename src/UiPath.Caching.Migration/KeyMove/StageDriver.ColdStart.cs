namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class StageDriver
{
    /// <summary>The cold marker of an abandon whose move held no claim.</summary>
    internal const string NoClaim = "-";

    // The abandon from done to off. A stored marker on the state records that the operator's abandon began, so a leader that takes over repeats the missing step.
    private async Task<TransitionResult?> ColdStartAsync(string group, StateRecord state, StepInput input, CancellationToken cancellationToken)
    {
        var key = services.Names.State(group);
        var marker = state.Field(StateFields.ColdStart);
        if (state.State != KeyMoveStates.Done)
        {
            return await PurgeAfterFlipAsync(group, state, marker, input, cancellationToken).ConfigureAwait(false);
        }

        if (marker.Length == 0)
        {
            marker = state.Claim.Length > 0 ? state.Claim : NoClaim;
            if (await services.Scripts.FieldsAsync(key, state.Id, [(StateFields.ColdStart, marker)], [], Fence(group)).ConfigureAwait(false) != MoveScripts.Written)
            {
                return null;
            }

            Notify(group, "abandon_started", ApprovalKinds.Abandon);
            KeyMoveTelemetry.CountExceptionOperation(group, ApprovalKinds.Abandon);
        }

        return await FlipOffAsync(group, state, marker, cancellationToken).ConfigureAwait(false);
    }

    private async Task<TransitionResult?> FlipOffAsync(string group, StateRecord state, string marker, CancellationToken cancellationToken)
    {
        // The claim stays open until the sweep stores lswept. A claim that binds publication is checked against its peer again, open or not, and guards the flip's marker.
        var bound = marker != NoClaim && services.Claim.BindsPublication;
        if (marker != NoClaim && (state.Swept == state.Id || bound) && Settle(group, await services.Claim.ReopenAsync(group, marker, Fence(group), cancellationToken).ConfigureAwait(false)) != ClaimOutcome.Done)
        {
            Notify(group, "abandon_refused", "the move claim could not be reopened");
            return null;
        }

        var ep = state.Ep + 1;
        var target = new StateTarget(KeyMoveStates.Off, "none", 0, ep, MoveScripts.NewNonce(), StateRecord.FormatPrev(state.State, state.Direction, state.NPop, state.Ep, state.Id), time.GetUtcNow().ToUnixTimeMilliseconds(), Clear: [StateFields.Fg, StateFields.Rg]);
        if (services.Evidence is { } evidence)
        {
            // The field left with the move, and the purge that follows proves its deletes again.
            target = WiredEvidence.Bind(target, evidence.Simple, state);
        }

        var sequence = new SequenceOptions(
            Ledger: services.Ledger,
            HoldsLease: () => services.HoldsLease(group),
            Fence: Fence(group),
            AfterMarker: bound ? (proof, ct) => services.Claim.CommitGuardAsync(group, marker, proof, ct) : null,
            BindClaimPublication: bound);
        return await services.Sequence.RunAsync(group, StateExpectation.Holding(state.Ep, state.Id, 1), target, sequence, cancellationToken).ConfigureAwait(false);
    }

    private async Task<TransitionResult?> FinishPurgeAsync(string group, StateRecord state, string marker, CancellationToken cancellationToken)
    {
        var key = services.Names.State(group);
        if (marker != NoClaim)
        {
            if (Settle(group, await services.Claim.CertifyAsync(group, marker, state.Ep, KeyMoveStates.Off, Fence(group), cancellationToken).ConfigureAwait(false)) == ClaimOutcome.Failed)
            {
                Notify(group, "claim_release_failed", marker);
                return null;
            }

            await services.Scripts.FieldsAsync(key, state.Id, [(StateFields.Release, $"{marker}:{state.Ep}:{KeyMoveStates.Off}")], [], Fence(group)).ConfigureAwait(false);
            if (Settle(group, await services.Claim.ReleaseIdleAsync(group, marker, Fence(group), cancellationToken).ConfigureAwait(false)) == ClaimOutcome.Failed)
            {
                Notify(group, "claim_release_failed", marker);
                return null;
            }
        }

        await services.Scripts.FieldsAsync(key, state.Id, [], [StateFields.ColdStart], Fence(group)).ConfigureAwait(false);
        return new TransitionResult(TransitionOutcome.Completed);
    }

    // Wait for acknowledgements and connection recycling so old writes cannot arrive after the purge.
    private async Task<TransitionResult?> PurgeAfterFlipAsync(string group, StateRecord state, string marker, StepInput input, CancellationToken cancellationToken)
    {
        var waiting = input.Fresh.Where(a => !a.Acknowledges(group, state) || a.Recycled(group) != state.Ep).Select(a => a.Node).ToArray();
        if (input.Fresh.Count == 0 || waiting.Length > 0)
        {
            Notify(group, "stage_pending", $"recycle:{string.Join(',', waiting)}");
            return null;
        }

        if (await GuardAsync(group, state.Id).ConfigureAwait(false) is not { } guard)
        {
            return null;
        }

        await services.Data.PurgeStandardAsync(group, guard, cancellationToken).ConfigureAwait(false);

        // Recheck the lease before purging in-place keys.
        if (await GuardAsync(group, state.Id).ConfigureAwait(false) is not { } inPlaceGuard)
        {
            return null;
        }

        await services.Data.PurgeInPlaceAsync(group, inPlaceGuard, cancellationToken).ConfigureAwait(false);
        return await FinishPurgeAsync(group, state, marker, cancellationToken).ConfigureAwait(false);
    }
}
