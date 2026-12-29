namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class StageDriver
{
    private static bool EvidenceIsOver(StateRecord state, bool sweepConfirmed) => state switch
    {
        { Durable: true, State: KeyMoveStates.Off } => state.Field(StateFields.ColdStart).Length == 0 && state.Field(StateFields.DestinationSweepPending) != state.Id,
        _ => state.MoveFinished && sweepConfirmed,
    };

    // The proofs of one mode say nothing in the other, so a leader leaves a group alone until its own mode is that of the group's move.
    private async Task<bool> EvidenceAllowsAsync(string group, StateRecord state)
    {
        var verdict = services.Evidence?.Judge(state) ?? EvidenceVerdict.Go;
        if (verdict == EvidenceVerdict.Lost)
        {
            if (state.HoldAuto.Length == 0 && services.HoldsLease(group))
            {
                await services.Store.SetHoldAsync(group, HoldKind.Automatic, EvidenceMode.LostHold, Fence(group)).ConfigureAwait(false);
            }

            Notify(group, "held", $"auto:{EvidenceMode.LostHold}");
        }
        else if (verdict == EvidenceVerdict.Go && state.HoldAuto == EvidenceMode.LostHold)
        {
            // A new leader keeps the hold until its servers answered.
            var confirmed = services.Evidence?.Start.Unsettled is null;
            if (confirmed && state is { Durable: true, State: not KeyMoveStates.Done })
            {
                // The planner lifts it there, once no other reason holds the group.
                return true;
            }

            // The planner never does in a transition and beside the sweep of a done state. The next step reads the state without the hold.
            if (confirmed && services.HoldsLease(group))
            {
                await services.Store.ClearAutomaticHoldAsync(group, Fence(group)).ConfigureAwait(false);
            }

            return false;
        }

        return verdict == EvidenceVerdict.Go;
    }

    // After a step: a transition that did not get through makes the servers be asked again, and a step without one may end the mode.
    private async Task FollowEvidenceAsync(string group, StateRecord state, TransitionResult? result, GroupMemory memory, CancellationToken cancellationToken)
    {
        if (result is null)
        {
            await EndEvidenceAsync(group, state, memory, cancellationToken).ConfigureAwait(false);
        }
        else if (result.Outcome is TransitionOutcome.BarrierStuck or TransitionOutcome.CommitIncomplete)
        {
            services.Evidence?.Mode.Doubt();
        }
    }

    // The move is over and its claim is gone: the state names no mode any more, so each node goes back to its own, and the marks get their expiry.
    // Reads of a generation go on after a move, in the upkeep of the claims, and take the expiry away again, so each step without a transition ends with it.
    private async Task EndEvidenceAsync(string group, StateRecord state, GroupMemory memory, CancellationToken cancellationToken)
    {
        if (services.Evidence is not { Simple: true } || !EvidenceIsOver(state, memory.ConfirmedSweep == state.Id) ||
            !await services.Claim.ExpireMarksAsync(group, cancellationToken).ConfigureAwait(false) || state.Field(StateFields.FailoverEvidence).Length == 0)
        {
            return;
        }

        _ = await services.Scripts.FieldsAsync(services.Names.State(group), state.Id, [], [StateFields.FailoverEvidence], Fence(group)).ConfigureAwait(false);
    }
}
