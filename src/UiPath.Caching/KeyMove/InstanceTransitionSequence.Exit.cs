using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    internal const string ExitSettleClean = "the exit settle is clean and waits for its confirmation";
    internal const string ExitSettleOpen = "the exit settle is open and runs again";
    private const string ExitShapeRefused = "the target is not the exit of the stored durable Copied state";
    private const string ExitHeld = "the group is held, so the exit is not fenced";
    private const string ExitSettleBothRolled = "both sides changed generation since their exit fences";
    private const string ExitSettleCheckpointRolled = "a checkpoint lacks tokens its peer witnessed, so the exit settle stops";

    /// <summary>Checks the gate, fences the Src and then the Dst, and publishes the exit with its settle record; it never enters, commits or completes the exit.</summary>
    internal async Task<TransitionResult> PublishExitAsync(string group, StateRecord copied, StateTarget target, SequenceOptions sequence, CancellationToken cancellationToken)
    {
        var episode = StartEpisode(group, sequence);
        if (await CheckStartAsync(group, episode, cancellationToken).ConfigureAwait(false) is { } blocked)
        {
            return blocked;
        }

        if (ExitKeptSide(copied, target) is not { } kept ||
            await ReadStateAsync(group, cancellationToken).ConfigureAwait(false) is not { } stored || !IsSameDurable(stored, copied))
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: ExitShapeRefused);
        }

        if (episode.Sequence.Fence is not { } fence)
        {
            return DestinationLeaseLost();
        }

        if (BoundPublicationControl(group) is not { } control)
        {
            return ActivationStuck("the exit publication requires one Dst control that can be checked with the state");
        }

        // A refused gate or a hold must leave no fence behind.
        var expected = StateExpectation.Holding(copied.Ep, copied.Id, 1);
        var (gate, validShape) = InstanceGateApproval.ClassifyTransition(target.Prev, target.State, target.Direction, target.NPop);
        if (gate is not null && !validShape)
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: ExitShapeRefused);
        }

        var gated = gate is not null;
        if (await CheckTransitGateAsync(group, expected, target, episode, gated, cancellationToken).ConfigureAwait(false) is { } refused)
        {
            return refused;
        }

        if (IsHeld(stored))
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: ExitHeld);
        }

        var witness = placement.Witnesses(generations, time);
        var prefence = await witness.ExitPrefenceAsync(group, copied.Id, cancellationToken).ConfigureAwait(false);
        var (exit, failure) = await FenceExitAsync(group, witness, copied, kept, episode, cancellationToken).ConfigureAwait(false);
        if (exit is null)
        {
            return failure!;
        }

        var prepared = RecordWitnessRequirements(target, stored);
        prepared = prepared with
        {
            Set = [.. prepared.Set ?? [], .. exit.SettleFields(target.Id), .. episode.Approval is null ? [] : new[] { (StateFields.GatedTransit, target.Id) }],
        };
        var key = placement.State(group).Key;
        var write = await WriteStateAsync(episode, gate => MoveScripts.ExitTransitOp(key, control, expected, prepared, fence, exit, gate), cancellationToken).ConfigureAwait(false);
        if (write.Code == MoveScripts.ExitPublicationRefused)
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: "the exit publication no longer matches the fenced controls");
        }

        if (await TransitRefusalAsync(group, prepared, episode, write, cancellationToken).ConfigureAwait(false) is { } stopped)
        {
            return stopped;
        }

        return await ReadStateAsync(group, cancellationToken).ConfigureAwait(false) is { } published && published.Id == target.Id &&
            ExitSettleRecord.Of(published) is { } settle
                ? await SettleExitAsync(group, settle, prefence, episode, cancellationToken).ConfigureAwait(false)
                : new TransitionResult(TransitionOutcome.StateChanged, Detail: "the stored state is not the published exit");
    }

    private static bool IsSameDurable(StateRecord stored, StateRecord copied) => stored.Durable && stored.Id == copied.Id && stored.Ep == copied.Ep;

    private static bool IsHeld(StateRecord stored) => stored.Field(StateFields.HoldOp).Length > 0 || stored.Field(StateFields.HoldAuto).Length > 0;

    private static RecordSide? ExitKeptSide(StateRecord copied, StateTarget target)
    {
        if (!copied.Durable || copied.State != KeyMoveStates.Copied || target.Ep != copied.Ep + 1 ||
            target.Prev != StateRecord.FormatPrev(copied.State, copied.Direction, copied.NPop, copied.Ep, copied.Id))
        {
            return null;
        }

        return (copied.Direction, target.State, target.Direction) switch
        {
            ("fwd", KeyMoveStates.Done, "fwd") => RecordSide.Dst,
            ("rev", KeyMoveStates.Off, "none") when target.NPop == 0 => RecordSide.Src,
            _ => null,
        };
    }

    private async Task<(ExitPublication? Exit, TransitionResult? Failure)> FenceExitAsync(
        string group, InstanceWitness witness, StateRecord copied, RecordSide kept, Episode episode, CancellationToken cancellationToken)
    {
        var fences = new InstanceExitFence(witness);
        var receipts = new ExitReceipt[2];
        try
        {
            foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
            {
                if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is { } lost)
                {
                    return (null, lost);
                }

                var (receipt, reason) = await fences.FenceAsync(group, side, copied.Id, copied.Ep, copied.Ep + 1).WaitAsync(cancellationToken).ConfigureAwait(false);
                if (receipt is null)
                {
                    return (null, new TransitionResult(TransitionOutcome.StateChanged, Detail: reason));
                }

                receipts[(int)side] = receipt;
            }
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return (null, new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: ex.Message));
        }

        return (new ExitPublication(receipts[(int)RecordSide.Src], receipts[(int)RecordSide.Dst], kept), null);
    }

    // Resume and the publication run the same pass; neither enters, commits or completes the exit.
    private async Task<TransitionResult> SettleExitAsync(string group, ExitSettleRecord settle, GenerationPair? prefence, Episode episode, CancellationToken cancellationToken)
    {
        if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is { } lost)
        {
            return lost;
        }

        var holdsLease = episode.Sequence.HoldsLease ?? (static () => true);
        var verdict = await placement.Witnesses(generations, time).SettleExitAsync(group, settle, prefence, holdsLease, episode.Sequence.Fence, cancellationToken).ConfigureAwait(false);
        var stuck = verdict switch
        {
            ExitSettleVerdict.BothRolled => ExitSettleBothRolled,
            ExitSettleVerdict.CheckpointRolled => ExitSettleCheckpointRolled,
            _ => null,
        };
        if (stuck is not null)
        {
            report?.Invoke(BarrierStuckAlert, stuck);
            return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: stuck);
        }

        return new TransitionResult(TransitionOutcome.ExitSettling, Detail: verdict == ExitSettleVerdict.Settled ? ExitSettleClean : ExitSettleOpen);
    }
}
