using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    private const string ExitShapeRefused = "the target is not the exit of the stored durable Copied state";
    private const string ExitHeld = "the group is held, so the exit is not fenced";

    /// <summary>Checks the gate, fences the Src and then the Dst, and publishes the exit with its settle record; it never enters, commits or completes the exit.</summary>
    internal async Task<TransitionResult> PublishExitAsync(string group, StateRecord copied, StateTarget target, SequenceOptions sequence, CancellationToken cancellationToken)
    {
        var episode = StartEpisode(group, sequence);
        if (await CheckStartAsync(group, episode, cancellationToken).ConfigureAwait(false) is { } blocked)
        {
            return blocked;
        }

        if (ExitKeptSide(copied, target) is not { } kept ||
            await ReadStateAsync(group, cancellationToken).ConfigureAwait(false) is not { Durable: true } stored || stored.Id != copied.Id || stored.Ep != copied.Ep)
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

        if (stored.Field(StateFields.HoldOp).Length > 0 || stored.Field(StateFields.HoldAuto).Length > 0)
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: ExitHeld);
        }

        var (exit, failure) = await FenceExitAsync(group, copied, kept, episode, cancellationToken).ConfigureAwait(false);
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

        return await TransitRefusalAsync(group, prepared, episode, write, cancellationToken).ConfigureAwait(false)
            ?? new TransitionResult(TransitionOutcome.ExitSettling, Detail: "the exit is published and its settle is open");
    }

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
        string group, StateRecord copied, RecordSide kept, Episode episode, CancellationToken cancellationToken)
    {
        var fences = new InstanceExitFence(placement.Witnesses(generations, time));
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
}
