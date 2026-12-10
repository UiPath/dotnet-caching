using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    internal const string ExitSettleClean = "the exit settle is clean and waits for its confirmation";
    internal const string ExitSettleOpen = "the exit settle is open and runs again";
    internal const string ExitPublicationMismatch = "the exit publication no longer matches the fenced controls";
    private const string ExitShapeRefused = "the target is not the exit of the stored durable Copied state";
    private const string ExitHeld = "the group is held, so the exit is not fenced";
    private const string ExitSettleBothRolled = "both sides changed generation since their exit fences";
    private const string ExitSettleCheckpointRolled = "a checkpoint lacks tokens its peer witnessed, so the exit settle stops";
    private const string ExitSettleFenceRefused = "a control no longer holds the Copied identity, so the exit fence refuses";

    /// <summary>Checks the gate, fences the Src and then the Dst, and publishes the exit with its settle record; it never enters, commits or completes the exit.</summary>
    public async Task<TransitionResult> PublishExitAsync(string group, StateRecord copied, StateTarget target, SequenceOptions sequence, CancellationToken cancellationToken)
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

        // A failure after the first fence leaves both fences up: the leader publishes once more, then lifts both at once.
        var attempt = new ExitAttempt(copied, target, stored, kept, control, expected, fence);
        var published = await FenceAndPublishAsync(group, attempt, episode, cancellationToken).ConfigureAwait(false);
        if (published.Outcome == TransitionOutcome.ExitNotPublished)
        {
            published = await RepublishExitAsync(group, attempt, episode, cancellationToken).ConfigureAwait(false);
        }

        return published.Outcome == TransitionOutcome.ExitNotPublished
            ? await LiftExitFencesAsync(group, copied, published, episode, cancellationToken).ConfigureAwait(false)
            : published;
    }

    private static bool IsSameDurable(StateRecord stored, StateRecord copied) => stored.Durable && stored.Id == copied.Id && stored.Ep == copied.Ep;

    private static bool IsHeld(StateRecord stored) => stored.Field(StateFields.HoldOp).Length > 0 || stored.Field(StateFields.HoldAuto).Length > 0;

    // A reverse exit keeps the source, so the destination keys are swept after Off.
    private static (string, string)[] DestinationSweep(RecordSide kept, string id) => kept == RecordSide.Src ? [(StateFields.DestinationSweepPending, id)] : [];

    private static TransitionResult ExitNotPublished(string? detail) => new(TransitionOutcome.ExitNotPublished, Detail: detail);

    // The lift and the automatic abandon are transitions of their own, so the claim, commit and marker hooks of the exit never run for them.
    private static SequenceOptions WithoutExitHooks(SequenceOptions sequence) =>
        sequence with { Release = string.Empty, BeforeCommit = null, BeforeDurable = null, AfterMarker = null, BindClaimPublication = false };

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

    private async Task<TransitionResult> FenceAndPublishAsync(string group, ExitAttempt attempt, Episode episode, CancellationToken cancellationToken)
    {
        var witness = placement.Witnesses(generations, time);
        var prefence = await witness.ExitPrefenceAsync(group, attempt.Copied.Id, cancellationToken).ConfigureAwait(false);
        var (exit, failure) = await FenceExitAsync(group, witness, attempt, episode, cancellationToken).ConfigureAwait(false);
        if (exit is null)
        {
            return failure!;
        }

        var target = attempt.Target;
        var prepared = RecordWitnessRequirements(target, attempt.Stored);
        prepared = prepared with
        {
            Set = [.. prepared.Set ?? [], .. exit.SettleFields(target.Id), .. episode.Approval is null ? [] : new[] { (StateFields.GatedTransit, target.Id) }, .. DestinationSweep(attempt.Kept, target.Id)],
        };
        var key = placement.State(group).Key;
        var write = await WriteStateAsync(episode, gate => MoveScripts.ExitTransitOp(key, attempt.Control, attempt.Expected, prepared, attempt.Fence, exit, gate), cancellationToken).ConfigureAwait(false);
        var stopped = write.Code == MoveScripts.ExitPublicationRefused
            ? ExitNotPublished(ExitPublicationMismatch)
            : await TransitRefusalAsync(group, prepared, episode, write, cancellationToken).ConfigureAwait(false);
        if (stopped?.Outcome == TransitionOutcome.LeaseLost)
        {
            return stopped;
        }

        // The TRANSIT counts as published only once the read shows it; anything else leaves the fences to the retry or the lift.
        var bracket = stopped is null ? prefence : null;
        return await ReadStateAsync(group, cancellationToken).ConfigureAwait(false) is { } published && published.Id == target.Id &&
            ExitSettleRecord.Of(published) is { } settle
                ? await SettleExitAsync(group, settle, bracket, episode, cancellationToken).ConfigureAwait(false)
                : ExitNotPublished(stopped?.Detail ?? "the stored state is not the published exit");
    }

    // The single retry: a TRANSIT that did land runs its settle pass, a state still at the durable Copied publishes again.
    private async Task<TransitionResult> RepublishExitAsync(string group, ExitAttempt attempt, Episode episode, CancellationToken cancellationToken)
    {
        var state = await ReadStateAsync(group, cancellationToken).ConfigureAwait(false);
        if (state?.Id == attempt.Target.Id && ExitSettleRecord.Of(state) is { } settle)
        {
            return await SettleExitAsync(group, settle, null, episode, cancellationToken).ConfigureAwait(false);
        }

        return state is { Durable: true } && state.Id == attempt.Copied.Id && state.Ep == attempt.Copied.Ep
            ? await FenceAndPublishAsync(group, attempt with { Retry = true }, episode, cancellationToken).ConfigureAwait(false)
            : ExitNotPublished("the stored state is neither the durable Copied nor the published exit");
    }

    // A same-state ENTER at the fence epoch deletes both fences in one transition.
    private async Task<TransitionResult> LiftExitFencesAsync(string group, StateRecord copied, TransitionResult failed, Episode episode, CancellationToken cancellationToken)
    {
        var prev = StateRecord.FormatPrev(copied.State, copied.Direction, copied.NPop, copied.Ep, copied.Id);
        var target = new StateTarget(copied.State, copied.Direction, copied.NPop, copied.Ep + 1, MoveScripts.NewNonce(), prev, time.GetUtcNow().ToUnixTimeMilliseconds());
        var lifted = await RunAsync(group, StateExpectation.Holding(copied.Ep, copied.Id, 1), target, WithoutExitHooks(episode.Sequence) with { GateApproval = null }, cancellationToken).ConfigureAwait(false);
        return lifted.Outcome == TransitionOutcome.Completed ? failed : lifted;
    }

    private async Task<(ExitPublication? Exit, TransitionResult? Failure)> FenceExitAsync(
        string group, InstanceWitness witness, ExitAttempt attempt, Episode episode, CancellationToken cancellationToken)
    {
        var copied = attempt.Copied;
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
                    // Only a first Src fence leaves nothing behind; on the retry the first attempt may have left both fences.
                    return (null, side == RecordSide.Src && !attempt.Retry ? new TransitionResult(TransitionOutcome.StateChanged, Detail: reason) : ExitNotPublished(reason));
                }

                receipts[(int)side] = receipt;
            }
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            // Either fence may have applied, and nothing is committed.
            return (null, ExitNotPublished(ex.Message));
        }

        return (new ExitPublication(receipts[(int)RecordSide.Src], receipts[(int)RecordSide.Dst], attempt.Kept), null);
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
            ExitSettleVerdict.FenceRefused => ExitSettleFenceRefused,
            _ => null,
        };
        if (stuck is not null)
        {
            report?.Invoke(BarrierStuckAlert, stuck);
            return await AbandonExitAsync(group, stuck, episode, cancellationToken).ConfigureAwait(false);
        }

        return new TransitionResult(TransitionOutcome.ExitSettling, Detail: verdict == ExitSettleVerdict.Settled ? ExitSettleClean : ExitSettleOpen);
    }

    // A settle no pass can prove goes back to Copied, which lifts both fences; the caller reads the abandoned state.
    private async Task<TransitionResult> AbandonExitAsync(string group, string stuck, Episode episode, CancellationToken cancellationToken)
    {
        var abandoned = await AbandonAsync(group, false, time.GetUtcNow().ToUnixTimeMilliseconds(), WithoutExitHooks(episode.Sequence), cancellationToken).ConfigureAwait(false);
        return abandoned.Outcome == TransitionOutcome.Completed ? new TransitionResult(TransitionOutcome.StateChanged, Detail: stuck) : abandoned;
    }

    private sealed record ExitAttempt(StateRecord Copied, StateTarget Target, StateRecord Stored, RecordSide Kept, RedisKey Control, StateExpectation Expected, LeaseFence Fence, bool Retry = false);
}
