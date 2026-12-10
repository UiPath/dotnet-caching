using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    internal const string ExitSettleReopened = "the kept side is not on the confirmed generation, so the settle is open again";
    internal const string ExitKeptEntered = "the kept side already entered the exit, so it only goes forward";
    private const string ExitReleaseHeld = "an operator hold stops the exit confirmation";
    private const string ExitKeptMoved = "the kept control holds neither the Copied nor the target identity";
    private const string ExitKeptRecord = "the kept exit control record";
    private const string ExitGenerationMalformed = "the confirmed exit generation is not a server generation";

    /// <summary>After a clean settle pass: confirms on the kept primary, releases the settle and enters the kept side first; it never commits the exit.</summary>
    public async Task<TransitionResult> ConfirmExitAsync(string group, SequenceOptions sequence, CancellationToken cancellationToken)
    {
        var episode = StartEpisode(group, sequence);
        if (await CheckStartAsync(group, episode, cancellationToken).ConfigureAwait(false) is { } blocked)
        {
            return blocked;
        }

        if (episode.Sequence.Fence is null)
        {
            return DestinationLeaseLost();
        }

        var witness = placement.Witnesses(generations, time);
        if (await ReadStateAsync(group, cancellationToken).ConfigureAwait(false) is not { } state || ExitSettleRecord.Of(state) is not { } settle ||
            await witness.ConfirmExitSettleAsync(group, settle).ConfigureAwait(false) != MoveScripts.Written)
        {
            return new TransitionResult(TransitionOutcome.ExitSettling, Detail: ExitSettleOpen);
        }

        // The kept enter is the commit point of the exit, so the hooks run before the release.
        if (episode.Sequence.BeforeCommit is { } hook && await hook(cancellationToken).ConfigureAwait(false) is { } stopped)
        {
            return stopped;
        }

        return await ReleaseExitAsync(group, state, settle, keptEntered: false, episode, cancellationToken).ConfigureAwait(false);
    }

    // The kept ENTER installs only on the primary of the confirmed generation; null when the generation is not a server generation.
    private static Phase? BoundExitPhase(StateRecord state, string generation)
    {
        if (generation.Split(':', 2) is not [var run, var replication])
        {
            return null;
        }

        var record = state.ToControlRecord([.. state.CacheIds.Select(cid => (cid, MoveScripts.NewNonce()))]);
        return SyncedPhase(state) with { Op = (_, key) => MoveScripts.ControlSyncOp(key, record with { RecoveryGeneration = new ServerGeneration(run, replication) }) };
    }

    // Resume of an open settle reads the kept control first: once it holds the target, the commit point passed, so the leader releases again and rolls out unbound.
    private async Task<TransitionResult> ResumeOpenExitAsync(string group, StateRecord state, ExitSettleRecord settle, Episode episode, CancellationToken cancellationToken)
    {
        bool entered;
        try
        {
            entered = await HoldsTargetAsync(group, settle.Kept, state, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return new TransitionResult(TransitionOutcome.ExitSettling, Detail: ExitSettleOpen);
        }

        return entered
            ? await ReleaseExitAsync(group, state, settle, keptEntered: true, episode, cancellationToken).ConfigureAwait(false)
            : await SettleExitAsync(group, settle, null, episode, cancellationToken).ConfigureAwait(false);
    }

    private async Task<TransitionResult> ReleaseExitAsync(string group, StateRecord state, ExitSettleRecord settle, bool keptEntered, Episode episode, CancellationToken cancellationToken)
    {
        if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is { } lost)
        {
            return lost;
        }

        if (episode.Sequence.Fence is not { } lease)
        {
            return DestinationLeaseLost();
        }

        return await placement.Witnesses(generations, time).ReleaseExitSettleAsync(group, settle, lease, keptEntered).ConfigureAwait(false) switch
        {
            MoveScripts.Written => await EnterExitAsync(group, state, settle, keptEntered ? null : settle.KeptGeneration, episode, cancellationToken).ConfigureAwait(false),
            MoveScripts.LeaseNotHeld => DestinationLeaseLost(),
            MoveScripts.StateHeld => new TransitionResult(TransitionOutcome.ExitSettling, Detail: ExitReleaseHeld),
            _ => new TransitionResult(TransitionOutcome.ExitSettling, Detail: ExitSettleOpen),
        };
    }

    // The kept side enters first, bound to the confirmed generation unless it already holds the target; -6 reads the kept control to go on unbound or reopen.
    private async Task<TransitionResult> EnterExitAsync(string group, StateRecord state, ExitSettleRecord settle, string? generation, Episode episode, CancellationToken cancellationToken)
    {
        if (!episode.PastMarker && await PreflightGateAsync(group, cancellationToken).ConfigureAwait(false) is { } unhealthy)
        {
            return unhealthy;
        }

        var phase = generation is null ? SyncedPhase(state) : BoundExitPhase(state, generation);
        if (phase is null)
        {
            report?.Invoke(BarrierStuckAlert, ExitGenerationMalformed);
            return new TransitionResult(TransitionOutcome.BarrierStuck, Detail: ExitGenerationMalformed);
        }

        var kept = settle.Kept;
        // The kept ENTER always waits for its replica, even on a way back, since the exit commits only on it.
        var write = await WriteSideAsync(kept, Keys(kept, group), phase, episode, cancellationToken, wayBack: false).ConfigureAwait(false);
        if (write.Stop == AdmissionChanged())
        {
            if (!await HoldsTargetAsync(group, kept, state, cancellationToken).ConfigureAwait(false))
            {
                return await ReopenExitAsync(group, settle, episode, cancellationToken).ConfigureAwait(false);
            }

            write = await WriteSideAsync(kept, Keys(kept, group), SyncedPhase(state), episode, cancellationToken, wayBack: false).ConfigureAwait(false);
        }

        return ExitEnterRefusal(write, kept, episode, commitPoint: true)
            ?? ExitEnterRefusal(await WriteSideAsync(settle.Dropped, Keys(settle.Dropped, group), SyncedPhase(state), episode, cancellationToken).ConfigureAwait(false), settle.Dropped, episode, commitPoint: false)
            ?? await CommitEnteredExitAsync(group, state.Id, episode, cancellationToken).ConfigureAwait(false);
    }

    // A released exit whose kept side has not entered yet is still before its commit point, so a resume runs the commit hook first.
    private async Task<TransitionResult> EnterReleasedExitAsync(string group, StateRecord state, ExitSettleRecord released, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.Sequence.BeforeCommit is { } hook && !await KeptHoldsTargetAsync(group, released.Kept, state, cancellationToken).ConfigureAwait(false) &&
            await hook(cancellationToken).ConfigureAwait(false) is { } stopped)
        {
            return stopped;
        }

        return await EnterExitAsync(group, state, released, ExitSettleRecord.ConfirmedGeneration(state)!, episode, cancellationToken).ConfigureAwait(false);
    }

    // An unreadable kept control counts as not entered, so the hook runs.
    private async Task<bool> KeptHoldsTargetAsync(string group, RecordSide kept, StateRecord state, CancellationToken cancellationToken)
    {
        try
        {
            return await HoldsTargetAsync(group, kept, state, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return false;
        }
    }

    // Both sides hold the target, so the released settle lets the exit commit and turn durable; a gated exit refreshes its evidence as a resume does.
    private async Task<TransitionResult> CommitEnteredExitAsync(string group, string id, Episode episode, CancellationToken cancellationToken)
    {
        episode.ExitEntered = true;
        return await ReadStateAsync(group, cancellationToken).ConfigureAwait(false) is { Durable: false } entered && entered.Id == id
            ? await CompletePendingAsync(group, entered, episode, resume: true, cancellationToken).ConfigureAwait(false)
            : new TransitionResult(TransitionOutcome.StateChanged, Detail: "the stored state is not the exit being committed");
    }

    private async Task<TransitionResult> ReopenExitAsync(string group, ExitSettleRecord settle, Episode episode, CancellationToken cancellationToken)
    {
        var witness = placement.Witnesses(generations, time);
        var (receipt, _) = await new InstanceExitFence(witness).FenceAsync(group, settle.Kept, settle.CopiedId, settle.CopiedEp, settle.FenceEp).ConfigureAwait(false);
        if (receipt is null)
        {
            return new TransitionResult(TransitionOutcome.StateChanged, Detail: ExitKeptMoved);
        }

        if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is { } lost)
        {
            return lost;
        }

        return episode.Sequence.Fence is { } lease && await witness.ReopenExitSettleAsync(group, settle.Id, lease).ConfigureAwait(false)
            ? new TransitionResult(TransitionOutcome.ExitSettling, Detail: ExitSettleReopened)
            : DestinationLeaseLost();
    }

    // Once the kept side entered a pending exit it is the durable basis, so the exit only goes forward; null when it cannot be read.
    private async Task<bool?> KeptEnteredExitAsync(string group, StateRecord state, CancellationToken cancellationToken)
    {
        if (state.Durable || state.Prev.Split(':') is not [var prior, var priorDirection, ..] ||
            !InstanceWitness.IsTwoCopyStage(prior, priorDirection) || InstanceWitness.IsTwoCopyStage(state.State, state.Direction))
        {
            return false;
        }

        try
        {
            return await HoldsTargetAsync(group, priorDirection == "rev" ? RecordSide.Src : RecordSide.Dst, state, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }
    }

    private async Task<bool> HoldsTargetAsync(string group, RecordSide side, StateRecord state, CancellationToken cancellationToken)
    {
        var key = placement.Control(side, group).Single().Key;
        var held = await conns.Barrier(side).HashGetAsync(key, [StateFields.Id, StateFields.Ep], Master).WaitAsync(cancellationToken).ConfigureAwait(false);
        return held[0] == state.Id && held[1] == state.Ep;
    }

    // The kept enter is the commit point, so it must reach a replica even on a way back.
    private TransitionResult? ExitEnterRefusal(SideWrite write, RecordSide side, Episode episode, bool commitPoint)
    {
        if (write.Stop is { } stopped)
        {
            return stopped;
        }

        if (write.Conflict)
        {
            return SyncConflict(episode);
        }

        if (!write.Unconfirmed && !write.Refused)
        {
            return null;
        }

        return commitPoint
            ? NotOnReplica(side, ExitKeptRecord)
            : Ladder(episode, new RecordWrite(BarrierOutcome.NotConfirmed, RecordWrite.NoCode, null), side, "the exit control record");
    }
}
