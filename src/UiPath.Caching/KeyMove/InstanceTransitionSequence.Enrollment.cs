using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    private static bool MatchesBootstrap(EnrollmentRecord record, RedisValue fresh, RedisValue used) => record.Value == fresh || record.Value == used;

    private async Task<string?> FindEnrollmentAsync(
        string group, string cacheSet, bool create, Episode episode, CancellationToken cancellationToken)
    {
        var (dst, srcTicket) = await ReadEnrollmentPairAsync(group, cancellationToken).ConfigureAwait(false);
        if (create && dst.Value.IsNull && srcTicket.Value.IsNull)
        {
            var pending = $"fresh:{MoveScripts.NewNonce()}:{cacheSet}";
            if (!await WriteEnrollmentAsync(dst.Key, RecordSide.Dst, RedisValue.Null, pending, episode, cancellationToken).ConfigureAwait(false))
            {
                return null;
            }

            dst = dst with { Value = pending };
        }

        if (dst.Value.ToString().Split(':') is not ["fresh", { Length: 32 } id, var heldCacheSet] || heldCacheSet != cacheSet)
        {
            return null;
        }

        if (create && srcTicket.Value.IsNull)
        {
            // Report issuance before issuing the second write, which can apply even if its reply is lost.
            report?.Invoke("enrollment_created", $"Issuing the enrollment pair for {group} under {id}.");
            return await WriteEnrollmentAsync(srcTicket.Key, RecordSide.Src, RedisValue.Null, dst.Value, episode, cancellationToken).ConfigureAwait(false) ? id : null;
        }

        return dst.Value == srcTicket.Value ? id : null;
    }

    private async Task<(EnrollmentRecord Dst, EnrollmentRecord Src)> ReadEnrollmentPairAsync(string group, CancellationToken cancellationToken)
    {
        var dstKey = placement.Names(RecordSide.Dst).InstanceEnrollment(group, RecordSide.Dst);
        var srcKey = placement.Names(RecordSide.Src).InstanceEnrollment(group, RecordSide.Src);
        var dst = conns.Barrier(RecordSide.Dst).HashGetAsync(dstKey, MoveScripts.EnrollmentField, Master);
        var srcTicket = conns.Barrier(RecordSide.Src).HashGetAsync(srcKey, MoveScripts.EnrollmentField, Master);
        await Task.WhenAll(dst, srcTicket).WaitAsync(cancellationToken).ConfigureAwait(false);
        return (new EnrollmentRecord(dstKey, await dst.ConfigureAwait(false)), new EnrollmentRecord(srcKey, await srcTicket.ConfigureAwait(false)));
    }

    private async Task<TransitionResult?> ConfirmBootstrapEnrollmentAsync(
        string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (state.Durable || state.Field(StateFields.FreshInstance) != state.Id)
        {
            return null;
        }

        try
        {
            return await WriteBootstrapAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: ex.Message);
        }
    }

    private async Task<TransitionResult?> WriteBootstrapAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.Sequence.Fence is not { } fence || InstanceRegistration(group) is not { } registration)
        {
            return DestinationLeaseLost();
        }

        var (dst, source) = await ReadEnrollmentPairAsync(group, cancellationToken).ConfigureAwait(false);
        var fresh = $"fresh:{state.Id}:{state.CacheSet}";
        var used = $"used:{state.Id}:{state.CacheSet}";
        var forced = state.Field(StateFields.ForceInitIdentity) == state.Id;
        if (!await CanSpendEnrollmentAsync(group, state, forced, dst, source, fresh, used, cancellationToken).ConfigureAwait(false))
        {
            return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "the bootstrap identity does not match both enrollment records");
        }

        var dstPending = MoveScripts.PendingIdentityFieldOp(placement.State(group).Key, state.Id, StateFields.BootstrapEnrollment, StateFields.BootstrapEnrollment, fence);
        var srcPending = MoveScripts.SourceBootstrapOp(source.Key, source.Value, state.Id);
        var dstSpend = MoveScripts.EnrollmentOp(dst.Key, dst.Value, used, fence);
        var srcSpend = MoveScripts.EnrollmentOp(source.Key, source.Value, used, null, sourceBootstrap: state.Id);
        var dstRoster = new PromotionRoster(registration.DstPromotionTargets);
        var srcRoster = new PromotionRoster(registration.SrcPromotionTargets);
        return await ConfirmAsync(dstState, dstPending, dstRoster, "Dst pending bootstrap").ConfigureAwait(false) ??
            await ConfirmAsync(src, srcPending, srcRoster, "Src pending bootstrap").ConfigureAwait(false) ??
            await ConfirmAsync(dstState, dstSpend, dstRoster, "Dst enrollment spend").ConfigureAwait(false) ??
            await ConfirmAsync(src, srcSpend, srcRoster, "Src enrollment spend").ConfigureAwait(false);

        async Task<TransitionResult?> ConfirmAsync(ServerRecordWriter writer, RecordOp op, PromotionRoster roster, string step)
        {
            if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is { } lost)
            {
                return lost;
            }

            var write = await writer.RunAsync(op, wayBack: false, roster: roster).ConfigureAwait(false);
            return write switch
            {
                { Confirmed: true, Code: MoveScripts.Written } => null,
                { Outcome: BarrierOutcome.ReplicaRosterMismatch } => new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: $"the {step} promotion roster does not match ROLE"),
                _ => new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: $"the {step} is unconfirmed"),
            };
        }
    }

    private async Task<bool> CanSpendEnrollmentAsync(
        string group, StateRecord state, bool forced, EnrollmentRecord dst, EnrollmentRecord source, RedisValue fresh, RedisValue used, CancellationToken cancellationToken) =>
        forced
            ? await FencedEpochFloorAsync(group, cancellationToken).ConfigureAwait(false) is { } floor && floor > 0 && state.Ep > floor
            : MatchesBootstrap(dst, fresh, used) && MatchesBootstrap(source, fresh, used);

    private async Task<bool> WriteEnrollmentAsync(
        RedisKey key, RecordSide side, RedisValue expected, RedisValue next, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.Sequence.Fence is not { } fence ||
            await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is not null)
        {
            return false;
        }

        var writer = side == RecordSide.Dst ? dstState : src;
        var write = await writer.RunAsync(MoveScripts.EnrollmentOp(key, expected, next, side == RecordSide.Dst ? fence : null), wayBack: false).ConfigureAwait(false);
        return write is { Confirmed: true, Code: MoveScripts.Written };
    }

    private readonly record struct EnrollmentRecord(RedisKey Key, RedisValue Value);
}
