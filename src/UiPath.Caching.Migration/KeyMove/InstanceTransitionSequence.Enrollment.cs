namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    private static bool MatchesBootstrap(EnrollmentRecord record, RedisValue fresh, RedisValue used) => record.Value == fresh || record.Value == used;

    // A forced bootstrap spends only under the floor its own force init read; a recovery outside that command has none and leaves it to a resend.
    private static bool CanSpendEnrollment(
        StateRecord state, bool forced, long? floor, EnrollmentRecord dst, EnrollmentRecord source, RedisValue fresh, RedisValue used) =>
        forced
            ? floor is >= 0 && state.Ep > floor
            : MatchesBootstrap(dst, fresh, used) && MatchesBootstrap(source, fresh, used);

    private static bool CompatibleBootstrapControl(StateRecord state, IReadOnlyDictionary<string, string> fields)
    {
        if (fields.Count == 0)
        {
            return true;
        }

        return IsRecoveryTarget(state, fields) && RecoveryControlIdentity.From(fields) is { Durable: "0", Repair: null, Quarantine: null, Release: null } &&
            fields.GetValueOrDefault(StateFields.RecoveryControlReceipt) == RecoveryAdmission.ControlDigest(RecoveryControlIdentity.Absent);
    }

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

    private async Task<(StateRecord State, TransitionResult? Refusal)> ReadmitBootstrapIfNeededAsync(
        string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.PastMarker || episode.Admission is not null || !IsPendingBootstrap(state))
        {
            return (state, null);
        }

        try
        {
            if (await ReadRecoveryGenerationAsync(cancellationToken).ConfigureAwait(false) is not { } current)
            {
                return (state, AdmissionChanged());
            }

            return state.Field(StateFields.BootstrapGenerations) == BootstrapGenerationProof(current)
                ? (state, null)
                : await ReadmitBootstrapAsync(group, state, episode, current, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return (state, new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: ex.Message));
        }
    }

    private async Task<(StateRecord State, TransitionResult? Refusal)> ReadmitBootstrapAsync(
        string group, StateRecord state, Episode episode, GenerationPair current, CancellationToken cancellationToken)
    {
        if (episode.Sequence.Fence is not { } fence || await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is not null)
        {
            return (state, DestinationLeaseLost());
        }

        if (await CaptureBootstrapReadmissionAsync(group, state, current, cancellationToken).ConfigureAwait(false) is not { } admission)
        {
            return (state, AdmissionChanged());
        }

        episode.Admission = admission;
        var failed = await WriteBootstrapAsync(group, state, episode, cancellationToken, readmit: true).ConfigureAwait(false)
            ?? await VerifyBootstrapSpendAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
        if (failed is not null)
        {
            return (state, failed);
        }

        return await SaveBootstrapReadmissionAsync(group, state, admission, fence, cancellationToken).ConfigureAwait(false);
    }

    private async Task<RecoveryAdmission?> CaptureBootstrapReadmissionAsync(
        string group, StateRecord state, GenerationPair current, CancellationToken cancellationToken)
    {
        var live = await ReadAdmissionControlsAsync(group, cancellationToken).ConfigureAwait(false);
        if (!live.All(control => CompatibleBootstrapControl(state, control.Fields)) ||
            await CaptureRecoveryAdmissionAsync(group, current, live, cancellationToken).ConfigureAwait(false) is not { } sampled)
        {
            return null;
        }

        // The surviving target controls carry receipts for the original absent predecessors.
        return sampled with
        {
            Src = sampled.Src.Keys.ToDictionary(slot => slot, _ => RecoveryControlIdentity.Absent),
            Dst = sampled.Dst.Keys.ToDictionary(slot => slot, _ => RecoveryControlIdentity.Absent),
        };
    }

    private async Task<(StateRecord State, TransitionResult? Refusal)> SaveBootstrapReadmissionAsync(
        string group, StateRecord state, RecoveryAdmission admission, LeaseFence fence, CancellationToken cancellationToken)
    {
        var proof = BootstrapGenerationProof(admission.Generations);
        var key = placement.State(group).Key;
        var op = MoveScripts.BootstrapReadmissionOp(key, state, proof, admission, fence);
        var write = await dstState.RunAsync(op, wayBack: false).ConfigureAwait(false);
        if (write is not { Confirmed: true, Code: MoveScripts.Written })
        {
            return (state, AdmissionChanged());
        }

        var stored = await ReadStateAsync(group, cancellationToken).ConfigureAwait(false);
        return stored is not null && stored.Identity == state.Identity && IsPendingBootstrap(stored) &&
            stored.Field(StateFields.BootstrapGenerations) == proof && stored.Field(StateFields.RecoveryAdmission) == admission.Digest()
            ? (stored, null)
            : (state, AdmissionChanged());
    }

    private async Task<TransitionResult?> ConfirmBootstrapEnrollmentAsync(
        string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (!IsPendingBootstrap(state))
        {
            return null;
        }

        try
        {
            return await PrepareRecoveryAdmissionAsync(group, state, episode, cancellationToken).ConfigureAwait(false)
                ?? await WriteBootstrapAsync(group, state, episode, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: ex.Message);
        }
    }

    private async Task<TransitionResult?> VerifyBootstrapSpendAsync(string group, StateRecord state, Episode episode, CancellationToken cancellationToken)
    {
        if (!IsPendingBootstrap(state))
        {
            return null;
        }

        try
        {
            var (destination, source) = await ReadEnrollmentPairAsync(group, cancellationToken).ConfigureAwait(false);
            var used = $"used:{state.Id}:{state.CacheSet}";
            return destination.Value == used && source.Value == used && await AdmissionStillCurrentAsync(episode, cancellationToken).ConfigureAwait(false)
                ? null
                : new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "the bootstrap spend did not survive on the admitted generations");
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: ex.Message);
        }
    }

    private async Task<TransitionResult?> WriteBootstrapAsync(
        string group, StateRecord state, Episode episode, CancellationToken cancellationToken, bool readmit = false)
    {
        if (episode.Sequence.Fence is not { } fence || InstanceRegistration(group) is not { } registration)
        {
            return DestinationLeaseLost();
        }

        var (dst, source) = await ReadEnrollmentPairAsync(group, cancellationToken).ConfigureAwait(false);
        var fresh = $"fresh:{state.Id}:{state.CacheSet}";
        var used = $"used:{state.Id}:{state.CacheSet}";
        var forced = state.Field(StateFields.ForceInitIdentity) == state.Id;
        // A promotion before the spend can roll either record back to this identity's fresh value.
        var canSpend = readmit ? MatchesBootstrap(dst, fresh, used) && MatchesBootstrap(source, fresh, used)
            : CanSpendEnrollment(state, forced, episode.Sequence.ForcedFloor, dst, source, fresh, used);
        if (!canSpend)
        {
            return new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "the bootstrap identity does not match both enrollment records");
        }

        var dstPending = MoveScripts.PendingIdentityFieldOp(placement.State(group).Key, state.Id, StateFields.BootstrapEnrollment, StateFields.BootstrapEnrollment, fence);
        var srcPending = MoveScripts.SourceBootstrapOp(source.Key, source.Value, state.Id);
        var dstSpend = MoveScripts.EnrollmentOp(dst.Key, dst.Value, used, fence);
        var srcSpend = MoveScripts.EnrollmentOp(source.Key, source.Value, used, null, sourceBootstrap: state.Id);
        var dstNodeList = PromotionNodeList.Registered(registration.DstPromotionTargets);
        var srcNodeList = PromotionNodeList.Registered(registration.SrcPromotionTargets);
        var unheard = new HashSet<RecordSide>();
        return await ConfirmAsync(RecordSide.Dst, dstPending, dstNodeList, "Dst pending bootstrap").ConfigureAwait(false) ??
            await ConfirmAsync(RecordSide.Src, srcPending, srcNodeList, "Src pending bootstrap").ConfigureAwait(false) ??
            await ConfirmAsync(RecordSide.Dst, dstSpend, dstNodeList, "Dst enrollment spend").ConfigureAwait(false) ??
            await ConfirmAsync(RecordSide.Src, srcSpend, srcNodeList, "Src enrollment spend").ConfigureAwait(false);

        Task<TransitionResult?> ConfirmAsync(RecordSide side, RecordOp op, PromotionNodeList? registered, string step) =>
            ConfirmBootstrapAsync(episode, side, op, registered, step, unheard, cancellationToken);
    }

    private async Task<TransitionResult?> ConfirmBootstrapAsync(
        Episode episode, RecordSide side, RecordOp op, PromotionNodeList? registered, string step, HashSet<RecordSide> unheard, CancellationToken cancellationToken)
    {
        if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is { } lost)
        {
            return lost;
        }

        var writer = side == RecordSide.Dst ? dstState : src;
        // An unconfirmed side may come from one missed WAIT, so the replicas listed now are asked first. A side that stays silent is not asked again: a group that is not enrolled never starts.
        if (registered is null && await writer.RuleAsync().ConfigureAwait(false) == ReplicaRule.Unconfirmed &&
            await ListedReplicasAsync(side, op.Key).ConfigureAwait(false) is { } listed)
        {
            if (FewerThanConfigured(side, listed, step) is { } away)
            {
                return away;
            }

            if (!unheard.Contains(side))
            {
                if (await writer.RunAsync(op, wayBack: false, nodeList: listed).ConfigureAwait(false) is { Confirmed: true, Code: MoveScripts.Written })
                {
                    return null;
                }

                unheard.Add(side);
            }
        }

        var nodeList = registered ?? await RoleNodeListAsync(writer, side, op.Key).ConfigureAwait(false);
        if (registered is null && FewerThanConfigured(side, nodeList, step) is { } fewer)
        {
            return fewer;
        }

        var write = await writer.RunAsync(op, wayBack: false, nodeList: nodeList).ConfigureAwait(false);
        return write switch
        {
            { Confirmed: true, Code: MoveScripts.Written } => null,
            { Outcome: BarrierOutcome.ReplicaNodeListMismatch } => new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: $"the {step} promotion node list does not match ROLE"),
            _ => new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: $"the {step} is unconfirmed"),
        };
    }

    private TransitionResult? FewerThanConfigured(RecordSide side, PromotionNodeList? listed, string step) =>
        listed?.Targets?.Count < options.For(side).ExpectedReplicasPerMaster
            ? new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: $"the {step} needs every configured replica, and ROLE lists fewer")
            : null;

    // A node list decides over the rule, so none is built from ROLE for a side whose writes wait for no replica.
    private async Task<PromotionNodeList?> RoleNodeListAsync(ServerRecordWriter writer, RecordSide side, RedisKey key) =>
        await writer.RuleAsync().ConfigureAwait(false) == ReplicaRule.Unconfirmed ? null : await ListedReplicasAsync(side, key).ConfigureAwait(false);

    // A promoted replica that still holds the unspent ticket and no state would let an ordinary init start the group over, so every replica ROLE lists must hold the write.
    // Null when ROLE lists none or is denied: the barrier then decides as for the other records.
    private async Task<PromotionNodeList?> ListedReplicasAsync(RecordSide side, RedisKey key)
    {
        var database = conns.Barrier(side);
        if (await database.IdentifyEndpointAsync(key, Master).ConfigureAwait(false) is not { } primary)
        {
            return null;
        }

        try
        {
            return await database.Multiplexer.GetServer(primary).RoleAsync(Master).ConfigureAwait(false) is Role.Master { Replicas.Count: > 0 } role
                ? new PromotionNodeList([.. role.Replicas.Select(replica => new System.Net.DnsEndPoint(replica.Ip, replica.Port))])
                : null;
        }
        catch (RedisServerException ex) when (ServerBarrier.Denies(ex))
        {
            return null;
        }
    }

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
