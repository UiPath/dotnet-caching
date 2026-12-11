using System.Collections.Concurrent;
using System.Globalization;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    private readonly GroupGate _groups = groups ?? new GroupGate();

    // A forced Off whose state drop was sent but not yet seen gone, by group, so the send that sees it gone reports it.
    private readonly ConcurrentDictionary<string, (string Id, long Ep)> _droppedOffs = new(StringComparer.Ordinal);

    // The reason of the last refused enable alerted, by group.
    private readonly ConcurrentDictionary<string, string> _enableRefusals = new(StringComparer.Ordinal);

    internal async Task<InitResult> InitAsync(string group, string caches, string cacheSet, MoveScripts stateScripts, CancellationToken cancellationToken)
    {
        if (InstanceRegistration(group) is null)
        {
            return InitRefused();
        }

        if (await ReadBootstrapStateAsync(group, cancellationToken).ConfigureAwait(false) is { Durable: true } stored)
        {
            return await RefreshOffAsync(group, caches, cacheSet, stateScripts, stored).ConfigureAwait(false);
        }

        return await BootstrapAsync(group, caches, cacheSet, stateScripts, null, createEnrollment: false, cancellationToken).ConfigureAwait(false);
    }

    internal Task<InitResult> EnableRegisteredGroupAsync(string group, MoveScripts stateScripts, CancellationToken cancellationToken)
    {
        if (InstanceRegistration(group)?.CacheIds is not { Count: > 0 } cacheIds)
        {
            return Task.FromResult(InitRefused());
        }

        var caches = StateRecord.EncodeCaches(cacheIds);
        return BootstrapAsync(group, caches, StateRecord.HashOfCaches(caches), stateScripts, null, createEnrollment: true, cancellationToken);
    }

    internal Task<InitResult> ForceInitializeAsync(
        string group, string caches, string cacheSet, MoveScripts stateScripts, ForcedInitialization approval, CancellationToken cancellationToken) =>
        InstanceRegistration(group) is null || readFencedEpochFloor is null
            ? Task.FromResult(InitRefused())
            : BootstrapAsync(group, caches, cacheSet, stateScripts, approval, createEnrollment: false, cancellationToken);

    private static InitResult InitRefused() => new(MoveScripts.StateNotInitial, 0, string.Empty);

    private static bool MatchesBootstrapApproval(StateRecord state, ForcedInitialization? approval, long? floor) => approval is null
        ? state.Field(StateFields.ForceInitIdentity) != state.Id
        : state.Field(StateFields.ForceInitIdentity) == state.Id && state.Field(StateFields.ForceInitOperator) == approval.OperatorId &&
            state.Field(StateFields.ForceInitReason) == approval.Reason && state.Ep > floor;

    // A forced Off left pending below a floor raised since its first send, with the same texts and no commit begun, is replaced.
    private static bool ReplacesPending(StateRecord pending, string cacheSet, ForcedInitialization? approval, long? floor) =>
        approval is not null && pending.Ep <= floor && IsPendingBootstrap(pending, cacheSet) &&
        MatchesBootstrapApproval(pending, approval, 0) && pending.Field(StateFields.CommitBegun).Length == 0;

    private static bool IsPendingBootstrap(StateRecord pending, string cacheSet) =>
        !pending.Durable && pending.State == KeyMoveStates.Off && pending.CacheSet == cacheSet && pending.Field(StateFields.BootstrapEnrollment) == pending.Id;

    private GroupRegistration? InstanceRegistration(string group) =>
        registrations?.FirstOrDefault(registration => registration.InstanceMove && registration.Name == group);

    private async Task<InitResult> RefreshOffAsync(string group, string caches, string cacheSet, MoveScripts stateScripts, StateRecord state)
    {
        var timestamp = time.GetUtcNow().ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture);
        (string Field, string Value)[] updates = [(StateFields.Caches, caches), (StateFields.CacheSet, cacheSet), (StateFields.Updated, timestamp)];
        var code = state is { Durable: true, State: KeyMoveStates.Off } &&
            await stateScripts.FieldsAsync(placement.State(group).Key, state.Id, updates, []).ConfigureAwait(false) == MoveScripts.Written
            ? MoveScripts.StateRefreshed
            : MoveScripts.StateNotInitial;
        return new InitResult(code, state.Ep, state.Id);
    }

    private async Task<InitResult> BootstrapAsync(
        string group, string caches, string cacheSet, MoveScripts stateScripts, ForcedInitialization? approval, bool createEnrollment, CancellationToken cancellationToken)
    {
        // The node's lease shares its token with the node's driver, so the shared gate keeps the driver's steps and a second bootstrap out.
        var own = nodeLease?.Invoke(group);
        var lease = own ?? placement.CreateLeaderLease(group, options, time);
        if (!await _groups.TryEnterAsync(group, options.LeaseRenewInterval, time, cancellationToken).ConfigureAwait(false))
        {
            return new InitResult(MoveScripts.LeaseNotHeld, 0, string.Empty);
        }

        try
        {
            if (!await lease.TryHoldAsync().ConfigureAwait(false))
            {
                return new InitResult(MoveScripts.LeaseNotHeld, 0, string.Empty);
            }

            var held = await BootstrapHeldAsync(group, caches, cacheSet, stateScripts, approval, createEnrollment, lease, cancellationToken).ConfigureAwait(false);
            if (held.Code == MoveScripts.StateCreated)
            {
                _enableRefusals.TryRemove(group, out _);
            }

            // A refusal after another node took the lease over is that node's to finish, so the caller sends the command again.
            return held.Code == MoveScripts.StateNotInitial && !await lease.TryHoldAsync().ConfigureAwait(false)
                ? held with { Code = MoveScripts.LeaseNotHeld }
                : held;
        }
        finally
        {
            _groups.Exit(group);
            if (own is null)
            {
                await lease.ReleaseAsync().ConfigureAwait(false);
            }
        }
    }

    private async Task<InitResult> BootstrapHeldAsync(
        string group, string caches, string cacheSet, MoveScripts stateScripts, ForcedInitialization? approval, bool createEnrollment, LeaderLease lease, CancellationToken cancellationToken)
    {
        // The floor is read once, so the start and the enrollment spend of one force init check the same value.
        var floor = approval is null ? null : await FencedEpochFloorAsync(group, cancellationToken).ConfigureAwait(false);
        if (approval is not null && floor is not (>= 0 and < long.MaxValue))
        {
            return ForceRefused(group, approval, floor is null ? null : "no_epoch");
        }

        var sequence = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease) { ForcedFloor = floor };
        var episode = StartEpisode(group, sequence);
        var (settled, dropped) = await SettlePendingBootstrapAsync(group, cacheSet, approval, createEnrollment, floor, episode, cancellationToken).ConfigureAwait(false);
        if (settled is { } done)
        {
            return done;
        }

        await ClearFinishedFormatMoveAsync(group, episode, cancellationToken).ConfigureAwait(false);
        var (admitted, refusal) = await AdmitBootstrapAsync(group, cacheSet, approval, createEnrollment, episode, cancellationToken).ConfigureAwait(false);
        if (admitted is not { } bootstrap)
        {
            return Refused(group, approval, createEnrollment, refusal);
        }

        // A forced epoch is above the floor and never below the server's clock, as an ordinary bootstrap's, which covers a node the list no longer shows.
        var now = await stateScripts.ServerMicrosecondsAsync(placement.State(group).Key).ConfigureAwait(false);
        // A replacement also starts above the Off it dropped, so no node sees that epoch under two identities.
        var ep = Math.Max(floor is { } fenced ? Math.Max(fenced + 1, now) : now, dropped + 1);
        var initial = InitialTarget(caches, cacheSet, ep, bootstrap.Id, approval);
        var target = BindBootstrapAdmission(initial, bootstrap.Admission);
        var result = await RunAsync(group, StateExpectation.Absent, target, sequence, cancellationToken).ConfigureAwait(false);
        var created = result.Outcome == TransitionOutcome.Completed;
        if (created && approval is not null)
        {
            ReportForceInit(group, approval, target.Id);
        }

        return new InitResult(created ? MoveScripts.StateCreated : MoveScripts.StateNotInitial, ep, target.Id);
    }

    // A null result leaves no pending state, so a fresh bootstrap follows above the epoch of an Off it dropped.
    private async Task<(InitResult? Done, long DroppedEp)> SettlePendingBootstrapAsync(
        string group, string cacheSet, ForcedInitialization? approval, bool enable, long? floor, Episode episode, CancellationToken cancellationToken)
    {
        if (await ReadBootstrapStateAsync(group, cancellationToken).ConfigureAwait(false) is not { } pending)
        {
            // A state drop whose reply was lost is reported once its state is seen gone.
            return _droppedOffs.TryRemove(group, out var lost) ? (null, ReportReplaced(group, lost)) : (null, 0);
        }

        _droppedOffs.TryRemove(group, out _);
        if (!ReplacesPending(pending, cacheSet, approval, floor) &&
            await ResumeBootstrapAsync(group, cacheSet, approval, enable, floor, pending, episode, cancellationToken).ConfigureAwait(false) is { } resumed)
        {
            return (resumed, 0);
        }

        if (await DropPendingBootstrapAsync(group, pending, episode, cancellationToken).ConfigureAwait(false) is { } kept)
        {
            return (Refused(group, approval, enable && !pending.Durable, kept), 0);
        }

        _droppedOffs.TryRemove(group, out _);
        return (null, ReportReplaced(group, (pending.Id, pending.Ep)));
    }

    private long ReportReplaced(string group, (string Id, long Ep) dropped)
    {
        report?.Invoke(ForceInitReplacedAlert, $"{group}: {dropped.Id}");
        return dropped.Ep;
    }

    private InitResult Refused(string group, ForcedInitialization? approval, bool enable, string reason)
    {
        if (!enable || approval is not null)
        {
            return ForceRefused(group, approval, reason);
        }

        // One alert per group and reason, so a resend that is refused again for the same reason stays quiet until an enable succeeds.
        if (!_enableRefusals.TryGetValue(group, out var last) || last != reason)
        {
            _enableRefusals[group] = reason;
            report?.Invoke(EnableRefusedAlert, $"{group}: {reason}");
        }

        return InitRefused();
    }

    // A refused force init names its reason; a null reason was already alerted by the floor source.
    private InitResult ForceRefused(string group, ForcedInitialization? approval, string? reason)
    {
        if (approval is not null && reason is not null)
        {
            report?.Invoke(ForceInitRefusedAlert, $"{group}: {reason}");
        }

        return InitRefused();
    }

    private void ReportForceInit(string group, ForcedInitialization approval, string id)
    {
        KeyMoveTelemetry.CountExceptionOperation(group, ApprovalKinds.ForceInit);
        report?.Invoke(ApprovalKinds.ForceInit, $"Operator {approval.OperatorId} set Off for {group} under {id}, accepting possible data loss.");
    }

    private async Task<long?> FencedEpochFloorAsync(string group, CancellationToken cancellationToken)
    {
        try
        {
            return readFencedEpochFloor is { } read ? await read(group, cancellationToken).ConfigureAwait(false) : null;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            report?.Invoke(ForceInitRefusedAlert, $"{group}: node_list_unreadable");
            return null;
        }
    }

    private async Task<StateRecord?> ReadBootstrapStateAsync(string group, CancellationToken cancellationToken)
    {
        try
        {
            return await ReadStateAsync(group, cancellationToken).ConfigureAwait(false);
        }
        catch (FormatException)
        {
            // The leased preflight still checks key existence, including hashes with only a surviving marker.
            return null;
        }
    }

    // Null when a forced Off stopped before its commit marker on a changed admission, which only a fresh bootstrap gets past.
    private async Task<InitResult?> ResumeBootstrapAsync(
        string group, string cacheSet, ForcedInitialization? approval, bool enable, long? floor, StateRecord pending, Episode episode, CancellationToken cancellationToken)
    {
        if (!IsPendingBootstrap(pending, cacheSet) || !MatchesBootstrapApproval(pending, approval, floor))
        {
            return Refused(group, approval, enable && !pending.Durable, pending.Ep <= floor && MatchesBootstrapApproval(pending, approval, 0) ? "floor_above_pending" : "pending_mismatch");
        }

        var resumed = await CompleteAsync(group, episode, pending.Id, readCommitEvidence: true, cancellationToken).ConfigureAwait(false);
        if (approval is not null && resumed.Outcome == TransitionOutcome.StateChanged && !episode.PastMarker &&
            await ReadBootstrapStateAsync(group, cancellationToken).ConfigureAwait(false) is { Durable: false } stalled &&
            stalled.Id == pending.Id && stalled.Field(StateFields.CommitBegun).Length == 0)
        {
            return null;
        }

        var created = resumed.Outcome == TransitionOutcome.Completed;
        if (created && approval is not null)
        {
            ReportForceInit(group, approval, pending.Id);
        }

        return new InitResult(created ? MoveScripts.StateCreated : MoveScripts.StateNotInitial, pending.Ep, pending.Id);
    }

    // The control records go first, so a crash keeps the pending state and a resend drops it again; null once both are gone.
    private async Task<string?> DropPendingBootstrapAsync(string group, StateRecord pending, Episode episode, CancellationToken cancellationToken)
    {
        if (episode.Sequence.Fence is not { } fence)
        {
            return LeaseLostReason;
        }

        try
        {
            var kept = await DropPendingControlsAsync(RecordSide.Src, group, pending, episode, cancellationToken).ConfigureAwait(false) ??
                await DropPendingControlsAsync(RecordSide.Dst, group, pending, episode, cancellationToken).ConfigureAwait(false);
            if (kept is not null)
            {
                return kept;
            }

            if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is not null)
            {
                return LeaseLostReason;
            }

            // Kept until the drop is decided, so a send after a lost reply still reports it.
            _droppedOffs[group] = (pending.Id, pending.Ep);
            var dropped = await dstState.RunAsync(MoveScripts.DropPendingStateOp(placement.State(group).Key, pending.Id, pending.Ep, fence), wayBack: false).ConfigureAwait(false);
            if (dropped is { Confirmed: true, Code: MoveScripts.Written })
            {
                return null;
            }

            if (dropped.Code != MoveScripts.LeaseNotHeld && (!dropped.Confirmed || dropped.Code == RecordWrite.NoCode) &&
                (await ReadBootstrapStateAsync(group, cancellationToken).ConfigureAwait(false))?.Id != pending.Id)
            {
                return null;
            }

            _droppedOffs.TryRemove(group, out _);
            return dropped.Code == MoveScripts.LeaseNotHeld ? LeaseLostReason : PendingKept;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return RedisUnavailable;
        }
    }

    private async Task<string?> DropPendingControlsAsync(RecordSide side, string group, StateRecord pending, Episode episode, CancellationToken cancellationToken)
    {
        var (owners, unresolved) = await ResolveRecordOwnersAsync(side, Keys(side, group)).ConfigureAwait(false);
        if (unresolved)
        {
            return ControlKept;
        }

        foreach (var (writer, keys) in owners)
        {
            if (await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is not null)
            {
                return LeaseLostReason;
            }

            var dropped = await writer.RunManyAsync([.. keys.Select(key => MoveScripts.DropPendingControlOp(key, pending.Id, pending.Ep))], wayBack: false).ConfigureAwait(false);
            if (!dropped.Confirmed || dropped.Code != MoveScripts.Written)
            {
                return ControlKept;
            }
        }

        return null;
    }

    // The refusal names why no bootstrap was admitted, for a force init's alert.
    private async Task<((string Id, RecoveryAdmission Admission)? Bootstrap, string Refusal)> AdmitBootstrapAsync(
        string group, string cacheSet, ForcedInitialization? approval, bool createEnrollment, Episode episode, CancellationToken cancellationToken)
    {
        var (database, key) = placement.State(group);
        try
        {
            if (await database.KeyExistsAsync(key, Master).WaitAsync(cancellationToken).ConfigureAwait(false))
            {
                return (null, RecordSurvives);
            }

            var (admission, refusal) = await CaptureEmptyBootstrapAdmissionAsync(group, cancellationToken).ConfigureAwait(false);
            if (admission is null)
            {
                return (null, refusal);
            }

            var id = approval is null
                ? await FindEnrollmentAsync(group, cacheSet, createEnrollment, episode, cancellationToken).ConfigureAwait(false)
                : MoveScripts.NewNonce();
            if (id is null)
            {
                return (null, "no_enrollment");
            }

            return await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) == admission.Generations ? ((id, admission), string.Empty) : (null, GenerationChanged);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return (null, RedisUnavailable);
        }
    }

    private StateTarget InitialTarget(string caches, string cacheSet, long ep, string id, ForcedInitialization? approval)
    {
        var timestamp = time.GetUtcNow().ToUnixTimeMilliseconds();
        var previous = StateRecord.FormatPrev(KeyMoveStates.Off, "none", 0, ep, id);
        var target = new StateTarget(KeyMoveStates.Off, "none", 0, ep, id, previous, timestamp, Caches: (caches, cacheSet), Set: [(StateFields.FreshInstance, id), (StateFields.BootstrapEnrollment, id)]);
        if (approval is null)
        {
            return target;
        }

        return target with
        {
            Set =
            [
                .. target.Set!,
                (StateFields.ForceInitIdentity, id),
                (StateFields.ForceInitOperator, approval.OperatorId),
                (StateFields.ForceInitReason, approval.Reason),
                (StateFields.ForceInitAt, timestamp.ToString(CultureInfo.InvariantCulture)),
            ],
        };
    }
}
