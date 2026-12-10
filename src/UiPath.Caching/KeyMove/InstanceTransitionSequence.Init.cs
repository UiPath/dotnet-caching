using System.Globalization;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    private readonly GroupGate _groups = groups ?? new GroupGate();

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
        if (!_groups.TryEnter(group))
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
        var floor = approval is null ? null : await FencedEpochFloorAsync(group, cancellationToken).ConfigureAwait(false);
        if (approval is not null && floor is not (> 0 and < long.MaxValue))
        {
            return InitRefused();
        }

        var sequence = new SequenceOptions(Fence: lease.Fence, HoldsLease: () => lease.HoldsLease);
        var episode = StartEpisode(group, sequence);
        if (await ReadBootstrapStateAsync(group, cancellationToken).ConfigureAwait(false) is { } pending)
        {
            return await ResumeBootstrapAsync(group, cacheSet, approval, floor, pending, episode, cancellationToken).ConfigureAwait(false);
        }

        if (await AdmitBootstrapAsync(group, cacheSet, approval, createEnrollment, episode, cancellationToken).ConfigureAwait(false) is not { } bootstrap)
        {
            return InitRefused();
        }

        var ep = floor is { } fenced
            ? fenced + 1
            : await stateScripts.ServerMicrosecondsAsync(placement.State(group).Key).ConfigureAwait(false);
        var initial = InitialTarget(group, caches, cacheSet, ep, bootstrap.Id, approval);
        var target = BindBootstrapAdmission(initial, bootstrap.Admission);
        var result = await RunAsync(group, StateExpectation.Absent, target, sequence, cancellationToken).ConfigureAwait(false);
        return new InitResult(result.Outcome == TransitionOutcome.Completed ? MoveScripts.StateCreated : MoveScripts.StateNotInitial, ep, target.Id);
    }

    private async Task<long?> FencedEpochFloorAsync(string group, CancellationToken cancellationToken)
    {
        try
        {
            return readFencedEpochFloor is { } read ? await read(group, cancellationToken).ConfigureAwait(false) : null;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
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

    private async Task<InitResult> ResumeBootstrapAsync(
        string group, string cacheSet, ForcedInitialization? approval, long? floor, StateRecord pending, Episode episode, CancellationToken cancellationToken)
    {
        if (pending.Durable || pending.State != KeyMoveStates.Off || pending.CacheSet != cacheSet ||
            pending.Field(StateFields.BootstrapEnrollment) != pending.Id || !MatchesBootstrapApproval(pending, approval, floor))
        {
            return InitRefused();
        }

        var resumed = await CompleteAsync(group, episode, pending.Id, readCommitEvidence: true, cancellationToken).ConfigureAwait(false);
        return new InitResult(resumed.Outcome == TransitionOutcome.Completed ? MoveScripts.StateCreated : MoveScripts.StateNotInitial, pending.Ep, pending.Id);
    }

    private async Task<(string Id, RecoveryAdmission Admission)?> AdmitBootstrapAsync(
        string group, string cacheSet, ForcedInitialization? approval, bool createEnrollment, Episode episode, CancellationToken cancellationToken)
    {
        var (database, key) = placement.State(group);
        try
        {
            if (await database.KeyExistsAsync(key, Master).WaitAsync(cancellationToken).ConfigureAwait(false) ||
                await CaptureEmptyBootstrapAdmissionAsync(group, cancellationToken).ConfigureAwait(false) is not { } admission)
            {
                return null;
            }

            var id = approval is null
                ? await FindEnrollmentAsync(group, cacheSet, createEnrollment, episode, cancellationToken).ConfigureAwait(false)
                : MoveScripts.NewNonce();
            return id is not null && await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) == admission.Generations
                ? (id, admission)
                : null;
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException)
        {
            return null;
        }
    }

    private StateTarget InitialTarget(string group, string caches, string cacheSet, long ep, string id, ForcedInitialization? approval)
    {
        var timestamp = time.GetUtcNow().ToUnixTimeMilliseconds();
        var previous = StateRecord.FormatPrev(KeyMoveStates.Off, "none", 0, ep, id);
        var target = new StateTarget(KeyMoveStates.Off, "none", 0, ep, id, previous, timestamp, Caches: (caches, cacheSet), Set: [(StateFields.FreshInstance, id), (StateFields.BootstrapEnrollment, id)]);
        if (approval is null)
        {
            return target;
        }

        KeyMoveTelemetry.CountExceptionOperation(group, ApprovalKinds.ForceInit);
        report?.Invoke(ApprovalKinds.ForceInit, $"Operator {approval.OperatorId} requested Off for {group} under {id}, accepting possible data loss.");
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
