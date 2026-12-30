using System.Globalization;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed class KeyMoveOperations(Router router, KeyMoveSetup setup) : IKeyMoveOperations
{
    private const string ConfirmTextMismatch = "The confirm text is not the one the claim command needs.";

    private static readonly char[] ReasonSeparator = ['\n'];

    public Task WaitUntilStartedAsync(CancellationToken cancellationToken = default) =>
        router.WaitUntilStartedAsync(cancellationToken);

    public async Task<KeyMoveStatus?> GetStatusAsync(string group, CancellationToken cancellationToken = default)
    {
        var state = await Runtime().Store.ReadAsync(Registered(group), cancellationToken).ConfigureAwait(false);
        return state is null ? null : StatusOf(group, state);
    }

    public async Task<bool> InitializeAsync(string group, CancellationToken cancellationToken = default)
    {
        var name = Registered(group);
        if (setup.Facts.SourcelessCaches(name) is { Count: > 0 } sourceless)
        {
            throw new InvalidOperationException($"Group '{name}' has caches registered with no source ({string.Join(", ", sourceless)}), so a move cannot start on it: a node that restarted during the move could not attach them. Register their sources first.");
        }

        var cacheIds = setup.Caches.Where(c => c.Group == name).Select(c => c.Name);
        var result = await Runtime().Commands.InitAsync(name, cacheIds, cancellationToken).ConfigureAwait(false);
        if (result.Code is not (MoveScripts.StateCreated or MoveScripts.StateRefreshed))
        {
            return false;
        }

        await RefreshAsync(name, cancellationToken).ConfigureAwait(false);
        return true;
    }

    public async Task<KeyMoveEnableResult> EnableInstanceMoveAsync(string group, string confirm, CancellationToken cancellationToken = default)
    {
        var name = InstanceGroup(group);
        var result = await Runtime().Commands.EnableInstanceMoveAsync(name, confirm, cancellationToken).ConfigureAwait(false);
        return await EnableResultAsync(name, result, cancellationToken).ConfigureAwait(false);
    }

    public async Task<KeyMoveEnableResult> ForceInitializeAsync(string group, string confirm, string operatorId, string reason, CancellationToken cancellationToken = default)
    {
        var name = InstanceGroup(group);
        var cacheIds = setup.Caches.Where(c => c.Group == name).Select(c => c.Name);
        var result = await Runtime().Commands.ForceInitializeAsync(name, cacheIds, confirm, operatorId, reason, cancellationToken).ConfigureAwait(false);
        return await EnableResultAsync(name, result, cancellationToken).ConfigureAwait(false);
    }

    public async Task<KeyMoveRebuildResult> RebuildStateAsync(string group, string confirm, string operatorId, string reason, CancellationToken cancellationToken = default)
    {
        var name = Registered(group);
        ArgumentException.ThrowIfNullOrWhiteSpace(operatorId);
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        if (confirm != ApprovalKinds.RebuildStateConfirmation)
        {
            throw new ArgumentException($"A rebuild of the state needs exactly this text: \"{ApprovalKinds.RebuildStateConfirmation}\".", nameof(confirm));
        }

        _ = Runtime();
        var result = await router.KeyMove!.RebuildStateAsync(name, operatorId, reason, cancellationToken).ConfigureAwait(false);
        if (result == KeyMoveRebuildResult.Rebuilt)
        {
            await RefreshAsync(name, cancellationToken).ConfigureAwait(false);
        }

        return result;
    }

    public Task<bool> HoldAsync(string group, string reason, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        return Runtime().Commands.HoldAsync(Registered(group), reason).WaitAsync(cancellationToken);
    }

    public Task<ContractResumeResult> ResumeAsync(string group, CancellationToken cancellationToken = default) =>
        Runtime().Commands.ResumeAsync(Registered(group), cancellationToken).WaitAsync(cancellationToken);

    public Task<ContractResumeResult> ReleaseHoldAsync(string group, CancellationToken cancellationToken = default) =>
        Runtime().Commands.ReleaseHoldAsync(Registered(group), cancellationToken).WaitAsync(cancellationToken);

    public async Task<KeyMoveApproval> ApproveAsync(string group, string kind, string confirm, string operatorId, CancellationToken cancellationToken = default)
    {
        var method = kind switch
        {
            KeyMoveApprovalKinds.StreamGroupAbandon => nameof(ApproveStreamGroupAbandonAsync),
            KeyMoveApprovalKinds.StreamDrainDiscard => nameof(ApproveStreamDiscardAsync),
            _ => null,
        };
        if (method is not null)
        {
            throw new ArgumentException($"The {kind} approval is for one stream: call {method}.", nameof(kind));
        }

        var result = await Runtime().Commands.ApproveAsync(Registered(group), kind, confirm, operatorId, cancellationToken).ConfigureAwait(false);
        return (KeyMoveApproval)(int)result;
    }

    public Task<bool> AcceptUnconfirmedWritesAsync(KeyMoveInstance instance, string confirm, string operatorId, CancellationToken cancellationToken = default)
    {
        var side = instance switch
        {
            KeyMoveInstance.Source => RecordSide.Src,
            KeyMoveInstance.Destination => RecordSide.Dst,
            _ => throw new ArgumentOutOfRangeException(nameof(instance), instance, "Not an instance of a move."),
        };
        return Runtime().Commands.AcceptUnconfirmedWritesAsync(side, confirm, operatorId, cancellationToken);
    }

    public Task<KeyMoveApproval> ApproveStreamGroupAbandonAsync(string group, string stream, string consumerGroup, string confirm, string operatorId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerGroup);
        return ApproveStreamAsync(group, stream, ApprovalKinds.StreamGroupAbandon, confirm, operatorId, (drain, state) => drain.ApproveAbandonAsync(group, state, stream, consumerGroup, confirm, operatorId, cancellationToken), cancellationToken);
    }

    public Task<KeyMoveApproval> ApproveStreamDiscardAsync(string group, string stream, string confirm, string operatorId, CancellationToken cancellationToken = default) =>
        ApproveStreamAsync(group, stream, ApprovalKinds.StreamDrainDiscard, confirm, operatorId, (drain, state) => drain.ApproveDiscardAsync(group, state, stream, confirm, operatorId, cancellationToken), cancellationToken);

    public async Task<KeyMoveDryRun> RunDryRunAsync(string group, bool reverse = false, CancellationToken cancellationToken = default)
    {
        var report = await router.DryRunAsync(Registered(group), reverse ? "rev" : "fwd", cancellationToken).ConfigureAwait(false);
        var caches = report.Caches.ToDictionary(c => c.Key, c => new KeyMoveDryRunCache(c.Value.Counts, c.Value.Sizes), StringComparer.Ordinal);
        return new KeyMoveDryRun(report.Scanned, report.EstimatedStandardBytes, report.EstimatedDuration, caches);
    }

    public async Task<KeyMoveClaimResult> ReleaseClaimAsync(string group, string expected, string confirm, CancellationToken cancellationToken = default)
    {
        var (name, node) = ClaimCommand(group, expected, confirm, KeyMoveClaimConfirmations.Release);
        return ResultOf(await node.ReleaseClaimAsync(name, expected, confirm, cancellationToken).ConfigureAwait(false));
    }

    public async Task<KeyMoveClaimResult> CertifyClaimAsync(string group, string expected, string confirm, CancellationToken cancellationToken = default)
    {
        var (name, node) = ClaimCommand(group, expected, confirm, KeyMoveClaimConfirmations.Certify);
        return ResultOf(await node.CertifyClaimAsync(name, expected, confirm, cancellationToken).ConfigureAwait(false));
    }

    public Task<string?> ReadClaimAsync(string group, CancellationToken cancellationToken = default)
    {
        var name = Registered(group);
        _ = Runtime();
        return router.KeyMove!.ReadClaimAsync(name);
    }

    internal static KeyMoveClaimResult ResultOf(ClaimCommandOutcome outcome) => outcome switch
    {
        ClaimCommandOutcome.Done => KeyMoveClaimResult.Done,
        ClaimCommandOutcome.DoneUnconfirmed => KeyMoveClaimResult.DoneNotReplicated,
        ClaimCommandOutcome.Changed => KeyMoveClaimResult.Changed,
        ClaimCommandOutcome.NeedsCertify => KeyMoveClaimResult.NeedsCertify,
        ClaimCommandOutcome.NoEvidence => KeyMoveClaimResult.NoEvidence,
        ClaimCommandOutcome.Unknown => KeyMoveClaimResult.Unknown,
        _ => KeyMoveClaimResult.Refused,
    };

    internal static KeyMoveStatus StatusOf(string group, StateRecord state)
    {
        var approvals = (state.FieldNames ?? [])
            .Where(f => f.StartsWith(StateFields.ApprovalPrefix, StringComparison.Ordinal))
            .Select(f => StreamDrainGate.StandingStreamApproval(state, f)
                ?? (Approval.ValidFor(state, f[StateFields.ApprovalPrefix.Length..]) is { } approval ? approval.Kind : null))
            .OfType<string>()
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)
            .ToArray();
        var blocked = state.Field(StateFields.Blocked);
        var since = long.TryParse(state.Field(StateFields.BlockedAt), NumberStyles.Integer, CultureInfo.InvariantCulture, out var ms) && blocked.Length > 0
            ? DateTimeOffset.FromUnixTimeMilliseconds(ms)
            : (DateTimeOffset?)null;
        return new KeyMoveStatus(
            group,
            StageOf(state.State),
            state.Direction == "rev",
            state.Durable,
            NullIfEmpty(state.HoldOp),
            NullIfEmpty(state.HoldAuto),
            approvals,
            state.Residue ?? new Dictionary<string, long>(),
            blocked.Split(ReasonSeparator, StringSplitOptions.RemoveEmptyEntries),
            since);
    }

    internal static KeyMoveStage StageOf(string state) => state switch
    {
        KeyMoveStates.Preparing => KeyMoveStage.Preparing,
        KeyMoveStates.Switching => KeyMoveStage.Switching,
        KeyMoveStates.Copying => KeyMoveStage.Copying,
        KeyMoveStates.Copied => KeyMoveStage.Copied,
        KeyMoveStates.Done => KeyMoveStage.Done,
        _ => KeyMoveStage.Off,
    };

    private static string? NullIfEmpty(string value) => value.Length == 0 ? null : value;

    // A first enable whose leader stopped before the durable write: a resend on the leader finishes it.
    private static bool PendingFirstEnable(StateRecord state) =>
        !state.Durable && state.Field(StateFields.BootstrapEnrollment) == state.Id;

    private async Task<KeyMoveApproval> ApproveStreamAsync(string group, string stream, string kind, string confirm, string operatorId, Func<InstanceStreamDrain, StateRecord, Task<ApproveResult>> approve, CancellationToken cancellationToken)
    {
        var name = Registered(group);
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        StreamDrainGate.RequireConsent(kind, ApprovalKinds.ConfirmTexts[kind], confirm, operatorId);
        var runtime = Runtime();
        if (router.KeyMove!.StreamDrain is not { } drain || !drain.Drains(name, stream))
        {
            return KeyMoveApproval.NotApplicable;
        }

        return await runtime.Store.ReadAsync(name, cancellationToken).ConfigureAwait(false) is { } state
            ? (KeyMoveApproval)(int)await approve(drain, state).ConfigureAwait(false)
            : KeyMoveApproval.NoState;
    }

    private KeyMoveRuntime Runtime() =>
        router.KeyMove?.Runtime ?? throw new InvalidOperationException("The library is not started, or it stopped: the key move operations need its Redis connection.");

    private (string Group, KeyMoveNode Node) ClaimCommand(string group, string expected, string confirm, string needed)
    {
        var name = Registered(group);
        ArgumentException.ThrowIfNullOrEmpty(expected);
        if (!string.Equals(confirm, needed, StringComparison.Ordinal))
        {
            throw new ArgumentException(ConfirmTextMismatch, nameof(confirm));
        }

        _ = Runtime();
        return (name, router.KeyMove!);
    }

    // A refusal reads the state once to tell an enabled group from one whose records do not allow the command.
    private async Task<KeyMoveEnableResult> EnableResultAsync(string group, InitResult result, CancellationToken cancellationToken)
    {
        if (result.Code == MoveScripts.StateCreated)
        {
            await RefreshAsync(group, cancellationToken).ConfigureAwait(false);
            return KeyMoveEnableResult.Created;
        }

        // One read, also on a busy lease, so a caller pinned to another node than the leader still sees the group enabled.
        var state = await Runtime().Store.ReadAsync(group, cancellationToken).ConfigureAwait(false);
        if (state is not null && !PendingFirstEnable(state))
        {
            return KeyMoveEnableResult.AlreadyEnabled;
        }

        // The leader refuses a pending first enable that no longer matches the registration, so a resend would not help.
        return result.Code == MoveScripts.LeaseNotHeld ? KeyMoveEnableResult.LeaseBusy : KeyMoveEnableResult.Refused;
    }

    // Until this node reads the record, its writes to the group still fail closed.
    private async Task RefreshAsync(string group, CancellationToken cancellationToken)
    {
        if (router.Library?.KeyMove is NodePlane plane)
        {
            await plane.RefreshAsync(group, cancellationToken).ConfigureAwait(false);
        }
        else if (router.KeyMove is { } node)
        {
            await node.Monitor.RefreshAsync(group, cancellationToken).ConfigureAwait(false);
        }
    }

    private string InstanceGroup(string group)
    {
        var name = Registered(group);
        return setup.Groups.Any(g => g.Name == name && g.InstanceMove)
            ? name
            : throw new ArgumentException($"The group {name} is not an instance move group of this application.", nameof(group));
    }

    private string Registered(string group)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(group);
        return setup.Groups.Any(g => g.Name == group)
            ? group
            : throw new ArgumentException($"The group {group} is not a key move group of this application.", nameof(group));
    }
}
