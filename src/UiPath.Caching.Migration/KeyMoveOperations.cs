using System.Globalization;
using UiPath.Caching.KeyMove;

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
        if (setup.Facts is ISourcelessGroups { } registered && registered.SourcelessCaches(name) is { Count: > 0 } sourceless)
        {
            throw new InvalidOperationException($"Group '{name}' has caches registered with no source ({string.Join(", ", sourceless)}), so a move cannot start on it: a node that restarted during the move could not attach them. Register their sources first.");
        }

        var cacheIds = setup.Caches.Where(c => c.Group == name).Select(c => c.Name);
        var result = await Runtime().Commands.InitAsync(name, cacheIds, cancellationToken).ConfigureAwait(false);
        if (result.Code is not (MoveScripts.StateCreated or MoveScripts.StateRefreshed))
        {
            return false;
        }

        // Until this node reads the record, its writes to the group still fail closed.
        if (router.Library?.KeyMove is NodePlane plane)
        {
            await plane.RefreshAsync(name, cancellationToken).ConfigureAwait(false);
        }
        else if (router.KeyMove is { } node)
        {
            await node.Monitor.RefreshAsync(name, cancellationToken).ConfigureAwait(false);
        }

        return true;
    }

    public Task<bool> HoldAsync(string group, string reason, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        return Runtime().Commands.HoldAsync(Registered(group), reason).WaitAsync(cancellationToken);
    }

    public Task<ContractResumeResult> ResumeAsync(string group, CancellationToken cancellationToken = default) =>
        Runtime().Commands.ResumeAsync(Registered(group), cancellationToken).WaitAsync(cancellationToken);

    public async Task<KeyMoveApproval> ApproveAsync(string group, string kind, string confirm, string operatorId, CancellationToken cancellationToken = default)
    {
        var result = await Runtime().Commands.ApproveAsync(Registered(group), kind, confirm, operatorId, cancellationToken).ConfigureAwait(false);
        return (KeyMoveApproval)(int)result;
    }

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
            .Select(f => f[StateFields.ApprovalPrefix.Length..])
            .Where(kind => Approval.ValidFor(state, kind) is not null)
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

    private string Registered(string group)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(group);
        return setup.Groups.Any(g => g.Name == group)
            ? group
            : throw new ArgumentException($"The group {group} is not a key move group of this application.", nameof(group));
    }
}
