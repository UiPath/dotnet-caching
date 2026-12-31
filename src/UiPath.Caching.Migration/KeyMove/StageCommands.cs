namespace UiPath.Caching.Migration.KeyMove;

internal sealed class StageCommands(StateStore store, MoveScripts scripts, MoveKeyNames names, ISetDrain? sets = null, Func<string, bool>? onInstances = null, ReplicaCommandParts? replicas = null)
{
    private const int ApprovalWrites = 3;

    // Covers a failover in progress, where a missing answer means that the primary itself is about to be replaced.
    private static readonly TimeSpan OpenWritesGrace = TimeSpan.FromSeconds(60);

    // Writes wait up to 10 s at a stage change, so this refuses none.
    private static readonly TimeSpan ClosedWritesGrace = TimeSpan.FromSeconds(5);

    // A server can end its WAIT a moment before the timeout, which must not cost a second WAIT.
    private static readonly TimeSpan WaitEndsEarly = TimeSpan.FromMilliseconds(100);

    public Task<InitResult> InitAsync(string group, IEnumerable<string> cacheIds, CancellationToken cancellationToken) => store.InitAsync(group, cacheIds, cancellationToken);

    public Task<bool> HoldAsync(string group, string reason) => store.SetHoldAsync(group, HoldKind.Operator, reason);

    /// <summary>Clears both hold classes after any pending contract failures have been reconciled.</summary>
    public Task<ContractResumeResult> ResumeAsync(string group, CancellationToken cancellationToken = default) =>
        store.ResumeAsync(group, [HoldKind.Operator, HoldKind.Automatic], cancellationToken);

    /// <summary>Clears the operator hold only; the automatic hold, where a broken contract is kept, stays.</summary>
    public Task<ContractResumeResult> ReleaseHoldAsync(string group, CancellationToken cancellationToken = default) =>
        store.ResumeAsync(group, [HoldKind.Operator], cancellationToken);

    /// <summary>Stores an exception consent for the current state identity.</summary>
    public async Task<ApproveResult> ApproveAsync(string group, string kind, string confirm, string operatorId, CancellationToken cancellationToken)
    {
        if (!ApprovalKinds.ConfirmTexts.TryGetValue(kind, out var text))
        {
            return ApproveResult.UnknownKind;
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(confirm);
        ArgumentException.ThrowIfNullOrWhiteSpace(operatorId);
        if (confirm != text)
        {
            throw new ArgumentException($"The {kind} approval goes past a check, so it needs exactly this text: \"{text}\".", nameof(confirm));
        }

        if (await store.ReadAsync(group, cancellationToken).ConfigureAwait(false) is not { } state)
        {
            return ApproveResult.NoState;
        }

        if (!Applies(group, kind, state) || await EvidenceAsync(group, kind, state, cancellationToken).ConfigureAwait(false) is not { } evidence)
        {
            return ApproveResult.NotApplicable;
        }

        var approval = new Approval(kind, state.Identity, evidence, operatorId, confirm);
        var code = await scripts.FieldsAsync(names.State(group), state.Id, [(StateFields.ApprovalPrefix + kind, approval.Encode())], []).ConfigureAwait(false);
        return code switch
        {
            MoveScripts.Written => ApproveResult.Stored,
            MoveScripts.IdentityMismatch => ApproveResult.StateMoved,
            _ => ApproveResult.NoState,
        };
    }

    /// <summary>The abandon of a done group: the leader flips to off and purges.</summary>
    public Task<ApproveResult> AbandonAsync(string group, string confirm, string operatorId, CancellationToken cancellationToken) =>
        ApproveAsync(group, ApprovalKinds.Abandon, confirm, operatorId, cancellationToken);

    /// <summary>Stores <c>unconfirmed</c> for a side of the open instance move; false when there is none, when a cache must keep its data, or when the move changed meanwhile.</summary>
    internal async Task<bool> AcceptUnconfirmedWritesAsync(RecordSide side, string confirm, string operatorId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operatorId);
        if (confirm != ApprovalKinds.UnconfirmedWritesConfirmation)
        {
            throw new ArgumentException($"Going on without a replica needs exactly this text: \"{ApprovalKinds.UnconfirmedWritesConfirmation}\".", nameof(confirm));
        }

        if (replicas is not { } parts)
        {
            return false;
        }

        var moving = await MovingGroupsAsync(parts, cancellationToken).ConfigureAwait(false);
        if (RefusedForKeptData(parts, moving))
        {
            return false;
        }

        return await LowerOpenMoveAsync(parts, side, moving, $"operator {operatorId} let the move go on without a replica's confirmation", null, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>The leader's own form of <see cref="AcceptUnconfirmedWritesAsync"/>, once no replica of the side has answered for <paramref name="unanswered"/>; false while that is too short, or for a move the operator command refuses.</summary>
    internal async Task<bool> GoOnWithPrimaryOnlyAsync(RecordSide side, TimeSpan unanswered, Func<string, LeaseFence?> lease, CancellationToken cancellationToken)
    {
        var absent = unanswered + WaitEndsEarly;
        if (replicas is not { } parts || absent < ClosedWritesGrace)
        {
            return false;
        }

        var moving = await MovingGroupsAsync(parts, cancellationToken).ConfigureAwait(false);
        if (absent < OpenWritesGrace && !moving.Any(move => ClosesWrites(parts, move.Group, move.State)))
        {
            return false;
        }

        // The wait itself is told already, so a refusal says nothing more.
        return !RefusedForKeptData(parts with { Alert = null }, moving) &&
            await LowerOpenMoveAsync(
                parts, side, moving, $"no replica answered for {(long)absent.TotalSeconds} s, so the move goes on with the primary only", lease, cancellationToken).ConfigureAwait(false);
    }

    internal Task<InitResult> EnableInstanceMoveAsync(string group, string confirm, CancellationToken cancellationToken)
    {
        if (confirm != ApprovalKinds.EnableInstanceMoveConfirmation)
        {
            throw new ArgumentException($"The first enable of an instance move needs exactly this text: \"{ApprovalKinds.EnableInstanceMoveConfirmation}\".", nameof(confirm));
        }

        return store.EnableInstanceMoveAsync(group, cancellationToken);
    }

    internal Task<InitResult> ForceInitializeAsync(
        string group, IEnumerable<string> cacheIds, string confirm, string operatorId, string reason, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operatorId);
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        if (confirm != ApprovalKinds.ForceInitConfirmation)
        {
            throw new ArgumentException($"Force initialization needs exactly this text: \"{ApprovalKinds.ForceInitConfirmation}\".", nameof(confirm));
        }

        return store.ForceInitializeAsync(group, cacheIds, new ForcedInitialization(operatorId, reason), cancellationToken);
    }

    // Every node waits with its writes while a state is pending, and a cache with no origin takes none in switching, nor in preparing on the way back.
    private static bool ClosesWrites(ReplicaCommandParts parts, string group, StateRecord state) =>
        !state.Durable ||
        (state is { State: KeyMoveStates.Switching } or { State: KeyMoveStates.Preparing, Direction: MoverPasses.Reverse } && parts.Caches.Any(cache => cache.Group == group && cache.NoOrigin));

    private static bool RefusedForKeptData(ReplicaCommandParts parts, IReadOnlyList<(string Group, StateRecord State)> moving)
    {
        var refused = false;
        foreach (var (group, state) in moving)
        {
            var registered = parts.Caches.Where(cache => cache.Group == group).Select(cache => InstanceGateInputs.Requirements(cache, streams: false)).ToArray();

            // A durable cache counts too: the application asked for a confirmed write. A cache of the move that this node does not register may be either.
            var kept = registered
                .Where(cache => cache.MustKeep || cache.Durable)
                .Select(cache => cache.Cache)
                .Concat(state.CacheIds.Except(registered.Select(cache => cache.Cache), StringComparer.Ordinal))
                .ToArray();
            if (kept.Length > 0)
            {
                parts.Alert?.Invoke(new KeyMoveAlert(group, InstanceWitness.ReplicaUnconfirmedRefused, string.Join(',', kept)));
                refused = true;
            }
        }

        return refused;
    }

    private static string Lowered(RecordSide side, string id, ReplicaMode source, ReplicaMode destination) =>
        StateRecord.FormatApprovedModes(
            id,
            side == RecordSide.Src ? ReplicaMode.Unconfirmed : source,
            side == RecordSide.Dst ? ReplicaMode.Unconfirmed : destination);

    private async Task<IReadOnlyList<(string Group, StateRecord State)>> MovingGroupsAsync(ReplicaCommandParts parts, CancellationToken cancellationToken)
    {
        var moving = new List<(string, StateRecord)>();
        foreach (var group in parts.Groups)
        {
            if (await store.ReadAsync(group, cancellationToken).ConfigureAwait(false) is { } state && state is not { State: KeyMoveStates.Off, Durable: true } && !state.MoveFinished)
            {
                moving.Add((group, state));
            }
        }

        return moving;
    }

    private async Task<bool> LowerOpenMoveAsync(
        ReplicaCommandParts parts, RecordSide side, IReadOnlyList<(string Group, StateRecord State)> moving, string reason, Func<string, LeaseFence?>? lease, CancellationToken cancellationToken)
    {
        foreach (var (group, state) in moving)
        {
            // A claim that is live under the state's token is the open move; the claim refuses a second one.
            if (state.Claim.Length > 0 &&
                await parts.ReadClaim(group, cancellationToken).ConfigureAwait(false) is { IsLive: true } claim && claim.Token == state.Claim)
            {
                // The leader writes under its lease only. It is asked for after the reads, since it may end, or be taken again, while they run.
                var fence = lease?.Invoke(group);
                if (lease is not null && fence is null)
                {
                    continue;
                }

                var held = new ReplicaModeClaim(group, claim.Status, claim.Token) { Lease = fence };
                return await LowerAsync(parts, side, state, held, reason, cancellationToken).ConfigureAwait(false);
            }
        }

        return false;
    }

    private async Task<bool> LowerAsync(
        ReplicaCommandParts parts, RecordSide side, StateRecord state, ReplicaModeClaim claim, string reason, CancellationToken cancellationToken)
    {
        // Up to the commit marker the leader raises the stored mode back to the approved one, so that goes first: one that stops in between leaves a start that still waits.
        if (await LowerApprovalAsync(side, claim.Group, state, claim.Lease, cancellationToken).ConfigureAwait(false) is not { } approvalLowered)
        {
            return false;
        }

        var stored = await parts.Modes.ReadAsync(side, cancellationToken).ConfigureAwait(false);
        // A mode that is unconfirmed already is swapped too: the swap is what notices a claim that changed since it was read.
        var swapped = await parts.Modes.SwapAsync(side, ReplicaMode.Unconfirmed, stored, claim, cancellationToken).ConfigureAwait(false);
        if (approvalLowered || (swapped && stored != ReplicaMode.Unconfirmed))
        {
            parts.Alert?.Invoke(new KeyMoveAlert(
                claim.Group,
                InstanceWitness.ReplicaUnconfirmed,
                $"{SideCapabilities.Label(side)}: {reason}, a failover can lose its last writes"));
        }

        return swapped;
    }

    // Whether the approval of the side was lowered; null when it could not be. A command for the other side writes the same field.
    private async Task<bool?> LowerApprovalAsync(RecordSide side, string group, StateRecord state, LeaseFence? fence, CancellationToken cancellationToken)
    {
        for (var attempt = 1; attempt <= ApprovalWrites; attempt++)
        {
            if (state.UncommittedApprovedModes is not var (source, destination) || (side == RecordSide.Src ? source : destination) != ReplicaMode.Confirmed)
            {
                return false;
            }

            var lowered = Lowered(side, state.Id, source, destination);
            var written = await scripts.FieldsAsync(
                names.State(group), state.Id, [(StateFields.ApprovedReplicaModes, lowered)], [], fence, uncommittedAt: (StateFields.ApprovedReplicaModes, state.Field(StateFields.ApprovedReplicaModes)))
                .WaitAsync(cancellationToken).ConfigureAwait(false);

            // A marker set since the state was read leaves only the stored mode to lower.
            if (written is MoveScripts.Written or MoveScripts.CommitAlreadyBegun)
            {
                return written == MoveScripts.Written;
            }

            // A move abandoned and started again since is not the one that was accepted.
            if (written != MoveScripts.FieldChanged ||
                await store.ReadAsync(group, cancellationToken).ConfigureAwait(false) is not { } current ||
                current.Id != state.Id || current.Claim != state.Claim)
            {
                return null;
            }

            state = current;
        }

        return null;
    }

    private bool Applies(string group, string kind, StateRecord state) => kind switch
    {
        ApprovalKinds.DrainDiscard => SetDrainGate.DrainedSide(state) is not null,
        ApprovalKinds.ForceReverse => state is { State: KeyMoveStates.Copying or KeyMoveStates.Copied, Direction: "fwd" },
        // An instance move has no exit from done: its claim cannot be reopened.
        ApprovalKinds.Abandon => state.State == KeyMoveStates.Done && onInstances?.Invoke(group) != true,
        _ => false,
    };

    // A discard covers the sets the drained side holds now; with none there is nothing to approve.
    private async Task<string?> EvidenceAsync(string group, string kind, StateRecord state, CancellationToken cancellationToken)
    {
        if (kind != ApprovalKinds.DrainDiscard)
        {
            return string.Empty;
        }

        if (sets is null || SetDrainGate.DrainedSide(state) is not { } side)
        {
            return null;
        }

        var residue = await sets.ResidueAsync(group, state.Id, side, cancellationToken).ConfigureAwait(false);
        return residue.IsEmpty ? null : residue.Digest;
    }
}
