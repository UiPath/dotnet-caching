namespace UiPath.Caching.Migration.KeyMove;

internal sealed class StageCommands(StateStore store, MoveScripts scripts, MoveKeyNames names, ISetDrain? sets = null, Func<string, bool>? onInstances = null)
{
    public Task<InitResult> InitAsync(string group, IEnumerable<string> cacheIds, CancellationToken cancellationToken) => store.InitAsync(group, cacheIds, cancellationToken);

    public Task<bool> HoldAsync(string group, string reason) => store.SetHoldAsync(group, HoldKind.Operator, reason);

    /// <summary>Clears both hold classes after any pending contract failures have been reconciled.</summary>
    public Task<ContractResumeResult> ResumeAsync(string group, CancellationToken cancellationToken = default) =>
        store.ResumeAsync(group, [HoldKind.Operator, HoldKind.Automatic], cancellationToken);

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
