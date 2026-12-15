namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The gate's failures or its short-lived authorization for one transition.</summary>
internal sealed record InstanceGateDecision(IReadOnlyList<GateFailure> Failures, InstanceGateApproval? Approval = null)
{
    public SequenceOptions Bind(SequenceOptions sequence) => Failures.Count == 0 && Approval is { } approval
        ? sequence with { GateApproval = approval }
        : throw new InvalidOperationException("The instance gate did not authorize a transition.");
}
