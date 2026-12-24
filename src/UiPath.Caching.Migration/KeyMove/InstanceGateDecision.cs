namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The gate's failures or its short-lived authorization for one transition.</summary>
internal sealed record InstanceGateDecision(IReadOnlyList<GateFailure> Failures, InstanceGateApproval? Approval = null)
{
    /// <summary>The leftover in-place keys the gate's inventory found, against the cap, for the report and the gauge; null when the gate read no source inventory.</summary>
    public InstanceLeftoverReport? Leftovers { get; init; }

    /// <summary>The caches of a passed start that move although a failover can lose their entries.</summary>
    public IReadOnlyList<string> RefillAccepted { get; init; } = [];

    public SequenceOptions Bind(SequenceOptions sequence) => Failures.Count == 0 && Approval is { } approval
        ? sequence with { GateApproval = approval }
        : throw new InvalidOperationException("The instance gate did not authorize a transition.");
}
