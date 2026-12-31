namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The claim on the destination a mode is stored for: it is stored only while the group's field holds this status and token.</summary>
internal readonly record struct ReplicaModeClaim(string Group, string Status, string Token)
{
    /// <summary>The start approval a swap is also held to; null holds it to the claim alone.</summary>
    public ReplicaModeApproval? Approval { get; init; }

    /// <summary>The leader lease a swap of the leader itself is also held to; null for an operator command.</summary>
    public LeaseFence? Lease { get; init; }
}
