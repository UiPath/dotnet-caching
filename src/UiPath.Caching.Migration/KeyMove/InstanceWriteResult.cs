namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The outcome of a write with the reason for anything but success.</summary>
internal readonly record struct InstanceWriteResult(InstanceWriteOutcome Outcome, string? Reason = null)
{
    internal const string StateCloses = "state_closes";
    internal const string StatePending = "state_pending";
    internal const string UnsupportedCache = "unsupported_cache";
    internal const string NoOriginHold = "no_origin_hold";
    internal const string SourceDown = "source_down";
    internal const string ReplicaWaitRequired = "replica_wait_required";
    internal const string ReplicaUnconfirmed = InstanceWitness.ReplicaUnconfirmed;
    internal const string ReplicaUnavailable = "replica_unavailable";
    internal const string IdentityChanged = "identity_changed";
    internal const string ExitFenced = "exit_fenced";
    internal const string Existed = "existed";
    internal const string ContractBroken = "contract_broken";
    internal const string ConditionNotMet = "condition_not_met";
    internal const string ConditionUnsupported = "condition_unsupported";
    internal const string Cancelled = "cancelled";

    internal static InstanceWriteResult Applied { get; } = new(InstanceWriteOutcome.Applied);
}
