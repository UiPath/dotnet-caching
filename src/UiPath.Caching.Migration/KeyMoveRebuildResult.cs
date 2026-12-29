namespace UiPath.Caching.Migration;

/// <summary>How the rebuild of a lost state record ended.</summary>
public enum KeyMoveRebuildResult
{
    /// <summary>The rebuilt state was written, or may have been, and the command did not see it end: it is not durable yet, an answer of Redis was lost, or a failover took the state again. The node that leads the group finishes one that is still there; send the command again to read how it ended.</summary>
    Unknown,

    /// <summary>The state was rebuilt from the control records and the group is held until <see cref="IKeyMoveOperations.ResumeAsync"/>. With a <c>wait_skipped</c> alert no replica confirmed the state: a failover can still lose it, and the <c>state_missing</c> alert then comes back.</summary>
    Rebuilt,

    /// <summary>The stored state is durable and no control record is newer, so nothing was changed. A rebuild that already ended answers this too, once its last write and the replica wait are repeated; a <c>wait_skipped</c> alert then means that no replica confirmed the state.</summary>
    NotNeeded,

    /// <summary>Neither the state nor a control record survives, so nothing says at which stage the group was.</summary>
    NoRecords,

    /// <summary>Another node leads the group, or a step of the group runs on this node: send the command again, on each node in turn, since only the node that leads the group runs it.</summary>
    LeaseBusy,

    /// <summary>What survives does not allow a rebuild, or Redis did not answer, and nothing was written; a <c>rebuild_refused</c> alert names the reason.</summary>
    Refused,
}
