namespace UiPath.Caching.Migration.KeyMove;

internal enum RecoveryOutcome
{
    Done,

    StateExists,

    /// <summary>No fresh node advertises an identity: <c>listed_group_unrecoverable</c>, and only <c>Reassert</c> helps.</summary>
    NoPeers,

    PeersDisagree,

    /// <summary>The state changed while the evidence was collected, or is newer than the records: nothing is written over it.</summary>
    StateChanged,

    RecordsDisagree,

    /// <summary>preparing to done with no surviving record: the managed set is unknown, so the operator must name it.</summary>
    NeedsReassert,

    RecordsDisagreeOnDirection,

    /// <summary>No control record exists and the operator named no state or no caches.</summary>
    NoRecords,

    Quarantined,

    /// <summary>The stored state is durable and the newest: a rebuild writes nothing.</summary>
    NotNeeded,

    /// <summary>An operator's rebuild is stored and not durable yet: the leader finishes it.</summary>
    RebuildPending,

    /// <summary>An operator's rebuild is stored and durable, and its replica wait is repeated before the answer.</summary>
    RebuildStored,
}
