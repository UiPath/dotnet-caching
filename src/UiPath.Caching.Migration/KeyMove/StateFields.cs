namespace UiPath.Caching.Migration.KeyMove;

internal static class StateFields
{
    public const string OffPredecessorProof = "wr:off-prior";

    public const string FreshInstance = "wr:fresh";
    public const string BootstrapEnrollment = "wr:enrollment";
    public const string BootstrapGenerations = "en:gen";
    public const string RecoveryAdmissionId = "wr:admitted-id";
    public const string RecoveryAdmission = "wr:admitted";
    public const string RecoverySourceAdmission = "wr:admitted-src";
    public const string RecoveryDestinationAdmission = "wr:admitted-dst";
    public const string RecoveryControlReceipt = "wr:admitted-control";
    public const string WitnessQuarantine = "wr:quarantine";
    public const string WitnessQuarantineRelease = "wr:quarantine-release";
    public const string ForceInitIdentity = "forceInitId";
    public const string ForceInitOperator = "forceInitBy";
    public const string ForceInitReason = "forceInitReason";
    public const string ForceInitAt = "forceInitAt";

    /// <summary>The identity an operator's rebuild gave the state; the operator, the reason and the time of that rebuild stand beside it.</summary>
    public const string RebuildIdentity = "rebuildId";
    public const string RebuildOperator = "rebuildBy";
    public const string RebuildReason = "rebuildReason";
    public const string RebuildAt = "rebuildAt";

    public const string RecoveryHoldIdentity = "wr:recovery";

    public const string State = "st";
    public const string Direction = "dir";
    public const string Ep = "ep";
    public const string Id = "id";
    public const string Durable = "dur";
    public const string NPop = "nPop";

    /// <summary>The <c>nPop</c> a control record holds (the state hash calls it <see cref="NPop"/>).</summary>
    public const string RecordNPop = "np";

    public const string Prev = "prev";

    /// <summary>The stage a control record held before its last transition.</summary>
    public const string RecordPreviousState = "pst";
    public const string MoveId = "moveId";
    public const string Caches = "caches";
    public const string CacheSet = "cs";
    public const string AllAck = "allAck";
    public const string Swept = "lswept";
    public const string DestinationSweepPending = "swn";
    public const string Claim = "ct";
    public const string PendToken = "pt";
    public const string PendUncertain = "ptu";
    public const string Release = "rel";
    public const string Updated = "upd";
    public const string Move = "mv";
    public const string CommitBegun = "cmt";
    public const string ExitSettle = "xs";
    public const string ExitSettleKept = "xs:k";
    public const string ExitSettleGeneration = "xs:g";
    public const string ExitSettleSource = "xs:sr";
    public const string ExitSettleDestination = "xs:dr";
    public const string ExitSettleConfirmed = "xs:c";
    public const string GatedTransit = "gatedTransit";
    public const string HoldOp = "hold:op";
    public const string HoldAuto = "hold:auto";

    /// <summary>The last generation of each side the leader's pause saw in this move, as <c>moveId|runId|replid</c>, so a new leader compares with it.</summary>
    public const string PauseSrcGeneration = "pause:gen:src";
    public const string PauseDstGeneration = "pause:gen:dst";
    public const string ContractHoldPrefix = "contract_broken:";
    public const string ContractPendingPrefix = "pending:contract:";
    public const string ContractRevision = "contract:revision";
    public const string ResiduePrefix = "res:";
    public const string ApprovalPrefix = "appr:";
    public const string ForceReverseGates = "forcedReverseGates";
    public const string StandardTolerated = "standardTolerated";

    /// <summary>The identity an alert in <see cref="StandardTolerated"/> was stored under and the identity a reassert of that same state gave it, as <c>stored:current</c>. The alert itself is never written again, so one the leader has raised and removed stays removed.</summary>
    public const string StandardToleratedAs = "standardToleratedAs";

    /// <summary>What a start that accepted standard keys allows its purge, as <c>keys:requireExpiry</c>; a start that accepted none removes it and sets <see cref="StandardNoCount"/>. It stays for the whole move, so every leader purges by it.</summary>
    public const string StandardRules = "standardRules";

    /// <summary>Set by a start that accepted no standard key, whose purge holds to no count. It is a field of its own so that a leader of an earlier build, which reads only <see cref="StandardRules"/>, purges for such a start as it always did.</summary>
    public const string StandardNoCount = "standardNoCount";

    /// <summary>The standard keys the purges of the current start have reserved to delete; each start removes it.</summary>
    public const string StandardPurged = "standardPurged";

    /// <summary>The reservation that last wrote <see cref="StandardPurged"/>; each start removes it. A purge changes the count only while the state holds the reservation it read or made.</summary>
    public const string StandardReserve = "standardReserve";

    /// <summary>The replica modes a start approved, as <c>id:source:destination</c>; up to the commit marker a leader that opens its claim raises a side approved as <c>confirmed</c> back to it.</summary>
    public const string ApprovedReplicaModes = "approvedReplicaModes";

    /// <summary>The failover evidence of the move, written by its start: <see cref="SimpleEvidence"/>, or no field for the strong one. The leader removes it when the move is over.</summary>
    public const string FailoverEvidence = "fe";
    public const string SimpleEvidence = "s";

    public const string CopiedAt = "drainedAt";
    public const string DoneAt = "closedAt";
    public const string DryRun = "dry";
    public const string ColdStart = "cold";
    public const string CanaryAt = "canaryAt";
    public const string ResidueId = "resId";
    public const string T3At = "s3AckAt";

    /// <summary>The identity of a way back at copied whose leader found every advertised node able to hear the source alone; only under it do the nodes stop publishing on the destination.</summary>
    public const string WayBackSourceOnly = "wbSrcOnly";

    /// <summary>Why the leader's last step took no step: its wait and hold reasons, one per line, each as <c>code:detail</c>; absent once a step is taken.</summary>
    public const string Blocked = "blocked";

    /// <summary>When the leader first saw the reasons in <see cref="Blocked"/>, in Unix milliseconds.</summary>
    public const string BlockedAt = "blockedAt";
    public const string Fg = "fg";
    public const string Rg = "rg";
    public const string PrevFg = "pfg";
    public const string PrevRg = "prg";

    /// <summary>The identity that the last recovery of the state gave it. No transition removes it: a recovery can go back to a stage whose writes store in-place values, and it keeps the generation.</summary>
    public const string RecoveredAs = "recId";
}
