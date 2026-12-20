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

    public const string RecoveryHoldIdentity = "wr:recovery";

    /// <summary>The exact physical keys the start admitted as allowed to stay on the source, as <c>v1:</c> and sorted hex keys; the mover, the sweeps and the canary read them from here, never from a node's settings.</summary>
    public const string AllowedKeysSource = "ak:src";

    /// <summary>The same for the destination.</summary>
    public const string AllowedKeysDestination = "ak:dst";

    /// <summary>The signature of the group's library caches the start approved, written once with the start and never rewritten; absent for a move with no library caches and for a move an older version began.</summary>
    public const string LibrarySignature = "ls:sig";

    public const string State = "st";
    public const string Direction = "dir";
    public const string Ep = "ep";
    public const string Id = "id";
    public const string Durable = "dur";
    public const string NPop = "nPop";

    /// <summary>The <c>nPop</c> a control record holds (the state hash calls it <see cref="NPop"/>).</summary>
    public const string RecordNPop = "np";

    public const string Prev = "prev";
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
    public const string CopiedAt = "drainedAt";
    public const string DoneAt = "closedAt";
    public const string DryRun = "dry";
    public const string ColdStart = "cold";
    public const string CanaryAt = "canaryAt";
    public const string ResidueId = "resId";
    public const string T3At = "s3AckAt";

    /// <summary>Why the leader's last step took no step: its wait and hold reasons, one per line, each as <c>code:detail</c>; absent once a step is taken.</summary>
    public const string Blocked = "blocked";

    /// <summary>When the leader first saw the reasons in <see cref="Blocked"/>, in Unix milliseconds.</summary>
    public const string BlockedAt = "blockedAt";
    public const string Fg = "fg";
    public const string Rg = "rg";
    public const string PrevFg = "pfg";
    public const string PrevRg = "prg";
}
