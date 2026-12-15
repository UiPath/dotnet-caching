namespace UiPath.Caching.Migration.KeyMove;

internal enum TransitionOutcome
{
    Completed,

    /// <summary>The stored state is no longer the one the transition was built on, or another identity replaced it: nothing more to do for this one.</summary>
    StateChanged,

    /// <summary>A control record holds the same <c>ep</c> under another id, or a higher <c>ep</c>: raised as <c>identity_conflict</c>.</summary>
    IdentityConflict,

    /// <summary>A barrier did not confirm before the commit: the transition waits at <c>dur=0</c> and the leader retries.</summary>
    BarrierStuck,

    /// <summary>A CTLCOMMIT was refused or a slot could not be committed after the retries; the transition stays committed-in-part and is resumed.</summary>
    CommitIncomplete,

    /// <summary>A CTLCOMMIT batch may have applied in part and a slot is not committed: nothing is sent again in this call, the driver reports it and a resume decides.</summary>
    CommitUncertain,

    /// <summary>The abandon was asked for a transition that is past the commit, that a node acknowledged, or that does not exist.</summary>
    AbandonRefused,

    LeaseLost,

    /// <summary>Both controls were fenced and the quarantine state stays unpublished.</summary>
    WitnessRepairQuarantined,

    /// <summary>The exit is published over both fences and its settle is open; only a confirmed settle lets it enter, commit or become durable.</summary>
    ExitSettling,

    /// <summary>A failure after the first exit fence and before the TRANSIT landed, after one retry; nothing is committed and the leader lifted both fences.</summary>
    ExitNotPublished,
}
