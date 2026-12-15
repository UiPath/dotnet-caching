namespace UiPath.Caching.Migration.KeyMove;

internal enum StepKind
{
    /// <summary>Nothing to do this step, besides the side effects of the plan.</summary>
    None,

    RunDryRun,

    Transit,

    /// <summary>The repair toward the last committed state; when it is refused because the commit began, the transition is completed instead.</summary>
    Abandon,

    Resume,

    ColdStart,

    /// <summary>The repair in preparing or switching for the cache set every fresh node advertises, which differs from the stored one.</summary>
    RebuildCaches,

    /// <summary>Deletes the sets an approved discard covers on the side a step leaves behind.</summary>
    DiscardSets,

    /// <summary>Deletes the destination keys a reverse exit left behind, after Off.</summary>
    SweepDestination,
}
