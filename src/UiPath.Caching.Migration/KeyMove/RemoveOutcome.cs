namespace UiPath.Caching.Migration.KeyMove;

internal enum RemoveOutcome
{
    Removed,
    NoState,

    /// <summary>The group is mid-transition, in preparing to copied, in done before <c>lswept</c>, or the purge of an abandon is not finished.</summary>
    NotApplicable,

    /// <summary>The group holds a move claim and no way to drop it was given.</summary>
    ClaimHeld,

    ClaimDropFailed,

    /// <summary>A control record of a newer identity than the state's survives; the state is kept so the command can be repeated.</summary>
    RecordsRemain,

    /// <summary>A done group whose set cache still keys its sets on the old side, where a node without the group would read and write them.</summary>
    SetCachesOnOldKeys,

    /// <summary>The state moved, or the lease was lost, while the command ran.</summary>
    Refused,
}
