namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What the source's format move state says about a control record identity.</summary>
internal enum FormatMoveCheck
{
    /// <summary>The state is absent, not Done, or under another id.</summary>
    Other,

    /// <summary>Done under the id, but not yet committed, swept or closed.</summary>
    Unfinished,

    Finished,
}
