namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What the recorded state of a group's key move means for the route of its calls.</summary>
internal enum MoveStage
{
    /// <summary>At off: the move does not decide.</summary>
    Off,

    /// <summary>No record: no move ever began, or the record was lost, which this read cannot tell apart.</summary>
    Absent,

    /// <summary>Under way or done, in either direction, or on its way back to off with that write not yet durable.</summary>
    Moving,
}
