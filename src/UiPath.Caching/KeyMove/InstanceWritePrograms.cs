namespace UiPath.Caching.KeyMove;

/// <summary>Chooses the writer program of a state.</summary>
internal static class InstanceWritePrograms
{
    /// <summary>The program a write runs under an adopted state: Closed covers a no-origin write or delete in forward switching and in reverse preparing.</summary>
    internal static InstanceWriteProgram Of(StateRecord adopted, bool noOrigin, bool delete)
    {
        if (adopted.State == KeyMoveStates.Off)
        {
            return InstanceWriteProgram.PlainSource;
        }

        return adopted.Direction == MoverPasses.Reverse ? Reverse(adopted, noOrigin, delete) : Forward(adopted, noOrigin, delete);
    }

    /// <summary>Whether the move runs in the state: every state but off and done, where the cache lives on one side.</summary>
    internal static bool Moving(StateRecord adopted) =>
        adopted.State != KeyMoveStates.Off && (adopted.Direction == MoverPasses.Reverse || adopted.State != KeyMoveStates.Done);

    /// <summary>The side that holds the cache while no move runs: the source before the move starts, the destination once it is done; null while the move runs.</summary>
    internal static RecordSide? PlainSide(StateRecord adopted)
    {
        if (Moving(adopted))
        {
            return null;
        }

        return adopted.State == KeyMoveStates.Off ? RecordSide.Src : RecordSide.Dst;
    }

    /// <summary>Whether the program sends a command to the source.</summary>
    internal static bool TouchesSource(InstanceWriteProgram program) => program is not (InstanceWriteProgram.Closed or InstanceWriteProgram.PlainTarget);

    private static InstanceWriteProgram Reverse(StateRecord adopted, bool noOrigin, bool delete)
    {
        if (adopted.State != KeyMoveStates.Preparing)
        {
            return noOrigin && !delete ? InstanceWriteProgram.MarkedSource : InstanceWriteProgram.TargetThenSource;
        }

        return noOrigin ? InstanceWriteProgram.Closed : InstanceWriteProgram.Returning;
    }

    private static InstanceWriteProgram Forward(StateRecord adopted, bool noOrigin, bool delete) => adopted.State switch
    {
        KeyMoveStates.Preparing => InstanceWriteProgram.CheckedSource,
        KeyMoveStates.Switching => noOrigin ? InstanceWriteProgram.Closed : InstanceWriteProgram.CheckedSource,
        KeyMoveStates.Copying or KeyMoveStates.Copied => noOrigin && !delete ? InstanceWriteProgram.MarkedTarget : InstanceWriteProgram.SourceThenTarget,
        KeyMoveStates.Done => adopted.Swept == adopted.Id ? InstanceWriteProgram.PlainTarget : InstanceWriteProgram.SweptTarget,
        _ => InstanceWriteProgram.Closed,
    };
}
