namespace UiPath.Caching.Migration.KeyMove;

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

    /// <summary>The side a generated value goes to in a state whose reads compare two copies, which is where the state's writes put a value; null in every other state.</summary>
    internal static RecordSide? FillSide(StateRecord adopted)
    {
        if (adopted.State == KeyMoveStates.Off)
        {
            return null;
        }

        if (adopted.Direction == MoverPasses.Reverse)
        {
            return adopted.State == KeyMoveStates.Preparing ? RecordSide.Dst : RecordSide.Src;
        }

        return adopted.State is KeyMoveStates.Copying or KeyMoveStates.Copied ? RecordSide.Dst : null;
    }

    /// <summary>Whether the program writes both copies, with a witness after each effect.</summary>
    internal static bool Witnessed(InstanceWriteProgram program) => program is InstanceWriteProgram.SourceThenTarget or InstanceWriteProgram.TargetThenSource
        or InstanceWriteProgram.MarkedTarget or InstanceWriteProgram.MarkedSource or InstanceWriteProgram.Returning;

    /// <summary>The sides whose replica wait the program needs for a durable cache: none while the cache lives on one server.</summary>
    internal static (bool Src, bool Dst) WaitSides(InstanceWriteProgram program) => program switch
    {
        InstanceWriteProgram.Closed or InstanceWriteProgram.PlainSource or InstanceWriteProgram.PlainTarget => (false, false),
        InstanceWriteProgram.CheckedSource => (true, false),
        _ => (true, true),
    };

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
