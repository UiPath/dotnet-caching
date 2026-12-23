namespace UiPath.Caching.Migration.KeyMove;

// Every move state but two publishes on both instances. A node listens on the destination from forward copying, once every node acknowledged a state
// that publishes on both; forward done publishes on the destination alone, once every node acknowledged copied and listens there. The way back at
// copied publishes on the source alone: every node acknowledged returning before copying-back began, so every node listens on the source, and only
// off follows. The destination's streams then stop growing, so the retire of the way back can find them drained under a steady write load.
/// <summary>Where a node of an instance move group publishes and listens for invalidations in a state.</summary>
internal static class InstanceBroadcastPlan
{
    /// <summary>Whether a node publishes on <paramref name="side"/> in <paramref name="adopted"/>.</summary>
    public static bool Publishes(StateRecord adopted, RecordSide side)
    {
        if (adopted.State == KeyMoveStates.Off || WayBackCopied(adopted))
        {
            return side == RecordSide.Src;
        }

        return side == RecordSide.Dst || !ForwardDone(adopted);
    }

    /// <summary>The side whose invalidations a node takes in <paramref name="adopted"/>.</summary>
    public static RecordSide Listens(StateRecord adopted) => Listens(adopted.State, adopted.Direction);

    /// <summary>The side whose invalidations a node takes under the identity it acknowledges.</summary>
    public static RecordSide Listens(ActedState acting) => Listens(acting.State, acting.Direction);

    private static RecordSide Listens(string state, string direction) =>
        direction != MoverPasses.Reverse && state is KeyMoveStates.Copying or KeyMoveStates.Copied or KeyMoveStates.Done ? RecordSide.Dst : RecordSide.Src;

    private static bool ForwardDone(StateRecord adopted) => adopted.State == KeyMoveStates.Done && adopted.Direction != MoverPasses.Reverse;

    // The state where the way back retires the destination's streams; it leads only to off.
    private static bool WayBackCopied(StateRecord adopted) => adopted.State == KeyMoveStates.Copied && adopted.Direction == MoverPasses.Reverse;
}
