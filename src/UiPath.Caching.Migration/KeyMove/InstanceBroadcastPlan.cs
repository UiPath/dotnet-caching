namespace UiPath.Caching.Migration.KeyMove;

// Every move state publishes on both instances. A node listens on the destination from forward copying, once every node acknowledged a state
// that publishes on both; only forward done publishes on the destination alone, once every node acknowledged copied and listens there.
/// <summary>Where a node of an instance move group publishes and listens for invalidations in a state.</summary>
internal static class InstanceBroadcastPlan
{
    /// <summary>Whether a node publishes on <paramref name="side"/> in <paramref name="adopted"/>.</summary>
    public static bool Publishes(StateRecord adopted, RecordSide side)
    {
        if (adopted.State == KeyMoveStates.Off)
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
}
