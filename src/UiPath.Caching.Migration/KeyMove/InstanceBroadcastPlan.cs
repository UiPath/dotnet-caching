namespace UiPath.Caching.Migration.KeyMove;

// Every move state but two publishes on both instances. Forward done publishes on the destination alone, once every node acknowledged copied; the way
// back at copied publishes on the source alone once its leader stamped it, so the destination's streams stop growing and its retire can find them
// drained under a steady write load. A node takes the source before forward copying, both instances in forward copying and copied, the destination
// in forward done, and the source on the way back. Taking both in forward copying and copied keeps a node that fell behind there, which a turn back
// may leave out of its acknowledgements, on a side the way back at copied still publishes on; an extra eviction costs a local miss, never a stale
// value.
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

    /// <summary>The sides whose invalidations a node takes in <paramref name="adopted"/>.</summary>
    public static ListenSides Listens(StateRecord adopted) => Listens(adopted.State, adopted.Direction);

    /// <summary>The sides whose invalidations a node takes under the identity it acknowledges.</summary>
    public static ListenSides Listens(ActedState acting) => Listens(acting.State, acting.Direction);

    /// <summary>Whether <paramref name="sides"/> takes the invalidations of <paramref name="side"/>.</summary>
    public static bool Takes(ListenSides sides, RecordSide side) => (sides & Of(side)) != 0;

    /// <summary>Whether a node in <paramref name="publisher"/> publishes on a side that <paramref name="sides"/> takes.</summary>
    public static bool Reaches(StateRecord publisher, ListenSides sides) =>
        (Takes(sides, RecordSide.Src) && Publishes(publisher, RecordSide.Src)) || (Takes(sides, RecordSide.Dst) && Publishes(publisher, RecordSide.Dst));

    private static ListenSides Of(RecordSide side) => side == RecordSide.Src ? ListenSides.Src : ListenSides.Dst;

    private static ListenSides Listens(string state, string direction) => (state, direction == MoverPasses.Reverse) switch
    {
        (_, true) => ListenSides.Src,
        (KeyMoveStates.Copying or KeyMoveStates.Copied, false) => ListenSides.Both,
        (KeyMoveStates.Done, false) => ListenSides.Dst,
        _ => ListenSides.Src,
    };

    private static bool ForwardDone(StateRecord adopted) => adopted.State == KeyMoveStates.Done && adopted.Direction != MoverPasses.Reverse;

    // The state where the way back retires the destination's streams; it leads only to off. The destination is left only once the leader stamped the
    // identity, having found that every advertised node takes the source there: a node of an older build left behind in forward copying or copied
    // takes the destination alone, so until it acknowledges the way back or leaves the node list the nodes publish on both, as before.
    private static bool WayBackCopied(StateRecord adopted) =>
        adopted.State == KeyMoveStates.Copied && adopted.Direction == MoverPasses.Reverse && adopted.Field(StateFields.WayBackSourceOnly) == adopted.Id;
}
