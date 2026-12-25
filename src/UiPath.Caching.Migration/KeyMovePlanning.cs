using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The mapping from the rules of a group to the path a cache takes, shared by the string and the hash key move clients.</summary>
internal static class KeyMovePlanning
{
    /// <summary>The path of one cache for a read or a write under the current rules of its group.</summary>
    public static KeyMovePlan PlanFor(IKeyMovePlane plane, string group, string cacheId, bool write) =>
        PlanFor(plane, group, cacheId, write, plane.RulesFor(group));

    public static KeyMovePlan PlanFor(IKeyMovePlane plane, string group, string cacheId, bool write, GroupRules rules)
    {
        if (!rules.Relevant || !rules.IsManaged(cacheId))
        {
            return new KeyMovePlan(KeyMoveMode.Plain, rules);
        }

        return new KeyMovePlan(write ? WriteMode(rules) : ReadMode(plane, group, cacheId, rules), rules);
    }

    /// <summary>The mode of a stage name, or <paramref name="otherwise"/> for any other name.</summary>
    public static KeyMoveMode ModeOf(string state, KeyMoveMode otherwise) => state switch
    {
        KeyMoveStates.Preparing => KeyMoveMode.Preparing,
        KeyMoveStates.Switching => KeyMoveMode.Switching,
        KeyMoveStates.Copying => KeyMoveMode.Copying,
        KeyMoveStates.Copied => KeyMoveMode.Copied,
        KeyMoveStates.Done => KeyMoveMode.Done,
        _ => otherwise,
    };

    /// <summary>True for a read of copying-back under the rules that follow the state: an N hit is promoted to L.</summary>
    public static bool PromotesReverse(KeyMovePlan plan) => MovesBack(plan) && plan.Act is { State: KeyMoveStates.Copying };

    /// <summary>True where N can be moved back to L: in copying-back, and in copied-back for a refresh and for a whole write that must not delete the only copy.</summary>
    public static bool MovesBack(KeyMovePlan plan) =>
        plan.Mode == KeyMoveMode.Union && plan.Rules.Reads == ReadRule.Follow && plan.Act is { State: KeyMoveStates.Copying or KeyMoveStates.Copied, Direction: "rev" };

    /// <summary>True for the write modes of the reverse direction.</summary>
    public static bool IsReverseWrite(KeyMoveMode mode) => mode is KeyMoveMode.ReverseS1 or KeyMoveMode.ReverseS3 or KeyMoveMode.ReverseS4;

    private static KeyMoveMode ReverseModeOf(string state) => state switch
    {
        KeyMoveStates.Preparing => KeyMoveMode.ReverseS1,
        KeyMoveStates.Copying => KeyMoveMode.ReverseS3,
        KeyMoveStates.Copied => KeyMoveMode.ReverseS4,
        _ => KeyMoveMode.Unavailable,
    };

    private static KeyMoveMode WriteMode(GroupRules rules)
    {
        if (rules.Writes != WriteRule.Follow)
        {
            return rules.Writes == WriteRule.WaitThenFailClosed ? KeyMoveMode.Wait : KeyMoveMode.Unavailable;
        }

        return rules.Acting switch
        {
            null or { State: KeyMoveStates.Off } => KeyMoveMode.Plain,
            { Direction: "rev", State: var state } => ReverseModeOf(state),
            { State: var state } => ModeOf(state, KeyMoveMode.Unavailable),
        };
    }

    private static KeyMoveMode ReadMode(IKeyMovePlane plane, string group, string cacheId, GroupRules rules)
    {
        if (rules.Reads == ReadRule.UnionStandardFirst)
        {
            return KeyMoveMode.Union;
        }

        if (rules.Acting is null or { State: KeyMoveStates.Off })
        {
            return KeyMoveMode.Plain;
        }

        var act = rules.Acting;
        if (act.Direction == "rev")
        {
            return KeyMoveMode.Union;
        }

        var mode = ModeOf(act.State, KeyMoveMode.Union);
        if (mode is KeyMoveMode.Preparing or KeyMoveMode.Switching && act.NPop != 0)
        {
            return KeyMoveMode.Union;
        }

        if (mode == KeyMoveMode.Copied)
        {
            return plane.KeepsSourceFallback(group, cacheId) ? KeyMoveMode.Union : KeyMoveMode.Done;
        }

        return mode;
    }
}
