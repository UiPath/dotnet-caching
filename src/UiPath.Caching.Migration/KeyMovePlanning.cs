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

    /// <summary>The run of a move in which no write stores an in-place value any more, or the identity of the stage where the state names no run; null where such a write may still land. Two calls that give the same answer had no such write between them.</summary>
    public static string? QuietRun(GroupRules rules, string cacheId)
    {
        if (!rules.Relevant || !rules.IsManaged(cacheId))
        {
            return null;
        }

        return rules.Acting switch
        {
            { Direction: "fwd", State: KeyMoveStates.Copying or KeyMoveStates.Copied or KeyMoveStates.Done } act => act.Run ?? act.Id,
            { Direction: "rev", State: KeyMoveStates.Preparing } act => act.Run ?? act.Id,
            _ => null,
        };
    }

    /// <summary>True in done once the sweep has deleted every in-place key.</summary>
    public static bool RunsOnStandardCopy(KeyMovePlan plan) => plan.Mode == KeyMoveMode.Done && plan.Act is { Swept: true };

    /// <summary>True for a write that lands on the standard key while an in-place key may still be behind it.</summary>
    public static bool LandsBesideSource(KeyMovePlan plan) =>
        plan.Mode is KeyMoveMode.Copying or KeyMoveMode.Copied or KeyMoveMode.ReverseS1 || (plan.Mode == KeyMoveMode.Done && !RunsOnStandardCopy(plan));

    /// <summary>True for a fill that may land beside an in-place value written after its read: that read, made at <paramref name="readIn"/>, was not in the run the fill lands in, or nobody knows.</summary>
    public static bool MayHideSource(KeyMovePlan plan, string? readIn, string cacheId) =>
        LandsBesideSource(plan) && (readIn is null || readIn != QuietRun(plan.Rules, cacheId));

    /// <summary>True when a read under these rules that passed over the standard key goes on to the in-place one: where it reads both, and in copying where there is no standard key.</summary>
    public static bool ReadsOnToSource(IKeyMovePlane plane, string group, string cacheId, GroupRules rules, bool standardExists) => ReadMode(plane, group, cacheId, rules) switch
    {
        KeyMoveMode.Union => true,
        KeyMoveMode.Copying => !standardExists,
        _ => false,
    };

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
