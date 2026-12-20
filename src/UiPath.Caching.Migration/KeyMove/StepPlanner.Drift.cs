namespace UiPath.Caching.Migration.KeyMove;

internal static partial class StepPlanner
{
    private const string LibrarySetChangedWait = "library_set_changed";

    // Compare registered and stored cache sets. In preparing and switching, once fresh adverts agree, the repair adopts the set under a new identity that every node acknowledges
    // before the switch to copying. From copying onward, the set is frozen and outside caches stay unmanaged on every node. Elsewhere, only report drift.
    private static (StepPlan? Plan, IReadOnlyList<StageAlert> Alerts) CacheDrift(StepInput i)
    {
        var state = i.State;
        if (state.State == KeyMoveStates.Off || i.Fresh.Count == 0)
        {
            return (null, []);
        }

        if (LibrarySetDrift(i) is { } changed)
        {
            return changed;
        }

        var expected = state.CacheIds.Order(StringComparer.Ordinal).ToArray();
        var drifting = i.Fresh.Where(a => a.CachesOf(i.Group) is not { } ids || !ids.SequenceEqual(expected, StringComparer.Ordinal)).Select(a => a.Node).ToArray();
        if (drifting.Length == 0)
        {
            return (null, []);
        }

        var alert = new StageAlert("cache_set_drift", string.Join(',', drifting));
        var sets = i.Fresh.Select(a => a.CachesOf(i.Group)).ToArray();
        var agreed = sets[0];
        var rebuildable = state is { State: KeyMoveStates.Preparing or KeyMoveStates.Switching, Direction: "fwd" }
            && agreed is { Count: > 0 }
            && sets.All(s => s is not null && s.SequenceEqual(agreed, StringComparer.Ordinal))
            && agreed.All(IsValidCacheName)
            && (state.State != KeyMoveStates.Switching || !i.Facts.InstanceMove(i.Group) || i.Facts.HasNoOrigin(i.Group, agreed))
            && i.Flag.Lowered is not <= 2;
        return rebuildable
            ? (new StepPlan(StepKind.RebuildCaches, Caches: StateRecord.EncodeCaches(agreed!)), [alert])
            : (null, [alert]);
    }

    // The library caches a node registers must be the set the start approved, kind and prefixes both, which the state keeps from the start. A move an older version began keeps none, so a node with library caches cannot join it. Forward progress waits; the abort stays open.
    private static (StepPlan? Plan, IReadOnlyList<StageAlert> Alerts)? LibrarySetDrift(StepInput i)
    {
        var state = i.State;
        if (state is not { Direction: "fwd", State: KeyMoveStates.Preparing or KeyMoveStates.Switching or KeyMoveStates.Copying or KeyMoveStates.Copied })
        {
            return null;
        }

        var approved = state.Field(StateFields.LibrarySignature);
        var nodes = string.Join(',', i.Fresh.Where(a => a.LibrarySignatureOf(i.Group) != approved).Select(a => a.Node));
        if (nodes.Length == 0)
        {
            return null;
        }

        var alert = new StageAlert("library_set_drift", nodes);
        return i.Flag.Lowered is <= 2
            ? (null, [alert])
            : (StepPlan.Wait(LibrarySetChangedWait, approved.Length == 0 ? $"{nodes}:abort_the_move_and_start_it_again" : nodes), [alert]);
    }

    private static bool IsValidCacheName(string name)
    {
        try
        {
            MoveKeyNames.ValidateName(name, nameof(name));
            return true;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }
}
