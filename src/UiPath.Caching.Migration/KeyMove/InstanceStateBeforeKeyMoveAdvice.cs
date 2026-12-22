namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The text of <see cref="KeyMoveGateIds.InstanceStateBeforeKeyMove"/>: what is stale and where the operator finds the clean-up.</summary>
internal static class InstanceStateBeforeKeyMoveAdvice
{
    public static string Describe(string group, StateRecord stale, long keyMoveEp, string keyMoveId) =>
        $"Group {group}: the destination holds an instance state (ep {stale.Ep}, id {stale.Id}) that may predate the finished key move of the group (ep {keyMoveEp}, id {keyMoveId}), so writes stay closed. Follow docs/how-to/key-move.md to verify and clean up.";
}