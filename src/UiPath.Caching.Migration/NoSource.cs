using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>What the router says and checks of a cache registered with no source.</summary>
internal static class NoSource
{
    public static NotSupportedException ClearRefused(string cacheName) =>
        new($"Cache '{cacheName}' is registered with no source, and the router clears keys only through its source.");

    /// <summary>
    /// A cache of a key move group works without its source only once the group is Done and swept: before that the source gives the layout of the in-place keys
    /// that the move reads and writes, and a reverse move needs it. The library route of such a cache is refused until then, so the router stays in bypass.
    /// </summary>
    public static void RequireDoneAndSwept(IKeyMovePlane plane, string cacheName, string group)
    {
        var rules = plane.LiveRulesFor(group);
        if (rules.Acting is not { } acting)
        {
            throw new InvalidOperationException($"Cache '{cacheName}' is registered with no source, but its group '{group}' has no state in view: the node has not read it yet, could not read it, or the group is off. The start is retried.");
        }

        // A cache the state does not manage keeps the router's own path, which stores its keys through the source.
        if (!rules.IsManaged(cacheName))
        {
            throw new InvalidOperationException($"Cache '{cacheName}' is registered with no source, but the move of its group '{group}' does not manage it, so nothing would store its keys. Register its source.");
        }

        if (acting is { State: KeyMoveStates.Done, Direction: not "rev", Swept: true })
        {
            return;
        }

        throw new InvalidOperationException($"Cache '{cacheName}' is registered with no source, but its group '{group}' is not Done and swept (it is {acting.State}). Keep the source registered until the move is Done and its in-place keys are swept.");
    }
}
