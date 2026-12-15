using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The helping cleanup of a live supersession marker: the delete, fenced by the marker's own binding, of the superseded in-place copy, then the removal of the exact marker. It publishes nothing.</summary>
internal sealed class SupersessionHelper(Func<KeyMoveData?> data, Func<string, string> inPlaceKey, Func<string, string> standardKey, string group, string cacheId, Func<KeyMoveData?>? sourceData = null) : ISupersessionHandler
{
    public async Task<SupersessionAction> OnSupersededAsync(SupersededKey context, CancellationToken cancellationToken)
    {
        if (data() is not { } target || (sourceData is null ? target : sourceData()) is not { } source)
        {
            return SupersessionAction.Skip;
        }

        var l = inPlaceKey(context.Key);
        var n = standardKey(context.Key);
        long deleted;
        try
        {
            deleted = await source.Scripts.SourceDeleteGuardedAsync(l, source.Names.ControlFor(group, l), context.Identity, MarkerBinding.BindingOf(context.Marker.ToString())).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && ex is not OutOfMemoryException)
        {
            return SupersessionAction.Skip;
        }

        if (deleted is MoveScripts.IdentityMismatch or MoveScripts.BindingEnded)
        {
            return SupersessionAction.Rerun;
        }

        RouterTelemetry.CountMarker(RouterTelemetry.KeyMoveSupersededHelped, cacheId, group);
        try
        {
            _ = await target.Scripts.UnmarkAsync(target.Names.ControlFor(group, n), source.Names.MarkerField(l), context.Marker.ToString()).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && ex is not OutOfMemoryException)
        {
            // L is gone, so a marker that stays is an orphan: the next write or delete of the key, or a sweep, removes it.
            _ = ex;
        }

        return SupersessionAction.Retry;
    }
}
