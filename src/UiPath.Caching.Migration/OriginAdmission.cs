namespace UiPath.Caching.Migration;

/// <summary>Takes an origin load from a client that caps them. A load over the cap waits for a slot, and runs without one when none comes free in time.</summary>
internal static class OriginAdmission
{
    public static ValueTask<OriginHold> EnterAsync(object client, RouterCore core, string cache, string group, CancellationToken cancellationToken)
    {
        if (client is not IOriginCap cap)
        {
            return new ValueTask<OriginHold>(default(OriginHold));
        }

        if (!cap.TryEnterOrigin(out var counted))
        {
            return WaitAsync(cap, core, cache, group, cancellationToken);
        }

        return new ValueTask<OriginHold>(new OriginHold(counted ? cap : null));
    }

    private static async ValueTask<OriginHold> WaitAsync(IOriginCap cap, RouterCore core, string cache, string group, CancellationToken cancellationToken)
    {
        if (await cap.WaitOriginAsync(core.SourceTimeout, cancellationToken).ConfigureAwait(false))
        {
            return new OriginHold(cap);
        }

        RouterTelemetry.CountOriginOverCap(cache, group);
        return default;
    }
}
