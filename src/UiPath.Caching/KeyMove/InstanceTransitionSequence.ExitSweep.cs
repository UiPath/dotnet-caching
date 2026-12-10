namespace UiPath.Caching.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    public async Task<bool> SweepDestinationAsync(string group, string id, Func<CancellationToken, Task> purge, LeaseFence? fence, CancellationToken cancellationToken)
    {
        if (await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is not { } before)
        {
            return false;
        }

        await purge(cancellationToken).ConfigureAwait(false);

        // A destination failover during the purge may bring deleted keys back, so the sweep runs again.
        return await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is { } after && after.Dst == before.Dst &&
            await placement.Witnesses(generations, time).ClearDestinationSweepAsync(group, id, fence).ConfigureAwait(false);
    }
}
