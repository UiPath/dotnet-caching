namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    public async Task<bool> SweepDestinationAsync(string group, string id, Func<CancellationToken, Task> purge, LeaseFence? fence, Func<bool> holdsLease, CancellationToken cancellationToken)
    {
        if (await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is not { } before)
        {
            return false;
        }

        await purge(cancellationToken).ConfigureAwait(false);

        // The move's records go before the field, so a start the field holds back finds none. A destination failover during either may bring deleted keys back, so the sweep runs again.
        var witness = placement.Witnesses(generations, time);
        return await witness.CompleteAsync(group, id, holdsLease, cancellationToken).ConfigureAwait(false) &&
            await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is { } after && after.Dst == before.Dst &&
            await witness.ClearDestinationSweepAsync(group, id, fence).ConfigureAwait(false);
    }
}
