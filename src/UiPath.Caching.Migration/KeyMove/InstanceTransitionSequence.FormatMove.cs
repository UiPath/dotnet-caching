namespace UiPath.Caching.Migration.KeyMove;

internal sealed partial class InstanceTransitionSequence
{
    // The source's control records are the group's in-place format move's, which it leaves behind when done; the lease is checked right before the delete, and the generation is proven in it.
    private async Task ClearFinishedFormatMoveAsync(string group, Episode episode, CancellationToken cancellationToken)
    {
        try
        {
            if (await generations.ReadPairAsync(cancellationToken).ConfigureAwait(false) is not { } pair ||
                await new FinishedFormatMoveReader(views, conns, placement).ReadAsync(group, cancellationToken).ConfigureAwait(false) is not { } finished ||
                await CheckLeaseAsync(episode, cancellationToken).ConfigureAwait(false) is not null)
            {
                return;
            }

            var proof = pair.Src.ControlProof();
            _ = await src.RunManyAsync([.. Keys(RecordSide.Src, group).Select(key => MoveScripts.ClearFinishedControlOp(key, finished.Id, proof).Under(Guard(RecordSide.Src, group, pair.Src)))], wayBack: false).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or TimeoutException or FormatException)
        {
            // The records stay, and the admission that follows refuses on them.
        }
    }
}
