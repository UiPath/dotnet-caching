using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The promotion's optional replica wait: its answer and its failures never stop the unit, since the witness still proves the effect.</summary>
internal sealed class OptionalReplicaWait(Func<RecordSide, RedisKey, CancellationToken, Task> wait) : IReplicaWait
{
    public bool KnownFailing(RecordSide side) => false;

    public long Mark(RecordSide side) => 0;

    public async Task<bool> ConfirmAsync(RecordSide side, RedisKey key, long mark, CancellationToken cancellationToken)
    {
        try
        {
            await wait(side, key, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && cancellationToken.IsCancellationRequested))
        {
            // The optional wait only shortens the window of a loss.
        }

        return true;
    }
}
