namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Writes one transaction on a master over a dedicated connection and proves it on a replica, each attempt on a fresh connection.</summary>
internal sealed class ConfirmedWriter(IStateTopology topology, KeyMoveStateOptions options, TimeProvider time)
{
    /// <summary>The proof of the connection the write was confirmed on; null when it was not confirmed. A write that is not confirmed may still have reached the master.</summary>
    public async Task<ConnectionProof?> WriteAsync(MasterLayout master, RedisKey key, bool control, Action<ITransaction> write, CancellationToken cancellationToken)
    {
        for (var attempt = 0; attempt < options.BarrierRetries; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                await using var channel = await topology.OpenAsync(master.Endpoint, cancellationToken).ConfigureAwait(false);
                var connection = control ? channel.ControlDatabase : channel.StateDatabase;
                var barrier = new ServerBarrier(connection, key, time, replicaFree: master.ConfiguredReplicas == 0)
                {
                    Retries = 0,
                    Timeout = options.BarrierWait,
                };
                var outcome = await barrier.WriteAndWaitAsync(write, wayBack: false).ConfigureAwait(false);
                if (outcome is BarrierOutcome.Confirmed or BarrierOutcome.NoReplica
                    && barrier.LastProof is { } proof)
                {
                    return proof;
                }

                if (barrier.LastError is not null)
                {
                    return null;
                }
            }
            catch (Exception ex) when (ex is RedisException or TimeoutException)
            {
                // Retry using a fresh dedicated connection.
            }
        }

        return null;
    }
}
