using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Writes one transaction on a master over a dedicated connection and proves it on a replica, each attempt on a fresh connection.</summary>
internal sealed class ConfirmedWriter(IStateTopology topology, KeyMoveStateOptions options, TimeProvider time, Func<Task<ReplicaRule>>? rule = null, RedisKey? mark = null)
{
    /// <summary>The proof of the connection the write was confirmed on; null when it was not confirmed. A write that is not confirmed may still have reached the master.
    /// With <paramref name="everyReplica"/> the write is proved on every replica the master reports, and on no fewer than it is set up with: one replica is not enough for a write that no replica may come back without.</summary>
    public async Task<ConnectionProof?> WriteAsync(MasterLayout master, RedisKey key, bool control, Action<ITransaction> write, CancellationToken cancellationToken, bool everyReplica = false)
    {
        for (var attempt = 0; attempt < options.BarrierRetries; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                var (done, proof) = await AttemptAsync(master, key, control, write, everyReplica, cancellationToken).ConfigureAwait(false);
                if (done)
                {
                    return proof;
                }
            }
            catch (Exception ex) when (ex is RedisException or TimeoutException)
            {
                // Retry using a fresh dedicated connection.
            }
        }

        return null;
    }

    // The replicas the master reports now, each of which must hold the write; null when it reports fewer than it is set up with, as one that is away may come back without the write and be promoted.
    private static async Task<PromotionNodeList?> ReplicasAsync(IDatabase connection, MasterLayout master) =>
        await connection.Multiplexer.GetServer(master.Endpoint).RoleAsync(CommandFlags.DemandMaster).ConfigureAwait(false) is Role.Master role && role.Replicas.Count >= master.ConfiguredReplicas
            ? new PromotionNodeList([.. role.Replicas.Select(replica => new DnsEndPoint(replica.Ip, replica.Port))])
            : null;

    private ServerBarrier Barrier(IDatabase connection, RedisKey key, MasterLayout master) => rule is null
        ? new(connection, key, time, replicaFree: master.ConfiguredReplicas == 0, mark) { Retries = 0, Timeout = options.BarrierWait }
        : new(connection, key, time, rule, mark) { Retries = 0, Timeout = options.BarrierWait };

    // One attempt on a fresh connection: done with the proof when the write was confirmed, done without one when the server answered with an error, and not done when another attempt may confirm it.
    private async Task<(bool Done, ConnectionProof? Proof)> AttemptAsync(MasterLayout master, RedisKey key, bool control, Action<ITransaction> write, bool everyReplica, CancellationToken cancellationToken)
    {
        await using var channel = await topology.OpenAsync(master.Endpoint, cancellationToken).ConfigureAwait(false);
        var connection = control ? channel.ControlDatabase : channel.StateDatabase;
        var barrier = Barrier(connection, key, master);
        var replicas = everyReplica ? await ReplicasAsync(connection, master).ConfigureAwait(false) : null;
        if (everyReplica && replicas is null)
        {
            return (false, null);
        }

        var outcome = await barrier.WriteAndWaitAsync(write, wayBack: false, replicas).ConfigureAwait(false);
        if (outcome is BarrierOutcome.Confirmed or BarrierOutcome.NoReplica
            && barrier.LastProof is { } proof)
        {
            return (true, proof);
        }

        return (barrier.LastError is not null, null);
    }
}
