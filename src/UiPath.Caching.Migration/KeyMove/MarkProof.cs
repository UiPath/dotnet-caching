using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The proof of a write on a server that shows no replication id: the connection, the process and the id of the mark, read with the write and again after a raise that follows its WAIT.</summary>
internal sealed class MarkProof(IDatabase database, RedisKey mark)
{
    private readonly MarkRecord _record = new(database, mark);

    /// <summary>Sends the reads of the connection right before a write and does not wait for them, so they cost no round trip. The role is asked only where ROLE is denied.</summary>
    public Opened Open(IServer server, bool roleDenied) => new(this, server, Reads.Send(server, roleDenied));

    /// <summary>Whether <see cref="CloseAsync"/> sends everything before it returns; a caller can then send more behind it on the same connection.</summary>
    public Task<bool> CanCloseAsync() => _record.CanRaiseAsync(CancellationToken.None);

    /// <summary>Raises the mark of the write on its server with the run id read before it, then reads the connection again; null when a part did not answer. A server that does not own the mark refuses the raise, and another mark stays as it is.</summary>
    public async Task<Proven?> CloseAsync(IServer server, ConnectionProof sent, bool roleDenied)
    {
        try
        {
            // The first raise of a connection waits until its prefix is known, and a read sent meanwhile would run before the raise.
            if (!await CanCloseAsync().ConfigureAwait(false))
            {
                return null;
            }

            // The reads follow the raise on the same connection, so the server runs them after it.
            var raising = _record.RaiseHeldAsync(server, sent.RunId, sent.ReplicationId, CancellationToken.None);
            var reads = Reads.Send(server, roleDenied);
            return await raising.ConfigureAwait(false) is { } raise ? await reads.ProofAsync(raise.Id).ConfigureAwait(false) : null;
        }
        catch (Exception ex) when (Unreadable(ex))
        {
            return null;
        }
    }

    private static bool Unreadable(Exception ex) => ex is RedisException or RedisCommandException or TimeoutException;

    // The mark shares the slot of the write, so one transaction can hold both.
    private (Task<EndPoint?> RanOn, Task<RedisValue> Id) Queue(ITransaction transaction, RedisKey key)
    {
        var ranOn = transaction.IdentifyEndpointAsync(key, CommandFlags.DemandMaster);
        var id = transaction.HashGetAsync(mark, MarkScripts.IdField, CommandFlags.DemandMaster);
        ranOn.Forget();
        id.Forget();
        return (ranOn, id);
    }

    private async Task<Proven?> OpenedAsync(IServer server, Reads connection, Task<EndPoint?> ranOn, Task<RedisValue> id)
    {
        try
        {
            if (!Equals(await ranOn.ConfigureAwait(false), server.EndPoint) ||
                await connection.ProofAsync((await id.ConfigureAwait(false)).ToString()).ConfigureAwait(false) is not { } proven)
            {
                return null;
            }

            if (proven.Proof.ReplicationId.Length > 0)
            {
                return proven;
            }

            // Without a mark at the write, nothing later can be compared with it. The raise makes one for the next attempt.
            _ = await _record.RaiseAsync(server, proven.Proof.RunId, null, CancellationToken.None).ConfigureAwait(false);
            return null;
        }
        catch (Exception ex) when (Unreadable(ex))
        {
            return null;
        }
    }

    /// <summary>The reads sent before a write.</summary>
    internal sealed class Opened(MarkProof proof, IServer server, Reads connection)
    {
        /// <summary>Queues what shows the server that ran the transaction and the id its mark had then, and returns the read of the proof for after the EXEC.</summary>
        public Func<Task<Proven?>> Queue(ITransaction transaction, RedisKey key)
        {
            var (ranOn, id) = proof.Queue(transaction, key);
            return () => proof.OpenedAsync(server, connection, ranOn, id);
        }
    }

    /// <summary>One read of the connection and the process, sent together.</summary>
    internal sealed record Reads(Task<RedisResult> ClientId, Task<RedisResult> Process, Task<RedisResult>? Role)
    {
        public static Reads Send(IServer server, bool roleDenied) =>
            new(Sent(server, "CLIENT", "ID"), Sent(server, "INFO", "server"), roleDenied ? Sent(server, "INFO", "replication") : null);

        public async Task<Proven?> ProofAsync(string markId)
        {
            var clientId = (long)await ClientId.ConfigureAwait(false);
            var runId = ConnectionProof.InfoField((string?)await Process.ConfigureAwait(false), "run_id:");
            var master = Role is not null && ConnectionProof.InfoField((string?)await Role.ConfigureAwait(false), "role:") == "master";
            return string.IsNullOrEmpty(runId) ? null : new Proven(new ConnectionProof(clientId, runId, markId), master);
        }

        private static Task<RedisResult> Sent(IServer server, string command, string argument)
        {
            var sent = server.ExecuteAsync(command, argument);
            sent.Forget();
            return sent;
        }
    }
}
