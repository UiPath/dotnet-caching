namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The generation of a server that shows no replication id: its run id and the id of its mark. Whatever cannot be shown is unknown, never unchanged.</summary>
internal sealed class MarkedGenerationSource(Func<RecordSide, MarkRecord> marks, string node, TimeProvider time) : IGenerationSource
{
    /// <summary>In the place of the mark's id, for a primary of a cluster that holds no key of the move.</summary>
    internal const string NoMark = "m-";

    private const long Never = -1;

    private long _readAt = Never;

    public async Task<ServerGeneration?> ReadAsync(RecordSide side, CancellationToken cancellationToken) =>
        await ReadMarkedAsync(side, null, null, cancellationToken).ConfigureAwait(false);

    /// <summary>The generation of one primary: that of the side for the owner of the mark, and its run id with <see cref="NoMark"/> for another primary of a cluster.</summary>
    public async Task<ServerGeneration?> ReadPrimaryAsync(RecordSide side, IServer server, CancellationToken cancellationToken)
    {
        if (await ReadPrimaryRunIdAsync(server, cancellationToken).ConfigureAwait(false) is not { } runId ||
            await ReadAsync(side, cancellationToken).ConfigureAwait(false) is not { } generation)
        {
            return null;
        }

        // By run id: one server can be listed under two addresses.
        if (generation.RunId == runId)
        {
            return generation;
        }

        return server.ServerType == ServerType.Cluster ? new ServerGeneration(runId, NoMark) : null;
    }

    /// <summary>Writes a one-time receipt for the next script of the group; null unless the side still has the expected generation.</summary>
    public async Task<MarkReceipt?> TakeReceiptAsync(RecordSide side, string group, ServerGeneration expected, CancellationToken cancellationToken)
    {
        var receipt = new MarkReceipt(expected.ReplicationId, $"p:{node}:{group}", MoveScripts.NewNonce());
        return await ReadMarkedAsync(side, receipt.Field, receipt.Token, cancellationToken).ConfigureAwait(false) == expected ? receipt : null;
    }

    /// <summary>Whether a generation was read in the last <paramref name="span"/>.</summary>
    internal bool ReadWithin(TimeSpan span)
    {
        var at = Interlocked.Read(ref _readAt);
        return at != Never && time.GetElapsedTime(at) <= span;
    }

    internal Task<RedisValue> RaisedAtAsync(RecordSide side, CancellationToken cancellationToken) => marks(side).RaisedAtAsync(cancellationToken);

    /// <summary>Raises the mark for the ticker, which is no read of a generation; the stored time of the raise, or null when the bracket failed.</summary>
    internal async Task<RedisValue?> RaiseAsync(RecordSide side, CancellationToken cancellationToken) =>
        (await BracketAsync(marks(side), null, null, cancellationToken).ConfigureAwait(false))?.RaisedAt;

    // The raise between two reads of the connection and the process, all on the owner of the mark: only then did the raise reach the server that the run id names.
    private static async Task<Marked?> BracketAsync(MarkRecord mark, string? field, string? token, CancellationToken cancellationToken)
    {
        try
        {
            if (await mark.OwnerAsync(cancellationToken).ConfigureAwait(false) is not { } owner ||
                await ReadConnectionAsync(owner, cancellationToken).ConfigureAwait(false) is not { } before ||
                await mark.RaiseAsync(before.RunId, field, token, cancellationToken).ConfigureAwait(false) is not { } raise)
            {
                return null;
            }

            var bound = await ReadConnectionAsync(owner, cancellationToken).ConfigureAwait(false) == before &&
                await IsMasterAsync(owner, cancellationToken).ConfigureAwait(false) &&
                Equals((await mark.OwnerAsync(cancellationToken).ConfigureAwait(false))?.EndPoint, owner.EndPoint);
            return bound ? new Marked(new ServerGeneration(before.RunId, raise.Id), raise.RaisedAt) : null;
        }
        catch (Exception ex) when (Unreadable(ex))
        {
            return null;
        }
    }

    private static async Task<string?> ReadPrimaryRunIdAsync(IServer server, CancellationToken cancellationToken)
    {
        try
        {
            var runId = await ReadRunIdAsync(server, cancellationToken).ConfigureAwait(false);
            return runId is not null && await IsMasterAsync(server, cancellationToken).ConfigureAwait(false) ? runId : null;
        }
        catch (Exception ex) when (Unreadable(ex))
        {
            return null;
        }
    }

    private static async Task<Connection?> ReadConnectionAsync(IServer server, CancellationToken cancellationToken)
    {
        var clientId = (long)await SendAsync(server, "CLIENT", "ID", cancellationToken).ConfigureAwait(false);
        return await ReadRunIdAsync(server, cancellationToken).ConfigureAwait(false) is { } runId ? new Connection(clientId, runId) : null;
    }

    private static async Task<string?> ReadRunIdAsync(IServer server, CancellationToken cancellationToken)
    {
        var info = (string?)await SendAsync(server, "INFO", "server", cancellationToken).ConfigureAwait(false);
        return ConnectionProof.InfoField(info, "run_id:") is { Length: > 0 } runId ? runId : null;
    }

    // INFO proves the master role when ROLE is denied, as for the barrier.
    private static async Task<bool> IsMasterAsync(IServer server, CancellationToken cancellationToken)
    {
        try
        {
            return await server.RoleAsync().WaitAsync(cancellationToken).ConfigureAwait(false) is Role.Master;
        }
        catch (RedisServerException ex) when (ServerBarrier.Denies(ex))
        {
            var info = (string?)await SendAsync(server, "INFO", "replication", cancellationToken).ConfigureAwait(false);
            return ConnectionProof.InfoField(info, "role:") == "master";
        }
    }

    private static async Task<RedisResult> SendAsync(IServer server, string command, string argument, CancellationToken cancellationToken)
    {
        var sent = server.ExecuteAsync(command, argument);
        sent.Forget();
        return await sent.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    private static bool Unreadable(Exception ex) => ex is RedisException or RedisCommandException or TimeoutException;

    private async Task<ServerGeneration?> ReadMarkedAsync(RecordSide side, string? field, string? token, CancellationToken cancellationToken)
    {
        var marked = await BracketAsync(marks(side), field, token, cancellationToken).ConfigureAwait(false);
        if (marked is not null)
        {
            Interlocked.Exchange(ref _readAt, time.GetTimestamp());
        }

        return marked?.Generation;
    }

    private readonly record struct Connection(long ClientId, string RunId);

    private readonly record struct Marked(ServerGeneration Generation, RedisValue RaisedAt);
}
