namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The generation of a server that shows no replication id: its run id and the id of its mark. Whatever cannot be shown is unknown, never unchanged.</summary>
internal sealed class MarkedGenerationSource(Func<RecordSide, MarkRecord> marks, string node, TimeProvider time) : IGenerationSource
{
    /// <summary>In the place of the mark's id, for a primary of a cluster that holds no key of the move.</summary>
    internal const string NoMark = "m-";

    private const long Never = -1;

    // One field for each node, so its checks run one after the other.
    private readonly SemaphoreSlim _checking = new(1, 1);

    private long _readAt = Never;

    public async Task<ServerGeneration?> ReadAsync(RecordSide side, CancellationToken cancellationToken) =>
        await ReadMarkedAsync(side, null, cancellationToken).ConfigureAwait(false);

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

    /// <summary>Whether the server behind a connection of a caller is the primary with the mark of <paramref name="generation"/>. After a failover that connection can still be on the old primary while the one of the mark is on the new.</summary>
    public async Task<bool> IsOnAsync(RecordSide side, IServer server, ServerGeneration generation, CancellationToken cancellationToken)
    {
        try
        {
            return await marks(side).IdOnAsync(server, cancellationToken).ConfigureAwait(false) == generation.ReplicationId &&
                await IsMasterAsync(server, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (Unreadable(ex))
        {
            return false;
        }
    }

    /// <summary>Whether the server behind a connection of a caller is the process with <paramref name="runId"/>, which a connection of the move read. The move raises the mark now with a new token, and the caller's server has that token. It was a primary before and after, so it did not get the token by replication.</summary>
    public async Task<bool> IsProcessAsync(RecordSide side, IServer server, string runId, CancellationToken cancellationToken)
    {
        await _checking.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var receipt = new MarkReceipt(string.Empty, $"s:{node}", MoveScripts.NewNonce());
            return await IsMasterAsync(server, cancellationToken).ConfigureAwait(false) &&
                (await RaiseAsync(side, receipt, cancellationToken).ConfigureAwait(false))?.RunId == runId &&
                await marks(side).HasOnAsync(server, receipt, cancellationToken).ConfigureAwait(false) &&
                await IsMasterAsync(server, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (Unreadable(ex))
        {
            return false;
        }
        finally
        {
            _checking.Release();
        }
    }

    /// <summary>Writes a one-time receipt for the next script of the group; null unless the side still has the expected generation.</summary>
    public async Task<MarkReceipt?> TakeReceiptAsync(RecordSide side, string group, ServerGeneration expected, CancellationToken cancellationToken)
    {
        var receipt = new MarkReceipt(expected.ReplicationId, $"p:{node}:{group}", MoveScripts.NewNonce());
        return await ReadMarkedAsync(side, receipt, cancellationToken).ConfigureAwait(false) == expected ? receipt : null;
    }

    /// <summary>Whether a generation was read in the last <paramref name="span"/>.</summary>
    internal bool ReadWithin(TimeSpan span)
    {
        var at = Interlocked.Read(ref _readAt);
        return at != Never && time.GetElapsedTime(at) <= span;
    }

    internal Task<RedisValue> RaisedAtAsync(RecordSide side, CancellationToken cancellationToken) => marks(side).RaisedAtAsync(cancellationToken);

    /// <summary>Raises the mark for the ticker, which is no read of a generation, if its time is still <paramref name="seen"/>. The time it has then, whoever raised it, or null when the bracket failed.</summary>
    internal async Task<RedisValue?> RaiseSeenAsync(RecordSide side, RedisValue seen, CancellationToken cancellationToken)
    {
        var mark = marks(side);
        return (await BracketAsync(mark, (owner, runId) => mark.RaiseSeenAsync(owner, runId, seen, cancellationToken), cancellationToken).ConfigureAwait(false))?.Raised;
    }

    // The owner of the last bracket is taken as the owner until the close of this one shows another, so it is looked up only after a miss.
    private static async Task<(string RunId, T Raised)?> BracketAsync<T>(MarkRecord mark, Func<IServer, string, Task<T?>> raise, CancellationToken cancellationToken)
        where T : struct
    {
        if (mark.LastOwner is { } known)
        {
            if (await BracketOnAsync(mark, known, raise, cancellationToken).ConfigureAwait(false) is { } read)
            {
                return read;
            }

            mark.LastOwner = null;
        }

        try
        {
            if (!await mark.CanRaiseAsync(cancellationToken).ConfigureAwait(false) || await mark.OwnerAsync(cancellationToken).ConfigureAwait(false) is not { } owner)
            {
                return null;
            }

            var first = await BracketOnAsync(mark, owner, raise, cancellationToken).ConfigureAwait(false);
            mark.LastOwner = first is null ? null : owner;
            return first;
        }
        catch (Exception ex) when (Unreadable(ex))
        {
            return null;
        }
    }

    // The raise between two reads of the connection and the process, all on the owner of the mark: only then is the mark that of the server that the run id names.
    // What closes the bracket is sent right behind the raise on the same connection, so the server runs it after the raise. A reconnect in between shows as another client id.
    private static async Task<(string RunId, T Raised)?> BracketOnAsync<T>(MarkRecord mark, IServer owner, Func<IServer, string, Task<T?>> raise, CancellationToken cancellationToken)
        where T : struct
    {
        try
        {
            if (await ReadConnectionAsync(owner, cancellationToken).ConfigureAwait(false) is not { } before)
            {
                return null;
            }

            var raising = raise(owner, before.RunId);
            var after = ReadConnectionAsync(owner, cancellationToken);
            var master = IsMasterAsync(owner, cancellationToken);
            var ownerNow = mark.OwnerAsync(cancellationToken);
            await Task.WhenAll(raising, after, master, ownerNow).ConfigureAwait(false);
            var bound = await after.ConfigureAwait(false) == before && await master.ConfigureAwait(false) &&
                Equals((await ownerNow.ConfigureAwait(false))?.EndPoint, owner.EndPoint);
            return bound && await raising.ConfigureAwait(false) is { } raised ? (before.RunId, raised) : null;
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

    // Sent together, as in the proof of a write.
    private static async Task<Connection?> ReadConnectionAsync(IServer server, CancellationToken cancellationToken)
    {
        var clientId = SendAsync(server, "CLIENT", "ID", cancellationToken);
        var process = ReadRunIdAsync(server, cancellationToken);
        await Task.WhenAll(clientId, process).ConfigureAwait(false);
        return await process.ConfigureAwait(false) is { } runId ? new Connection((long)await clientId.ConfigureAwait(false), runId) : null;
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

    private async Task<ServerGeneration?> ReadMarkedAsync(RecordSide side, MarkReceipt? receipt, CancellationToken cancellationToken)
    {
        if (await RaiseAsync(side, receipt, cancellationToken).ConfigureAwait(false) is not { } read)
        {
            return null;
        }

        Interlocked.Exchange(ref _readAt, time.GetTimestamp());
        return new ServerGeneration(read.RunId, read.Raised.Id);
    }

    private Task<(string RunId, MarkRaise Raised)?> RaiseAsync(RecordSide side, MarkReceipt? receipt, CancellationToken cancellationToken)
    {
        var mark = marks(side);
        return BracketAsync(mark, (owner, runId) => mark.RaiseAsync(owner, runId, receipt, cancellationToken), cancellationToken);
    }

    private readonly record struct Connection(long ClientId, string RunId);
}
