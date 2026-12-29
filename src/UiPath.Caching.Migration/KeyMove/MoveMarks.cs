namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The marks of both sides of a move, on their barrier connections. A part of a move that holds one proves its generations and writes by the marks; without one it asks the server for its replication id.</summary>
internal sealed class MoveMarks
{
    private readonly Func<RecordSide, IDatabase> _databases;

    public MoveMarks(Func<RecordSide, IDatabase> databases, RedisKey key, string node, TimeProvider time)
    {
        _databases = databases;
        Key = key;
        var (source, destination) = (new MarkRecord(databases(RecordSide.Src), key), new MarkRecord(databases(RecordSide.Dst), key));
        Records = [source, destination];
        Generations = new MarkedGenerationSource(side => side == RecordSide.Src ? source : destination, node, time);
    }

    public RedisKey Key { get; }

    /// <summary>The marks to give an expiry when the move ends.</summary>
    public IReadOnlyList<MarkRecord> Records { get; }

    public MarkedGenerationSource Generations { get; }

    /// <summary>A script checks the mark together with the record it writes, so on a cluster every record of the move must be in the slot of the mark.</summary>
    public static void RequireOneSlot(MoveKeyNames names)
    {
        if (names.NeedsContractSlotIndex)
        {
            throw new InvalidOperationException($"A move that proves its writes by a mark keeps every record in the slot of the mark, and the key prefix '{names.ConnectorPrefix}' has no hash tag on a server with hash slots. Set a prefix with a hash tag, such as '{{app}}:'.");
        }
    }

    /// <summary>The guard of a script that runs only in the expected generation; one without an expected generation gives no receipt.</summary>
    public MarkGuard Guard(RecordSide side, string group, ServerGeneration? expected) => new(Generations, Key, side, group, expected);

    /// <summary>The guard of a script that takes the generation the side has now.</summary>
    public async Task<MarkGuard> GuardNowAsync(RecordSide side, string group, CancellationToken cancellationToken) =>
        Guard(side, group, await Generations.ReadAsync(side, cancellationToken).ConfigureAwait(false));

    /// <summary>The generation of one primary, asked on the connection of the mark, since the caller's may not send INFO. A primary of a cluster that does not own the mark has <see cref="MarkedGenerationSource.NoMark"/> in the place of its id.</summary>
    public async Task<ServerGeneration?> ReadPrimaryAsync(RecordSide side, IServer server, CancellationToken cancellationToken)
    {
        // A host name can stand for several primaries of a cluster, so the address itself comes first.
        var servers = _databases(side).Multiplexer.GetServers();
        var known = Array.Find(servers, candidate => candidate.EndPoint.Equals(server.EndPoint)) ?? Array.Find(servers, candidate => EndPointMatch.Same(candidate.EndPoint, server.EndPoint)) ?? server;
        if (await Generations.ReadPrimaryAsync(side, known, cancellationToken).ConfigureAwait(false) is not { } generation)
        {
            return null;
        }

        return generation.ReplicationId == MarkedGenerationSource.NoMark || ReferenceEquals(known.Multiplexer, server.Multiplexer) ||
            await Generations.IsOnAsync(side, server, generation, cancellationToken).ConfigureAwait(false) ? generation : null;
    }

    /// <summary>The generation of a primary that holds a record of the move; unknown for one that does not own the mark, since nothing would show that it lost a write.</summary>
    public async Task<ServerGeneration?> ReadRecordOwnerAsync(RecordSide side, IServer server, CancellationToken cancellationToken) =>
        await ReadPrimaryAsync(side, server, cancellationToken).ConfigureAwait(false) is { ReplicationId: not MarkedGenerationSource.NoMark } generation ? generation : null;
}
