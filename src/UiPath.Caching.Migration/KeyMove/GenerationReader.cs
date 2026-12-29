namespace UiPath.Caching.Migration.KeyMove;

// A generation covers the process and replication history of each primary.
internal sealed class GenerationReader(Func<RecordSide, IConnectionMultiplexer> multiplexer, Func<ConnectionChanges?>? restores = null) : IGenerationSource
{
    public async Task<ServerGeneration?> ReadAsync(RecordSide side, CancellationToken cancellationToken)
    {
        try
        {
            var connection = multiplexer(side);
            var servers = Primaries(connection);
            if (servers.Length == 0)
            {
                return null;
            }

            var runIds = new List<string>(servers.Length);
            var replicationIds = new List<string>(servers.Length);
            foreach (var server in servers.OrderBy(static s => s.EndPoint.ToString(), StringComparer.Ordinal))
            {
                if (!server.IsConnected)
                {
                    return null;
                }

                if (restores?.Invoke() is { } changes)
                {
                    await changes.SampleClientIdAsync(side, server, cancellationToken).ConfigureAwait(false);
                }

                var text = await RedisGenerationInfo.ReadAsync(server, cancellationToken).ConfigureAwait(false);
                if (ConnectionProof.InfoField(text, "role:") != "master" || RedisGenerationInfo.Parse(text) is not { } generation)
                {
                    return null;
                }

                runIds.Add(generation.RunId);
                replicationIds.Add(generation.ReplicationId);
            }

            return new ServerGeneration(string.Join(',', runIds), string.Join(',', replicationIds));
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
        {
            return null;
        }
    }

    // A cluster lists an entry address beside its primaries, and its connection can reach any of them, so without a node list the generation is unknown.
    private static IServer[] Primaries(IConnectionMultiplexer connection)
    {
        var servers = connection.GetEndPoints().Select(e => connection.GetServer(e)).ToArray();
        if (Array.Exists(servers, static s => s.ServerType == ServerType.Cluster) && !Array.Exists(servers, static s => s.IsConnected && s.ClusterConfiguration is not null))
        {
            return [];
        }

        return [.. ClusterServers.Nodes(servers).Where(static s => !s.IsReplica)];
    }
}
