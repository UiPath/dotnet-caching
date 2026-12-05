using System.Globalization;
using System.Net;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal sealed class MultiplexerTopology(
    IConnectionMultiplexer application,
    string connectorPrefix,
    bool useScripts,
    Version? serverVersion,
    int? expectedReplicasPerMaster = null,
    Func<ConfigurationOptions, Task<IConnectionMultiplexer>>? connect = null,
    TimeSpan? barrierWait = null,
    TimeProvider? time = null,
    Func<CancellationToken, ValueTask<ConfigurationOptions>>? configurationFactory = null,
    IReadOnlyList<EndPoint>? standaloneReplicaEndpoints = null) : IStateTopology
{
    private readonly PendingReads _clockReads = new();

    public Task<ClusterLayout> ReadLayoutAsync(CancellationToken cancellationToken) =>
        ReadLayoutCoreAsync(requireFresh: false, includeReplicaNodeList: false, cancellationToken);

    public Task<ClusterLayout> ReadInstanceLayoutAsync(CancellationToken cancellationToken, bool includeReplicaNodeList = false) =>
        ReadLayoutCoreAsync(requireFresh: true, includeReplicaNodeList, cancellationToken);

    public async Task<MasterProbe> ProbeAsync(EndPoint master, CancellationToken cancellationToken)
    {
        var server = application.GetServer(master);
        var replicas = await ConnectedReplicasAsync(server).WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var policy = (await server.ConfigGetAsync("maxmemory-policy").WaitAsync(cancellationToken).ConfigureAwait(false)).FirstOrDefault().Value;
            return new MasterProbe(replicas, policy);
        }
        catch (Exception ex) when (ex is RedisCommandException or RedisServerException)
        {
            return new MasterProbe(replicas, null);
        }
    }

    // Null when the local clock stepped during the read; a call that meets a read of this master still out joins it and gets its reading.
    public Task<ClockReading?> ClockAsync(EndPoint master, CancellationToken cancellationToken) =>
        _clockReads.StartOrJoin(master, () => MeasureClockAsync(master)).WaitAsync(cancellationToken);
    public async Task<IMasterChannel> OpenAsync(EndPoint master, CancellationToken cancellationToken)
    {
        var options = configurationFactory is null
            ? ConfigurationOptions.Parse(application.Configuration)
            : (await configurationFactory(cancellationToken).ConfigureAwait(false)).Clone();
        options.EndPoints.Clear();
        options.EndPoints.Add(master);

        // CLIENT ID and INFO prove that a WAIT ran on the connection that wrote; both are admin commands for the client, and this connection runs nothing else.
        options.AllowAdmin = true;

        // WAIT blocks its connection for the barrier time; a command timeout below that would fail every barrier on a slow replica.
        if (barrierWait is { } wait)
        {
            var milliseconds = (int)(wait + TimeSpan.FromSeconds(5)).TotalMilliseconds;
            options.AsyncTimeout = Math.Max(options.AsyncTimeout, milliseconds);
            options.SyncTimeout = Math.Max(options.SyncTimeout, milliseconds);
        }

        var mux = connect is null
            ? await SideConnections.AwaitAsync(ConnectionMultiplexer.ConnectAsync(options), cancellationToken).ConfigureAwait(false)
            : await SideConnections.AwaitAsync(connect(options), cancellationToken).ConfigureAwait(false);
        return new MasterChannel(mux, master, connectorPrefix, useScripts, serverVersion);
    }

    // CLUSTER NODES needs an admin connection; without one the configuration the connection already holds is used, which it refreshes when it meets a MOVED.
    private static async Task<ClusterConfiguration> ClusterConfigurationAsync(IServer[] servers, CancellationToken cancellationToken)
    {
        try
        {
            return await ReadClusterNodesAsync(servers[0], cancellationToken).ConfigureAwait(false);
        }
        catch (RedisCommandException)
        {
            var cached = servers.Select(s => s.ClusterConfiguration).FirstOrDefault(c => c is not null)
                ?? throw new RedisException("The connection holds no cluster configuration.");
            return cached;
        }
    }

    private static async Task<ClusterConfiguration> ReadClusterNodesAsync(IServer server, CancellationToken cancellationToken) =>
        await server.ClusterNodesAsync().WaitAsync(cancellationToken).ConfigureAwait(false)
        ?? throw new RedisException("Redis did not return a fresh cluster configuration.");

    // ROLE, unlike INFO, needs no admin connection: [master, offset, [[host, port, offset], ...]].
    private static async Task<int> ConnectedReplicasAsync(IServer master)
    {
        var response = await master.ExecuteAsync("ROLE").ConfigureAwait(false);
        var role = (RedisResult[]?)response ?? [];
        return role.Length > 2 && (string?)role[0] == "master" ? ((RedisResult[]?)role[2])?.Length ?? 0 : 0;
    }

    private static long ReadEpoch(ClusterNode node)
    {
        var fields = node.Raw?.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        return fields is { Length: >= 8 } && long.TryParse(fields[6], NumberStyles.None, CultureInfo.InvariantCulture, out var epoch)
            ? epoch
            : throw new RedisException("Redis did not return a primary configuration epoch.");
    }

    private static bool Agrees(MasterLayout[] expected, ClusterConfiguration configuration)
    {
        var observed = configuration.Nodes.Where(node => !node.IsReplica && node.EndPoint is not null).ToArray();
        return observed.Length == expected.Length && expected.All(master => observed.Any(node =>
            node.NodeId == master.NodeId && EndPointMatch.Same(node.EndPoint!, master.Endpoint) && ReadEpoch(node) == master.ConfigEpoch &&
            node.Slots.OrderBy(range => range.From).SequenceEqual(master.Slots.OrderBy(range => range.From))));
    }

    private async Task<ClusterLayout> ReadLayoutCoreAsync(bool requireFresh, bool includeReplicaNodeList, CancellationToken cancellationToken)
    {
        var servers = application.GetServers().Where(s => s.IsConnected).ToArray();
        if (servers.Length == 0)
        {
            throw new RedisException("No server of the connection is connected.");
        }

        if (servers[0].ServerType != ServerType.Cluster)
        {
            var master = servers.FirstOrDefault(s => !s.IsReplica) ?? servers[0];
            // The connected count is not the configured one: a replica that dropped would read as none. Only the operator's number counts.
            var nodeList = standaloneReplicaEndpoints ?? (expectedReplicasPerMaster == 0 ? [] : null);
            return new ClusterLayout([new MasterLayout(master.EndPoint, [new SlotRange(0, HashSlot.Count - 1)], expectedReplicasPerMaster ?? nodeList?.Count ?? MasterLayout.UnknownReplicas)], replicaEndpoints: includeReplicaNodeList ? nodeList : null);
        }

        var configuration = requireFresh
            ? await FreshClusterConfigurationAsync(servers.FirstOrDefault(server => !server.IsReplica) ?? servers[0], cancellationToken).ConfigureAwait(false)
            : await ClusterConfigurationAsync(servers, cancellationToken).ConfigureAwait(false);
        var nodes = configuration.Nodes;
        // A settled layout also covers masters without slots: a reshard leaves imported keys and clients on them.
        var masters = nodes
            .Where(n => !n.IsReplica && (n.Slots.Count > 0 || requireFresh && n.EndPoint is not null))
            .Select(n => LayoutOf(n, nodes, requireFresh))
            .ToArray();
        var replicas = includeReplicaNodeList ? nodes.Where(n => n.IsReplica).Select(n => n.EndPoint).ToArray() : null;
        var endpoints = replicas is not null && Array.TrueForAll(replicas, endpoint => endpoint is not null) ? Array.ConvertAll(replicas, endpoint => endpoint!) : null;
        var transitions = nodes.SelectMany(n => ClusterLayout.ParseTransitions(n.Raw ?? string.Empty)).ToHashSet();
        if (requireFresh)
        {
            transitions.UnionWith(await CheckPrimaryViewsAsync(masters, servers, configuration, cancellationToken).ConfigureAwait(false));
        }

        return new ClusterLayout(masters, transitions, endpoints);
    }

    private MasterLayout LayoutOf(ClusterNode node, ICollection<ClusterNode> nodes, bool requireFresh) =>
        new(node.EndPoint!, [.. node.Slots], expectedReplicasPerMaster ?? nodes.Count(replica => replica.ParentNodeId == node.NodeId))
        {
            NodeId = requireFresh ? node.NodeId : null,
            ConfigEpoch = requireFresh ? ReadEpoch(node) : null,
        };

    // Only the affected primary advertises a slot in transit. Each view also has to agree about stable ownership.
    private async Task<IEnumerable<int>> CheckPrimaryViewsAsync(MasterLayout[] masters, IServer[] servers, ClusterConfiguration read, CancellationToken cancellationToken)
    {
        var transitions = new List<int>();
        foreach (var endpoint in masters.Select(master => master.Endpoint))
        {
            var server = servers.FirstOrDefault(s => EndPointMatch.Same(s.EndPoint, endpoint)) ?? throw new RedisException($"The master {endpoint} is not connected, so its slot transitions cannot be read.");
            var configuration = read.Nodes.Any(n => n.IsMyself && EndPointMatch.Same(n.EndPoint!, endpoint)) ? read : await FreshClusterConfigurationAsync(server, cancellationToken).ConfigureAwait(false);
            if (!ReferenceEquals(read, configuration) && !Agrees(masters, configuration))
            {
                throw new RedisException($"The primary at {endpoint} disagrees with the fresh slot layout.");
            }

            transitions.AddRange(configuration.Nodes.SelectMany(n => ClusterLayout.ParseTransitions(n.Raw ?? string.Empty)));
        }

        return transitions;
    }

    private async Task<ClusterConfiguration> FreshClusterConfigurationAsync(IServer server, CancellationToken cancellationToken)
    {
        try
        {
            return await ReadClusterNodesAsync(server, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisCommandException || ex is RedisServerException serverError && serverError.Message.StartsWith("NOPERM", StringComparison.OrdinalIgnoreCase))
        {
            await using var channel = await OpenAsync(server.EndPoint, cancellationToken).ConfigureAwait(false);
            return await ReadClusterNodesAsync(channel.StateDatabase.Multiplexer.GetServer(server.EndPoint), cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task<ClockReading?> MeasureClockAsync(EndPoint master)
    {
        var clock = time ?? TimeProvider.System;
        var before = clock.GetUtcNow();
        var started = clock.GetTimestamp();
        var server = await application.GetServer(master).TimeAsync().ConfigureAwait(false);
        var elapsed = clock.GetElapsedTime(started);
        return ClockReading.Measure(before, clock.GetUtcNow(), elapsed, new DateTimeOffset(DateTime.SpecifyKind(server, DateTimeKind.Utc)));
    }
}
