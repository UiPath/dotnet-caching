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
    Func<CancellationToken, ValueTask<ConfigurationOptions>>? configurationFactory = null) : IStateTopology
{
    private readonly PendingReads _clockReads = new();

    public async Task<ClusterLayout> ReadLayoutAsync(CancellationToken cancellationToken)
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
            return new ClusterLayout([new MasterLayout(master.EndPoint, [new SlotRange(0, HashSlot.Count - 1)], expectedReplicasPerMaster ?? MasterLayout.UnknownReplicas)]);
        }

        var nodes = (await ClusterConfigurationAsync(servers, cancellationToken).ConfigureAwait(false)).Nodes;
        var masters = nodes
            .Where(n => !n.IsReplica && n.Slots.Count > 0)
            .Select(n => new MasterLayout(n.EndPoint!, [.. n.Slots], expectedReplicasPerMaster ?? nodes.Count(r => r.ParentNodeId == n.NodeId)))
            .ToArray();
        return new ClusterLayout(masters, nodes.SelectMany(n => ClusterLayout.ParseTransitions(n.Raw ?? string.Empty)).ToHashSet());
    }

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
            return (await servers[0].ClusterNodesAsync().WaitAsync(cancellationToken).ConfigureAwait(false))!;
        }
        catch (RedisCommandException)
        {
            return servers.Select(s => s.ClusterConfiguration).FirstOrDefault(c => c is not null)
                ?? throw new RedisException("The connection holds no cluster configuration.");
        }
    }

    // ROLE, unlike INFO, needs no admin connection: [master, offset, [[host, port, offset], ...]].
    private static async Task<int> ConnectedReplicasAsync(IServer master)
    {
        var response = await master.ExecuteAsync("ROLE").ConfigureAwait(false);
        var role = (RedisResult[]?)response ?? [];
        return role.Length > 2 && (string?)role[0] == "master" ? ((RedisResult[]?)role[2])?.Length ?? 0 : 0;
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
