using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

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
    private const string MaxmemoryPolicySetting = "maxmemory-policy";
    private const string MaxmemoryPolicyInfoField = "maxmemory_policy:";

    private readonly PendingReads _clockReads = new();

    public Task<ClusterLayout> ReadLayoutAsync(CancellationToken cancellationToken) =>
        ReadLayoutCoreAsync(requireFresh: false, includeReplicaNodeList: false, cancellationToken);

    public Task<ClusterLayout> ReadInstanceLayoutAsync(CancellationToken cancellationToken, bool includeReplicaNodeList = false) =>
        ReadLayoutCoreAsync(requireFresh: true, includeReplicaNodeList, cancellationToken);

    public async Task<MasterProbe> ProbeAsync(EndPoint master, CancellationToken cancellationToken)
    {
        var server = application.GetServer(master);
        int? replicas = null;
        RedisServerException? refusal = null;
        try
        {
            replicas = await ConnectedReplicasAsync(server).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (RedisServerException ex) when (RedisUtils.IsServerRefusal(ex))
        {
            refusal = ex;
        }

        var policy = await ConfigEvictionPolicyAsync(server, cancellationToken).ConfigureAwait(false)
            ?? await InfoEvictionPolicyAsync(server, cancellationToken).ConfigureAwait(false);
        return new MasterProbe(replicas, policy) { RoleRefusal = refusal };
    }

    public async Task<bool> IdentityReadableAsync(EndPoint master, CancellationToken cancellationToken)
    {
        try
        {
            return await ServerInfo.RunIdAsync(application.GetServer(master), cancellationToken).ConfigureAwait(false) is not null;
        }
        catch (Exception ex) when (RedisUtils.IsAdminModeRequired(ex) || RedisUtils.RefusesScript(ex))
        {
            // A refusal that stays (admin mode, or an ACL that denies INFO or the script) is an answer; a timeout or a lost connection is not, and fails the read as before.
            return false;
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

    /// <summary>The <c>maxmemory_policy</c> an INFO text names; null when it has no such field or the value is blank.</summary>
    internal static string? EvictionPolicyFromInfo(string? info) => NonBlank(ConnectionProof.InfoField(info, MaxmemoryPolicyInfoField));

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

    // Null when the client or the server refuses CONFIG (a managed service, or a connection without admin commands), or the server does not name the policy.
    private static async Task<string?> ConfigEvictionPolicyAsync(IServer server, CancellationToken cancellationToken)
    {
        try
        {
            var setting = await server.ConfigGetAsync(MaxmemoryPolicySetting).WaitAsync(cancellationToken).ConfigureAwait(false);
            return NonBlank(setting.FirstOrDefault().Value);
        }
        catch (Exception ex) when (ex is RedisCommandException or RedisServerException)
        {
            return null;
        }
    }

    // A managed service that refuses CONFIG can still report the policy in INFO memory; null when INFO is refused too or has no such field.
    private static async Task<string?> InfoEvictionPolicyAsync(IServer server, CancellationToken cancellationToken)
    {
        try
        {
            return EvictionPolicyFromInfo(await server.InfoRawAsync("memory").WaitAsync(cancellationToken).ConfigureAwait(false));
        }
        catch (Exception ex) when (ex is RedisCommandException or RedisServerException)
        {
            return null;
        }
    }

    private static string? NonBlank(string? value) => string.IsNullOrWhiteSpace(value) ? null : value.Trim();

    // ROLE, unlike INFO, needs no admin connection: [master, offset, [[host, port, offset], ...]].
    private static async Task<int> ConnectedReplicasAsync(IServer master)
    {
        var response = await master.ExecuteAsync("ROLE").ConfigureAwait(false);
        var role = (RedisResult[]?)response ?? [];
        return role.Length > 2 && (string?)role[0] == "master" ? ((RedisResult[]?)role[2])?.Length ?? 0 : 0;
    }

    private static bool Agrees(MasterLayout[] expected, ClusterConfiguration configuration) =>
        ObservedPrimary.Agrees(expected, [.. configuration.Nodes.Where(node => !node.IsReplica && node.EndPoint is not null).Select(ObservedPrimary.Of)]);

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
            ConfigEpoch = requireFresh ? ObservedPrimary.ReadEpoch(node.Raw) : null,
        };

    // Each primary shows its own slots in transit, and its view has to agree on ownership.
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
        // The monotonic clock is read on both sides of each wall read, so a paused thread is not taken for a stepped clock.
        var opened = clock.GetTimestamp();
        var before = clock.GetUtcNow();
        var sent = clock.GetTimestamp();
        var server = await application.GetServer(master).TimeAsync().ConfigureAwait(false);
        var received = clock.GetTimestamp();
        var after = clock.GetUtcNow();
        var closed = clock.GetTimestamp();
        return ClockReading.Measure(before, after, clock.GetElapsedTime(sent, received), clock.GetElapsedTime(opened, closed), new DateTimeOffset(DateTime.SpecifyKind(server, DateTimeKind.Utc)));
    }
}
