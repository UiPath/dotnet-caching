using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The server facts a start needs on a standalone Redis and on a managed Redis that refuses CONFIG: the replica count, and the eviction policy read or attested.
public class ServerAttestationTests
{
    private const string Refused = "refused";
    private const string ClientRefused = "client-refused";
    private const string Missing = "missing";

    private static readonly EndPoint Primary = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 6379);
    private static readonly EndPoint Second = new IPEndPoint(IPAddress.Parse("10.0.0.2"), 6379);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(ServerType.Standalone, 0, 1, true, "replicas_mismatch")]
    [InlineData(ServerType.Sentinel, 0, 1, true, "replicas_mismatch")]
    [InlineData(ServerType.Standalone, 1, 2, true, "replicas_mismatch")]
    [InlineData(ServerType.Standalone, 1, 1, true, "")]
    [InlineData(ServerType.Sentinel, 1, 1, true, "")]
    [InlineData(ServerType.Standalone, 0, 1, false, "")]
    public async Task A_primary_with_more_connected_replicas_than_the_setting_says_blocks_the_start(ServerType type, int configured, int connected, bool fromSettings, string failures)
    {
        var real = new MultiplexerTopology(new FakeServer(Primary) { Type = type, Replicas = connected }.Multiplexer, string.Empty, true, new Version(7, 4), configured);
        var layout = await real.ReadLayoutAsync(Ct);
        var probe = await real.ProbeAsync(Primary, Ct);
        var topology = new ScriptedTopology(new ScriptedPrimary(Primary)) { Layout = _ => layout, Probe = _ => probe };

        var result = await Judged(await Preflight(topology, Options(attested: null) with { ExpectedReplicasFromSettings = fromSettings }));

        result.Failures.Select(f => f.Code).Should().Equal(Codes(failures));
    }

    [Theory]
    [InlineData(0, true, "replicas_mismatch,replicas_mismatch")]
    [InlineData(1, true, "")]
    [InlineData(null, false, "")]
    [InlineData(0, false, "")]
    public async Task On_a_cluster_a_set_count_below_the_connected_replicas_blocks_and_a_listed_count_does_not(int? configured, bool fromSettings, string failures)
    {
        var real = new MultiplexerTopology(Cluster(new FakeServer(Primary) { Replicas = 1 }, new FakeServer(Second) { Replicas = 1 }), string.Empty, true, new Version(7, 4), configured);
        var layout = await real.ReadLayoutAsync(Ct);
        var probes = new Dictionary<EndPoint, MasterProbe>();
        foreach (var master in layout.Masters)
        {
            probes[master.Endpoint] = await real.ProbeAsync(master.Endpoint, Ct);
        }

        var topology = new ScriptedTopology(new ScriptedPrimary(Primary), new ScriptedPrimary(Second)) { Layout = _ => layout, Probe = master => probes[master] };

        var result = await Judged(await Preflight(topology, Options(attested: null) with { ExpectedReplicasPerMaster = configured, ExpectedReplicasFromSettings = fromSettings }));

        result.Failures.Select(f => f.Code).Should().Equal(Codes(failures));
    }

    [Fact]
    public async Task Each_primary_of_a_cluster_that_refuses_config_is_probed_by_its_own_info()
    {
        var first = new FakeServer(Primary) { Config = Refused, Info = "noeviction", Replicas = 1 };
        var second = new FakeServer(Second) { Config = Refused, Info = "allkeys-lru", Replicas = 1 };
        var real = new MultiplexerTopology(Cluster(first, second), string.Empty, true, new Version(7, 4));
        var layout = await real.ReadLayoutAsync(Ct);
        var probes = new Dictionary<EndPoint, MasterProbe>();
        foreach (var master in layout.Masters)
        {
            probes[master.Endpoint] = await real.ProbeAsync(master.Endpoint, Ct);
        }

        var topology = new ScriptedTopology(new ScriptedPrimary(Primary), new ScriptedPrimary(Second)) { Layout = _ => layout, Probe = master => probes[master] };

        var result = await Preflight(topology, Options(attested: null));

        result.Failures.Should().ContainSingle().Which.Should().Match<PreflightFailure>(f => f.Code == "eviction_policy" && f.Detail.StartsWith(Second.ToString()!, StringComparison.Ordinal));
        first.InfoReads.Should().Be(1);
        second.InfoReads.Should().Be(1);
    }

    [Theory]
    [InlineData(Refused, "noeviction")]
    [InlineData(Refused, "allkeys-lru")]
    [InlineData(Missing, "noeviction")]
    [InlineData("", "volatile-ttl")]
    public async Task A_refused_or_empty_config_get_falls_back_to_info_memory(string config, string info)
    {
        var fake = new FakeServer(Primary) { Config = config, Info = info };

        var probe = await Topology(fake).ProbeAsync(Primary, Ct);

        probe.MaxmemoryPolicy.Should().Be(info);
        fake.InfoReads.Should().Be(1);
    }

    [Theory]
    [InlineData(Refused, Refused)]
    [InlineData(ClientRefused, ClientRefused)]
    [InlineData(Refused, Missing)]
    [InlineData(Refused, "")]
    public async Task A_server_that_tells_the_policy_neither_way_gives_none(string config, string info)
    {
        var fake = new FakeServer(Primary) { Config = config, Info = info };

        var probe = await Topology(fake).ProbeAsync(Primary, Ct);

        probe.MaxmemoryPolicy.Should().BeNull();
    }

    [Theory]
    [InlineData("noeviction", null, "")]
    [InlineData("allkeys-lru", null, "eviction_policy")]
    [InlineData(null, null, "eviction_policy_unknown")]
    [InlineData(null, "noeviction", "")]
    [InlineData(null, "volatile-lru", "")]
    [InlineData(null, "allkeys-lru", "eviction_policy")]
    [InlineData("noeviction", "NoEviction", "")]
    [InlineData("volatile-lru", "noeviction", "eviction_policy_mismatch")]
    [InlineData("allkeys-lru", "noeviction", "eviction_policy_mismatch,eviction_policy")]
    public async Task The_policy_the_server_reports_counts_and_the_attested_one_only_when_none_is_read(string? read, string? attested, string failures)
    {
        var topology = new ScriptedTopology(new ScriptedPrimary(Primary)) { Probe = _ => new MasterProbe(0, read) };

        var result = await Preflight(topology, Options(attested));

        result.Failures.Select(f => f.Code).Should().Equal(Codes(failures));
    }

    [Theory]
    [InlineData(Refused, Refused, "noeviction", "")]
    [InlineData(ClientRefused, ClientRefused, "volatile-lru", "")]
    [InlineData(Refused, Refused, "allkeys-lru", "eviction_policy")]
    [InlineData(Refused, Refused, null, "eviction_policy_unknown")]
    [InlineData(Refused, "noeviction", null, "")]
    [InlineData(Refused, "allkeys-lru", null, "eviction_policy")]
    [InlineData(Refused, "allkeys-lru", "noeviction", "eviction_policy_mismatch,eviction_policy")]
    public async Task A_server_that_refuses_config_passes_by_info_or_by_attestation(string config, string info, string? attested, string failures)
    {
        var probe = await Topology(new FakeServer(Primary) { Config = config, Info = info }).ProbeAsync(Primary, Ct);
        var topology = new ScriptedTopology(new ScriptedPrimary(Primary)) { Probe = _ => probe };

        var result = await Preflight(topology, Options(attested));

        result.Failures.Select(f => f.Code).Should().Equal(Codes(failures));
    }

    [Theory]
    [InlineData("allkeys-lru", "noeviction", "eviction_policy_mismatch,eviction_policy")]
    [InlineData("allkeys-lru", null, "eviction_policy")]
    [InlineData("noeviction", null, "")]
    [InlineData(Missing, "noeviction", "")]
    [InlineData(Missing, null, "eviction_policy_unknown")]
    public async Task Without_admin_commands_the_policy_comes_from_the_admin_info_before_the_attested_one(string admin, string? attested, string failures)
    {
        var probe = await Topology(new FakeServer(Primary) { Config = ClientRefused, Info = ClientRefused }).ProbeAsync(Primary, Ct);
        var primary = new ScriptedPrimary(Primary);
        var sections = primary.Info;
        primary.Info = (section, read) => section == "memory" && admin != Missing ? $"{ScriptedPrimary.Memory}maxmemory_policy:{admin}\r\n" : sections(section, read);
        var topology = new ScriptedTopology(primary) { Probe = _ => probe };

        var result = await Preflight(topology, Options(attested));

        probe.MaxmemoryPolicy.Should().BeNull("the application connection has no admin commands");
        result.Failures.Select(f => f.Code).Should().Equal(Codes(failures));
    }

    [Theory]
    [InlineData(true, "")]
    [InlineData(false, "replica_unhealthy,replica_unhealthy")]
    public async Task On_a_cluster_with_no_count_set_a_hidden_list_is_judged_by_whether_a_replica_confirms(bool confirmed, string failures)
    {
        var real = new MultiplexerTopology(Cluster(new FakeServer(Primary), new FakeServer(Second)), string.Empty, true, new Version(7, 4));
        var layout = await real.ReadLayoutAsync(Ct);
        var topology = new ScriptedTopology(new ScriptedPrimary(Primary), new ScriptedPrimary(Second)) { Layout = _ => layout };
        var evidence = await Preflight(topology, Options(attested: null) with { ExpectedReplicasPerMaster = null });

        var result = await PreflightChecker.WithReplicaVerdictsAsync(evidence, () => ValueTask.FromResult(confirmed));

        result.Failures.Select(f => f.Code).Should().Equal(Codes(failures));
    }

    private static Task<InstanceMovePreflight> Judged(InstanceMovePreflight evidence) => PreflightChecker.WithReplicaVerdictsAsync(evidence, () => ValueTask.FromResult(true));

    private static KeyMoveStateOptions Options(string? attested) => new() { ExpectedReplicasPerMaster = 0, EvictionPolicy = attested, ClockSkewBound = Timeout.InfiniteTimeSpan };

    private static string[] Codes(string failures) => failures.Split(',', StringSplitOptions.RemoveEmptyEntries);

    private static MultiplexerTopology Topology(FakeServer fake) => new(fake.Multiplexer, string.Empty, true, new Version(7, 4), expectedReplicasPerMaster: 0);

    // Two cluster primaries, each with one replica in CLUSTER NODES; the first answers CLUSTER NODES for both.
    private static IConnectionMultiplexer Cluster(FakeServer first, FakeServer second)
    {
        var nodes = string.Join('\n',
            $"a1 {first.EndPoint}@16379 myself,master - 0 0 1 connected 0-8191",
            $"a2 {second.EndPoint}@16379 master - 0 0 2 connected 8192-16383",
            "b1 10.0.1.1:6379@16379 slave a1 0 0 1 connected",
            "b2 10.0.1.2:6379@16379 slave a2 0 0 2 connected");
        const System.Reflection.BindingFlags Internal = System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance;
        first.Nodes = (ClusterConfiguration)typeof(ClusterConfiguration).GetConstructors(Internal).Single().Invoke([null, nodes, first.EndPoint]);
        first.Type = second.Type = ServerType.Cluster;
        return FakeServer.Connect(first, second);
    }

    private static Task<InstanceMovePreflight> Preflight(ScriptedTopology topology, KeyMoveStateOptions options)
    {
        var clock = new ManualTimeProvider();
        return new PreflightChecker(topology, options, clock).CheckInstanceAsync(RecordSide.Src, clock, Ct);
    }

    // A primary on the application connection: ROLE lists its replicas, CONFIG GET and INFO memory answer, fail or leave out the policy.
    private sealed class FakeServer
    {
        private int _infoReads;

        public FakeServer(EndPoint endPoint)
        {
            EndPoint = endPoint;
            Server = InterceptingProxy.Wrap<IServer>(null!, Intercept);
        }

        public EndPoint EndPoint { get; }

        public IServer Server { get; }

        // A connection to this server alone.
        public IConnectionMultiplexer Multiplexer => Connect(this);

        public ServerType Type { get; set; } = ServerType.Standalone;

        // The reply of CLUSTER NODES; null for a server that is not asked.
        public ClusterConfiguration? Nodes { get; set; }

        public int Replicas { get; init; }

        // The policy CONFIG GET names; Refused fails it on the server, ClientRefused on the client, Missing names nothing.
        public string Config { get; init; } = "noeviction";

        // The policy INFO memory reports, with the same special values.
        public string Info { get; init; } = "noeviction";

        public int InfoReads => Volatile.Read(ref _infoReads);

        public static IConnectionMultiplexer Connect(params FakeServer[] servers) =>
            InterceptingProxy.Wrap<IConnectionMultiplexer>(null!, (method, args) => method.Name switch
            {
                nameof(IConnectionMultiplexer.GetServer) => servers.Single(server => server.EndPoint.Equals(args[0])).Server,
                nameof(IConnectionMultiplexer.GetServers) => servers.Select(server => server.Server).ToArray(),
                _ => throw new NotSupportedException(method.Name),
            });

        private static Exception? Refusal(string value, string command) => value switch
        {
            Refused => new RedisServerException(RedisErrorKind.None, CommandFlags.None, $"ERR unknown command '{command}'"),
            ClientRefused => new RedisCommandException($"This operation is not available unless admin mode is enabled: {command}"),
            _ => null,
        };

        private object? Intercept(System.Reflection.MethodInfo method, object?[] args) => method.Name switch
        {
            "get_EndPoint" => EndPoint,
            "get_IsConnected" => true,
            "get_IsReplica" => false,
            "get_ServerType" => Type,
            nameof(IServer.ClusterNodesAsync) => Task.FromResult(Nodes ?? throw new NotSupportedException("CLUSTER NODES")),
            nameof(IServer.ExecuteAsync) when args[0] is "ROLE" => Task.FromResult(Role()),
            nameof(IServer.ConfigGetAsync) => ConfigGet(),
            nameof(IServer.InfoRawAsync) => InfoMemory(((RedisValue)args[0]!).ToString()),
            _ => throw new NotSupportedException(method.Name),
        };

        private RedisResult Role() => RedisResult.Create(
        [
            RedisResult.Create((RedisValue)"master"),
            RedisResult.Create((RedisValue)0),
            RedisResult.Create([.. Enumerable.Range(0, Replicas).Select(i => RedisResult.Create([RedisResult.Create((RedisValue)$"10.0.1.{i}"), RedisResult.Create((RedisValue)"6379"), RedisResult.Create((RedisValue)"0")]))]),
        ]);

        private Task<KeyValuePair<string, string>[]> ConfigGet()
        {
            if (Refusal(Config, "CONFIG") is { } refusal)
            {
                return Task.FromException<KeyValuePair<string, string>[]>(refusal);
            }

            return Task.FromResult(Config == Missing ? [] : new[] { new KeyValuePair<string, string>("maxmemory-policy", Config) });
        }

        private Task<string?> InfoMemory(string section)
        {
            section.Should().Be("memory");
            Interlocked.Increment(ref _infoReads);
            if (Refusal(Info, "INFO") is { } refusal)
            {
                return Task.FromException<string?>(refusal);
            }

            return Task.FromResult<string?>(Info == Missing ? "# Memory\r\nused_memory:1000\r\n" : $"# Memory\r\nused_memory:1000\r\nmaxmemory_policy:{Info}\r\nmaxmemory_eviction_tenacity:10\r\n");
        }
    }
}
