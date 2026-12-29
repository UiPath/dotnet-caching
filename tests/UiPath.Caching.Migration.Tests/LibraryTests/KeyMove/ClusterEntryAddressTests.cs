using System.Net;
using System.Reflection;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>A cluster reached through an entry address lists it beside its primaries, although it is a second address of one of them.</summary>
public sealed class ClusterEntryAddressTests
{
    private const string Nonce = "n";

    private static readonly IPEndPoint A = new(IPAddress.Parse("10.0.0.1"), 8500);
    private static readonly IPEndPoint B = new(IPAddress.Parse("10.0.0.1"), 8501);
    private static readonly IPEndPoint C = new(IPAddress.Parse("10.0.0.1"), 8502);
    private static readonly DnsEndPoint Entry = new("cache.example", 10000);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_probe_asks_a_few_slots_and_takes_no_entry_address_for_a_primary(bool entryConnected)
    {
        var cluster = new FakeCluster(Nodes((B, "8192-16383"), (A, "0-8191")), Node(Entry, entryConnected), Node(A), Node(B))
        {
            Route = slot => slot < 8192 ? A : B,
        };

        var (masters, unreachable) = await SideProbe.MastersAsync(cluster.Database, "app:", Nonce, Ct);

        masters.Should().Equal((A, Key("app:", 0)), (B, Key("app:", 8192)));
        unreachable.Should().BeEmpty();
        cluster.Calls.Should().BeLessThanOrEqualTo(6);
    }

    [Fact]
    public async Task A_tagged_prefix_takes_the_one_primary_of_its_slot_without_a_walk()
    {
        var cluster = new FakeCluster(Nodes((A, "0-8191"), (B, "8192-16383")), Node(Entry), Node(A), Node(B))
        {
            Route = slot => slot < 8192 ? A : B,
        };

        var (masters, _) = await SideProbe.MastersAsync(cluster.Database, "{t}app:", Nonce, Ct);

        masters.Should().ContainSingle().Which.EndPoint.Should().Be(HashSlot.Of("{t}") < 8192 ? A : B);
        cluster.Calls.Should().BeLessThanOrEqualTo(6);
    }

    [Fact]
    public async Task A_slot_that_moved_to_the_other_primary_is_not_taken_for_a_tagged_prefix()
    {
        var cluster = new FakeCluster(Nodes((A, "0-8191"), (B, "8192-16383")), Node(Entry), Node(A), Node(B))
        {
            // The first slot of B moved to A after the map was read.
            Route = slot => slot < 9000 ? A : B,
        };

        var (masters, _) = await SideProbe.MastersAsync(cluster.Database, "app:", Nonce, Ct);

        masters.Should().Equal((A, Key("app:", 0)), (B, Key("app:", 9000)));
    }

    [Theory]
    [InlineData("{}app:", "")]
    [InlineData("{4h7:", "")] // The brace of the probe key closes this one, and the tags of slot 0 and 8000 then fall in one slot.
    [InlineData("app:", null)]
    public async Task A_prefix_that_is_not_shown_to_pin_the_slot_is_walked(string probePrefix, string? connectorPrefix)
    {
        var asked = 0;
        var cluster = new FakeCluster(Nodes((A, "0-8191"), (B, "8192-16383")), Node(A), Node(B))
        {
            ConnectorPrefix = connectorPrefix,
            // The first slot of B moved to A after the map was read, and the walk finds B one slot on.
            Route = _ => ++asked <= 3 ? A : B,
        };

        var (masters, _) = await SideProbe.MastersAsync(cluster.Database, probePrefix, Nonce, Ct);

        masters.Select(master => master.EndPoint).Should().Equal(A, B);
    }

    [Fact]
    public async Task A_tag_in_the_prefix_the_connection_adds_takes_the_one_primary_without_a_walk()
    {
        var cluster = new FakeCluster(Nodes((A, "0-8191"), (B, "8192-16383")), Node(A), Node(B))
        {
            ConnectorPrefix = "{t}:",
            Route = slot => slot < 8192 ? A : B,
        };

        var (masters, _) = await SideProbe.MastersAsync(cluster.Database, "app:", Nonce, Ct);

        masters.Should().ContainSingle().Which.EndPoint.Should().Be(HashSlot.Of("{t}") < 8192 ? A : B);
        cluster.Calls.Should().BeLessThanOrEqualTo(6);
    }

    [Fact]
    public async Task A_primary_without_slots_does_not_make_the_probe_walk()
    {
        var cluster = new FakeCluster(Nodes((A, "0-8191"), (B, "8192-16383"), (C, "")), Node(A), Node(B), Node(C))
        {
            Route = slot => slot < 8192 ? A : B,
        };

        var (masters, _) = await SideProbe.MastersAsync(cluster.Database, "app:", Nonce, Ct);

        masters.Select(master => master.EndPoint).Should().Equal(A, B);
        cluster.Calls.Should().Be(2);
    }

    [Fact]
    public async Task A_map_that_leaves_slots_out_is_walked()
    {
        var cluster = new FakeCluster(Nodes((A, "0-8191"), (B, "")), Node(A), Node(B))
        {
            Route = slot => slot < 100 ? A : B,
        };

        var (masters, _) = await SideProbe.MastersAsync(cluster.Database, "app:", Nonce, Ct);

        masters.Should().Equal((A, Key("app:", 0)), (B, Key("app:", 100)));
    }

    [Fact]
    public async Task A_primary_is_asked_about_its_next_ranges_only_until_it_is_found()
    {
        var cluster = new FakeCluster(Nodes((A, "0-99 200-299 400-8191"), (B, "100-199 300-399 8192-16383")), Node(A), Node(B))
        {
            // The first range of A moved to B after the map was read.
            Route = slot => slot < 200 || slot is >= 300 and < 400 || slot >= 8192 ? B : A,
        };

        var (masters, _) = await SideProbe.MastersAsync(cluster.Database, "app:", Nonce, Ct);

        masters.Should().Equal((B, Key("app:", 0)), (A, Key("app:", 200)));
        cluster.Calls.Should().Be(2);
    }

    [Fact]
    public async Task A_stale_map_walks_the_slots_until_every_primary_is_found()
    {
        var cluster = new FakeCluster(Nodes((A, "0-5000"), (B, "5001-10000"), (C, "10001-16383")), Node(Entry), Node(A), Node(B), Node(C))
        {
            Route = slot => slot <= 5000 ? A : slot is >= 6000 and < 7000 ? B : C,
        };

        var (masters, _) = await SideProbe.MastersAsync(cluster.Database, "app:", Nonce, Ct);

        masters.Select(master => master.EndPoint).Should().Equal(A, C, B);
        cluster.Calls.Should().BeGreaterThan(6000);
    }

    [Fact]
    public async Task A_cluster_with_no_configuration_is_walked()
    {
        var cluster = new FakeCluster(null, Node(A), Node(B))
        {
            Route = slot => slot < 100 ? A : B,
        };

        var (masters, _) = await SideProbe.MastersAsync(cluster.Database, "app:", Nonce, Ct);

        masters.Select(master => master.EndPoint).Should().Equal(A, B);
        cluster.Calls.Should().Be(101);
    }

    [Fact]
    public async Task A_primary_that_is_down_is_reported_and_not_asked_for()
    {
        var cluster = new FakeCluster(Nodes((A, "0-8191"), (B, "8192-16383")), Node(Entry, connected: false), Node(A), Node(B, connected: false))
        {
            Route = slot => slot < 8192 ? A : null,
        };

        var (masters, unreachable) = await SideProbe.MastersAsync(cluster.Database, "app:", Nonce, Ct);

        masters.Should().ContainSingle().Which.EndPoint.Should().Be(A);
        unreachable.Should().Equal(B);
        cluster.Calls.Should().Be(1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_generation_has_one_entry_per_primary(bool entryConnected)
    {
        var cluster = new FakeCluster(Nodes((A, "0-8191"), (B, "8192-16383")), Node(Entry, entryConnected, "a"), Node(A, run: "a"), Node(B, run: "b"));

        var generation = await new GenerationReader(_ => cluster.Multiplexer).ReadAsync(RecordSide.Dst, Ct);

        generation.Should().Be(new ServerGeneration("a,b", "a,b"));
    }

    [Fact]
    public async Task The_generation_of_a_cluster_with_no_configuration_is_unknown()
    {
        var cluster = new FakeCluster(null, Node(Entry, run: "a"), Node(A, run: "a"), Node(B, run: "b"));

        (await new GenerationReader(_ => cluster.Multiplexer).ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_generation_without_a_primary_of_the_cluster_is_unknown(bool named)
    {
        var nodes = named ? Nodes((A, "0-8191"), (B, "8192-16383")) : Nodes((A, "0-8191"));
        var cluster = new FakeCluster(nodes, Node(Entry, run: "b"), Node(A, run: "a"));

        (await new GenerationReader(_ => cluster.Multiplexer).ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task The_generation_with_a_primary_down_is_unknown()
    {
        var cluster = new FakeCluster(Nodes((A, "0-8191"), (B, "8192-16383")), Node(A, run: "a"), Node(B, connected: false, "b"));

        (await new GenerationReader(_ => cluster.Multiplexer).ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();
    }

    [Fact]
    public void An_entry_address_that_is_down_does_not_hide_that_every_primary_counts_read_attempts()
    {
        var cluster = new FakeCluster(Nodes((A, "0-16383")), Node(Entry, connected: false), Node(A));

        CutoverStreamGroups.PrimariesCountAttempts(cluster.Database).Should().BeTrue();
    }

    [Fact]
    public void The_clock_check_reads_no_entry_address()
    {
        var cluster = new FakeCluster(Nodes((A, "0-8191"), (B, "8192-16383")), Node(Entry), Node(A), Node(B));

        ClockSkewCheck.Connected(cluster.Multiplexer.GetServers()).Should().Equal(A, B);
    }

    private static string Key(string prefix, int slot) => $"{prefix}probe:{{{SlotTags.For(slot)}}}:{Nonce}";

    private static IServer Node(EndPoint endpoint, bool connected = true, string run = "")
    {
        var server = Substitute.For<IServer>();
        server.EndPoint.Returns(endpoint);
        server.ServerType.Returns(ServerType.Cluster);
        server.IsConnected.Returns(connected);
        server.Version.Returns(new Version(7, 4));
        var info = RedisResult.Create((RedisValue)$"role:master\r\nrun_id:{run}\r\nmaster_replid:{run}\r\n");
        server.ExecuteAsync("INFO", Arg.Any<object[]>()).Returns(Task.FromResult(info));
        return server;
    }

    private static string Nodes(params (EndPoint EndPoint, string Slots)[] primaries) =>
        string.Join('\n', primaries.Select((primary, index) => $"id{index} {primary.EndPoint}@16379 {(index == 0 ? "myself," : string.Empty)}master - 0 0 {index + 1} connected {primary.Slots}".TrimEnd()));

    private sealed class FakeCluster
    {
        public FakeCluster(string? nodes, params IServer[] servers)
        {
            if (nodes is not null)
            {
                const BindingFlags Internal = BindingFlags.NonPublic | BindingFlags.Instance;
                var configuration = (ClusterConfiguration)typeof(ClusterConfiguration).GetConstructors(Internal).Single().Invoke([null, nodes, A]);
                foreach (var server in servers.Where(server => server.IsConnected))
                {
                    server.ClusterConfiguration.Returns(configuration);
                }
            }

            Multiplexer = Substitute.For<IConnectionMultiplexer>();
            Multiplexer.GetServers().Returns(servers);
            EndPoint[] endpoints = [.. servers.Select(server => server.EndPoint)];
            Multiplexer.GetEndPoints(Arg.Any<bool>()).Returns(endpoints);
            Multiplexer.GetServer(Arg.Any<EndPoint>(), Arg.Any<object>()).Returns(call => servers.Single(server => server.EndPoint.Equals(call.Arg<EndPoint>())));
            Database = Substitute.For<IDatabase>();
            Database.Multiplexer.Returns(Multiplexer);
            Database.IdentifyEndpointAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(call =>
            {
                Calls++;
                return Task.FromResult(Route(HashSlot.Of(ConnectorPrefix ?? string.Empty, call.Arg<RedisKey>().ToString())));
            });
            Database.ExecuteAsync("ECHO", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
                .Returns(call => Task.FromResult(Echo(call.Arg<ICollection<object>>())));
        }

        public IConnectionMultiplexer Multiplexer { get; }

        public IDatabase Database { get; }

        public Func<int, EndPoint?> Route { get; init; } = static _ => null;

        public int Calls { get; private set; }

        // The prefix the database puts in front of every key; null for a database whose ECHO is refused, so the prefix is unknown.
        public string? ConnectorPrefix { get; init; } = string.Empty;

        private RedisResult Echo(ICollection<object> arguments) => ConnectorPrefix is { } prefix
            ? RedisResult.Create((RedisValue)(prefix + (string?)(RedisKey)arguments.Single()))
            : throw new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM No permissions to run the 'echo' command");
    }
}
