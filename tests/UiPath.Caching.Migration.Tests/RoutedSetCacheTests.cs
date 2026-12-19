using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.KeyMove;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
using IServer = StackExchange.Redis.IServer;

namespace UiPath.Caching.Migration.Tests;

// The routed set cache with no Redis: a cache the key move names waits for the library, any other is served at once, and every call reaches the path it holds.
public sealed class RoutedSetCacheTests : RouterTestBase
{
    private const string Key = "k";
    private static readonly string[] Items = ["a", "b"];

    private static readonly Dictionary<string, (string Plain, Func<ISetCache, CancellationToken, Task<object?>> Run)> Operations = new(StringComparer.Ordinal)
    {
        ["add one"] = ("AddAsync", async (c, t) => await c.AddAsync(Key, "a", null, t)),
        ["add many"] = ("AddAsync", async (c, t) => await c.AddAsync<string>(Key, Items, null, t)),
        ["add for a while"] = ("AddAsync", async (c, t) => await c.AddAsync<string>(Key, Items, TimeSpan.FromMinutes(1), null, t)),
        ["add until"] = ("AddAsync", async (c, t) => await c.AddAsync<string>(Key, Items, DateTimeOffset.MaxValue, null, t)),
        ["pop one"] = ("PopAsync", async (c, t) => await c.PopAsync<string>(Key, null, t)),
        ["pop many"] = ("PopAsync", async (c, t) => await c.PopAsync<string>(Key, 2, null, t)),
        ["members"] = ("MembersAsync", async (c, t) => await c.MembersAsync<string>(Key, null, t)),
        ["contains item"] = ("ContainsItemAsync", async (c, t) => await c.ContainsItemAsync(Key, "a", t)),
        ["count"] = ("CountAsync", async (c, t) => await c.CountAsync<string>(Key, t)),
        ["remove item"] = ("RemoveItemAsync", async (c, t) => await c.RemoveItemAsync(Key, "a", t)),
        ["remove items"] = ("RemoveItemsAsync", async (c, t) => await c.RemoveItemsAsync<string>(Key, Items, t)),
        ["remove"] = ("RemoveAsync", async (c, t) => await c.RemoveAsync<string>(Key, t)),
        ["contains"] = ("ContainsAsync", async (c, t) => await c.ContainsAsync<string>(Key, t)),
    };

    public static TheoryData<string> Names() => [.. Operations.Keys];

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_cache_no_key_move_names_serves_each_call_from_its_set_cache_at_once(string name)
    {
        var plain = new RecordingSetCache();
        var routed = new RoutedSetCache(NewCore(), Registration(plain), moves: false);
        var (expected, run) = Operations[name];

        var answer = await run(routed, Ct);

        plain.Calls.Should().Equal(expected);
        answer.Should().BeEquivalentTo(await run(new RecordingSetCache(), Ct), "the routed cache returns the set cache's answer");
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_call_on_a_set_no_move_touches_maps_no_key_even_when_the_stack_reserved_a_keyspace(string name)
    {
        var reserved = new StackReservedKeyspace();
        reserved.Reserve("l:queue:");
        var plain = new RecordingSetCache();
        var registration = new RouterSetCacheRegistration { Name = "queue", Group = "g", Cache = plain, RedisKey = key => "l:queue:" + key }.WithReservedKeys(reserved);
        var routed = new RoutedSetCache(NewCore(), registration, moves: false);
        var (expected, run) = Operations[name];

        await run(routed, Ct);

        plain.Calls.Should().Equal(expected);
    }

    [Fact]
    public async Task A_set_cache_on_the_destination_whose_keys_can_fall_in_the_reserved_keyspace_stops_the_start()
    {
        var destination = ConnectorTo("dest:1");
        var sets = Sets(("queue", RedisSet(destination), key => "ns:caching:meta:" + key));

        var start = () => Require(sets, destination, string.Empty);

        await start.Should().ThrowAsync<InvalidOperationException>().WithMessage("*'queue'*ns:caching:meta:*");
    }

    [Theory]
    [InlineData("", "l:queue:")]
    [InlineData("dst:", "l:queue:")]
    [InlineData("dst:", "x:")]
    public async Task A_set_cache_on_the_destination_with_keys_beside_the_reserved_keyspace_starts(string destinationPrefix, string keyPrefix)
    {
        var destination = ConnectorTo("dest:1");
        var sets = Sets(("queue", RedisSet(destination), key => keyPrefix + key));

        var start = () => Require(sets, destination, destinationPrefix);

        await start.Should().NotThrowAsync();
    }

    [Fact]
    public async Task A_set_cache_on_the_destination_with_a_key_map_that_adds_no_prefix_can_reach_the_reserved_keyspace_under_the_destinations_prefix()
    {
        var destination = ConnectorTo("dest:1");
        var sets = Sets(("queue", RedisSet(destination), key => key));

        var start = () => Require(sets, destination, "dst:");

        await start.Should().ThrowAsync<InvalidOperationException>().WithMessage("*'queue'*");
    }

    [Fact]
    public async Task A_set_cache_on_a_server_proved_apart_is_never_asked_for_its_prefix()
    {
        var sets = Sets(("queue", RedisSet(ConnectorTo("other:1")), key => key));

        var start = () => Require(sets, ConnectorTo("dest:1"), string.Empty, Identities(("dest:1", "u1", "r1"), ("other:1", "u2", "r2")), (_, _) => throw new TimeoutException("no prefix"));

        await start.Should().NotThrowAsync();
    }

    [Fact]
    public async Task A_set_cache_on_another_database_index_of_the_destinations_server_starts()
    {
        var sets = Sets(("queue", RedisSet(ConnectorTo("dest:1", databaseIndex: 4)), key => key));

        var start = () => Require(sets, ConnectorTo("dest:1"), string.Empty, Identities(("dest:1", "u1", "r1")), (_, _) => throw new TimeoutException("no prefix"));

        await start.Should().NotThrowAsync();
    }

    [Theory]
    [InlineData("", true)]
    [InlineData("x:", false)]
    public async Task A_set_cache_on_a_connector_that_reaches_the_destinations_server_is_judged_by_the_prefix_its_connection_applies(string setPrefix, bool refused)
    {
        // The same physical key can be named by another text through another connector: with no prefix, this one's "ns:caching:meta:" is the destination's.
        var sets = Sets(("queue", RedisSet(ConnectorTo("dest:1")), key => "ns:caching:meta:" + key));

        var start = () => Require(sets, ConnectorTo("dest:1"), string.Empty, readPrefix: (_, _) => Task.FromResult(setPrefix));

        if (refused)
        {
            await start.Should().ThrowAsync<InvalidOperationException>().WithMessage("*'queue'*");
        }
        else
        {
            await start.Should().NotThrowAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_set_cache_whose_connector_prefix_cannot_be_read_counts_as_reaching_the_reserved_keyspace_unless_its_server_is_proved_apart(bool apart)
    {
        var other = ConnectorTo("other:1");
        var sets = Sets(("queue", RedisSet(other), key => "l:queue:" + key));
        var identities = Identities(("dest:1", "u1", "r1"), ("other:1", apart ? "u2" : "u1", apart ? "r2" : "r9"));

        var start = () => Require(sets, ConnectorTo("dest:1"), string.Empty, identities, (_, _) => throw new InvalidOperationException("opaque"));

        if (apart)
        {
            await start.Should().NotThrowAsync();
        }
        else
        {
            await start.Should().ThrowAsync<InvalidOperationException>().WithMessage("*'queue'*cannot be read*");
        }
    }

    [Fact]
    public async Task A_set_cache_whose_server_identity_cannot_be_read_counts_as_the_destinations()
    {
        var sets = Sets(("queue", RedisSet(ConnectorTo("other:1")), key => key));

        var start = () => Require(sets, ConnectorTo("dest:1"), string.Empty, (_, _) => throw new TimeoutException("no INFO"), (_, _) => Task.FromResult(string.Empty));

        await start.Should().ThrowAsync<InvalidOperationException>().WithMessage("*'queue'*");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_set_cache_with_a_memory_tier_over_the_destinations_redis_is_checked_as_the_redis_beneath_it(bool refused)
    {
        var destination = ConnectorTo("dest:1");
        var layered = Layered(refused ? RedisSet(destination) : new RecordingSetCache());
        var sets = Sets(("queue", layered, key => "ns:caching:meta:" + key));

        var start = () => Require(sets, destination, string.Empty);

        if (refused)
        {
            await start.Should().ThrowAsync<InvalidOperationException>().WithMessage("*'queue'*");
        }
        else
        {
            await start.Should().NotThrowAsync("a memory tier over no Redis reaches no keyspace");
        }
    }

    [Fact]
    public async Task A_set_cache_with_no_redis_behind_it_is_not_checked()
    {
        var sets = Sets(("queue", new RecordingSetCache(), key => key));

        var start = () => Require(sets, ConnectorTo("dest:1"), string.Empty);

        await start.Should().NotThrowAsync();
    }

    [Fact]
    public void The_sets_the_start_checks_are_the_ones_no_move_touches()
    {
        var builder = new RouterBuilder()
            .AddSet(new RouterSetCacheRegistration { Name = "moving", Group = "g", Cache = new RecordingSetCache(), RedisKey = key => key })
            .AddSet(new RouterSetCacheRegistration { Name = "still", Group = "other", Cache = new RecordingSetCache(), RedisKey = key => key });
        builder.InstanceMoveGroups.Add("g");

        builder.NonMovingSets().Select(set => set.Name).Should().Equal("still");
    }

    [Fact]
    public async Task A_probe_that_blocks_before_it_returns_a_task_is_still_held_to_its_bound()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var match = new ServerMatch(
            _ =>
            {
                entered.Set();
                release.Wait(TimeSpan.FromSeconds(30), CancellationToken.None);
                return Task.FromResult(false);
            },
            clock,
            TimeSpan.FromMinutes(1),
            TimeSpan.FromSeconds(15),
            TimeSpan.FromSeconds(10),
            _ => { });

        var refresh = match.RefreshAsync();
        entered.Wait(TimeSpan.FromSeconds(10), Ct).Should().BeTrue();
        clock.Advance(TimeSpan.FromSeconds(11));
        try
        {
            await refresh.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        }
        finally
        {
            release.Set();
        }

        match.Serves.Should().BeTrue("a probe that did not finish in its bound proves nothing");
    }
    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_cache_the_key_move_names_refuses_each_call_until_the_library_is_up(string name)
    {
        var plain = new RecordingSetCache();
        var routed = new RoutedSetCache(NewCore(), Registration(plain), moves: true);

        await FluentActions.Awaiting(() => Operations[name].Run(routed, Ct)).Should().ThrowAsync<CacheUnavailableException>().WithMessage("*'queue'*not ready*");

        plain.Calls.Should().BeEmpty();
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_cache_the_library_binds_with_no_key_move_serves_each_call_from_its_set_cache(string name)
    {
        var plain = new RecordingSetCache();
        var routed = new RoutedSetCache(NewCore(), Registration(plain), moves: true);
        routed.Prepare(Parts(new FakeMigrationCache())).Commit();
        var (expected, run) = Operations[name];

        await run(routed, Ct);

        routed.Library.Should().BeSameAs(plain, "without a key move plane there is no drain switch");
        plain.Calls.Should().Equal(expected);
    }

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_cache_of_an_instance_move_group_refuses_each_call_until_the_library_attaches_and_after_a_start_that_failed(string name)
    {
        var plain = new RecordingSetCache();
        var routed = new RoutedSetCache(NewCore(), Registration(plain), moves: false, instanceMove: true);

        await FluentActions.Awaiting(() => Operations[name].Run(routed, Ct)).Should().ThrowAsync<CacheUnavailableException>();
        routed.Prepare(Parts(new FakeMigrationCache())).Dispose();
        await FluentActions.Awaiting(() => Operations[name].Run(routed, Ct)).Should().ThrowAsync<CacheUnavailableException>();

        plain.Calls.Should().BeEmpty();
    }

    [Fact]
    public async Task The_builder_closes_a_set_cache_whose_group_has_an_instance_move()
    {
        var plain = new RecordingSetCache();
        var builder = new RouterBuilder().AddSet(Registration(plain));
        builder.InstanceMoveGroups.Add("g");
        await using var router = new Router(NewCore(), builder.Registrations);

        await FluentActions.Awaiting(async () => await router.GetSet("queue").CountAsync<string>(Key, Ct)).Should().ThrowAsync<CacheUnavailableException>();

        plain.Calls.Should().BeEmpty();
    }

    [Fact]
    public async Task An_attachment_takes_effect_only_once_committed()
    {
        var routed = new RoutedSetCache(NewCore(), Registration(new RecordingSetCache()), moves: true);
        routed.IsSubscribed.Should().BeFalse();

        routed.Prepare(Parts(new FakeMigrationCache())).Dispose();
        routed.IsSubscribed.Should().BeFalse();
        await FluentActions.Awaiting(async () => await routed.CountAsync<string>(Key, Ct)).Should().ThrowAsync<CacheUnavailableException>();

        using (var attachment = routed.Prepare(Parts(new FakeMigrationCache())))
        {
            attachment.Commit();
        }

        routed.IsSubscribed.Should().BeTrue();
    }

    [Fact]
    public async Task A_set_cache_keeps_nothing_local_and_has_no_topic_retry_or_clear()
    {
        var plain = new RecordingSetCache();
        using var routed = new RoutedSetCache(NewCore(), Registration(plain), moves: false);

        routed.Name.Should().Be(plain.Name);
        routed.Topic.Should().BeNull();
        routed.PendingKeys().Should().BeEmpty();
        await routed.WhenPendingSettledAsync();
        await routed.StopRetriesAsync();
        await routed.FlushAsync();
        await routed.InvalidateAsync();
        routed.WarnRetriesInFlight();
        routed.ResetLocal();
        routed.EvictLocal(Key);
        await FluentActions.Awaiting(async () => await routed.ClearAsync(Ct)).Should().ThrowAsync<NotSupportedException>().WithMessage("*RemoveAsync*");
        plain.Calls.Should().BeEmpty();
    }

    private static RouterSetCacheRegistration Registration(ISetCache cache) => new()
    {
        Name = "queue",
        Group = "g",
        Cache = cache,
        RedisKey = key => "l:queue:" + key,
    };

    private static (string Name, ISetCache Cache, Func<string, string> RedisKey)[] Sets(params (string Name, ISetCache Cache, Func<string, string> RedisKey)[] sets) => sets;

    // The identities by "host:port", as the server of each endpoint answers them.
    private static Func<IServer, CancellationToken, Task<ServerGeneration?>> Identities(params (string Endpoint, string Run, string Replication)[] servers) =>
        (server, _) => Task.FromResult<ServerGeneration?>(servers.Where(known => known.Endpoint == server.EndPoint.ToString()!.Replace("Unspecified/", string.Empty, StringComparison.Ordinal)).Select(known => new ServerGeneration(known.Run, known.Replication)).Single());

    private static IRedisConnector ConnectorTo(string endpoint, int databaseIndex = 0)
    {
        var point = StackExchange.Redis.EndPointCollection.TryParse(endpoint)!;
        var server = Substitute.For<StackExchange.Redis.IServer>();
        server.EndPoint.Returns(point);
        var mux = Substitute.For<StackExchange.Redis.IConnectionMultiplexer>();
        mux.GetEndPoints(Arg.Any<bool>()).Returns([point]);
        mux.GetServer(point, Arg.Any<object>()).Returns(server);
        var database = Substitute.For<StackExchange.Redis.IDatabase>();
        database.Multiplexer.Returns(mux);
        database.Database.Returns(databaseIndex);
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(database);
        return connector;
    }
    private Task Require(
        IEnumerable<(string Name, ISetCache Cache, Func<string, string> RedisKey)> sets,
        IRedisConnector destination,
        string destinationPrefix,
        Func<IServer, CancellationToken, Task<ServerGeneration?>>? identity = null,
        Func<IRedisConnector, CancellationToken, Task<string>>? readPrefix = null) =>
        SetKeyspaceCheck.RequireApartAsync(sets, destination, destinationPrefix, "ns:caching:meta:", Clock, identity ?? Identities(("dest:1", "u1", "r1"), ("other:1", "u1", "r1")), NullLogger.Instance, Ct, readPrefix);

    private MultilayerSetCache Layered(ISetCache inner) => new("queue", inner, Substitute.For<IMemoryCacheFactory>(), Substitute.For<ISerializerProxy<byte[]>>(), Substitute.For<IMultilayerSetCacheOptions>(), Clock);

    private RedisSetCache RedisSet(IRedisConnector connector) => new(
        connector,
        Substitute.For<ISerializerProxy<byte[]>>(),
        Substitute.For<IResiliencePipelineProvider>(),
        Substitute.For<ICachingTelemetryProvider>(),
        new RedisCacheOptions(),
        new CacheOptions { KeyNamespace = "ns" },
        new RedisSetCacheOptions(),
        Substitute.For<ICachePolicyFactory>(),
        Clock,
        NullLogger<RedisSetCache>.Instance);

    private RouterCore NewCore() => new(Clock, TestSettings.Of(_ => true), NullLogger.Instance);
}
