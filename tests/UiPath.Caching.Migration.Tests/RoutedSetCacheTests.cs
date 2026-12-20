using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.KeyMove;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;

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
    public void A_set_cache_on_the_destinations_own_connector_stops_the_start_even_with_the_assertion()
    {
        var destination = ConnectorTo("dest:1");

        var start = () => Require(Sets(("queue", RedisSet(destination))), destination);

        start.Should().Throw<InvalidOperationException>().WithMessage("*'queue'*reaches*destination*");
    }

    [Fact]
    public void A_redis_set_cache_stops_the_start_without_the_assertion_and_opens_no_connection()
    {
        var other = ConnectorTo("other:1");

        var start = () => Require(Sets(("queue", RedisSet(other))), ConnectorTo("dest:1"), isolated: false);

        start.Should().Throw<InvalidOperationException>().WithMessage("*'queue'*DestinationIsolated*");
        other.ReceivedCalls().Should().NotContain(call => call.GetMethodInfo().Name == nameof(IRedisConnector.ConnectAsync));
    }

    [Theory]
    [InlineData("dest:1", 0, true)]
    [InlineData("dest:1", 4, true)]
    [InlineData("other:1", 0, false)]
    [InlineData("other:1", 3, false)]
    public void With_the_assertion_a_set_cache_is_refused_only_on_an_identical_configured_endpoint_whatever_the_database_index(string endpoint, int database, bool refused)
    {
        var start = () => Require(Sets(("queue", RedisSet(ConnectorTo(endpoint, database)))), ConnectorTo("dest:1"));

        if (refused)
        {
            start.Should().Throw<InvalidOperationException>().WithMessage("*'queue'*");
        }
        else
        {
            start.Should().NotThrow("only an identical configured endpoint is evidence; the operator guarantees the rest");
        }
    }

    [Fact]
    public void One_endpoint_in_common_among_several_is_an_identical_configured_endpoint()
    {
        var start = () => Require(Sets(("queue", RedisSet(ConnectorTo(0, "a:1", "shared:1")))), ConnectorTo(0, "shared:1", "b:1"));

        start.Should().Throw<InvalidOperationException>().WithMessage("*'queue'*");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_connector_that_lists_no_endpoint_or_cannot_list_them_gives_no_evidence(bool throws)
    {
        var set = ConnectorTo("dest:1");
        if (throws)
        {
            set.GetEndPoints(Arg.Any<bool>()).Returns(_ => throw new InvalidOperationException("no list"));
        }
        else
        {
            set.GetEndPoints(Arg.Any<bool>()).Returns([]);
        }

        var start = () => Require(Sets(("queue", RedisSet(set))), ConnectorTo("dest:1"));

        start.Should().NotThrow();
    }

    [Theory]
    [InlineData("replica:1", "set:1", "dest:1", false)]
    [InlineData("shared:1", "set:1", "dest:1", false)]
    [InlineData("a:1", "shared:1", "shared:1", true)]
    public void Only_the_configured_endpoints_count_not_those_discovered_from_the_topology(string discoveredByBoth, string setConfigured, string destinationConfigured, bool refused)
    {
        var set = ConnectorTo(setConfigured);
        var destination = ConnectorTo(destinationConfigured);
        var discovered = StackExchange.Redis.EndPointCollection.TryParse(discoveredByBoth)!;
        set.GetEndPoints(false).Returns([StackExchange.Redis.EndPointCollection.TryParse(setConfigured)!, discovered]);
        destination.GetEndPoints(false).Returns([StackExchange.Redis.EndPointCollection.TryParse(destinationConfigured)!, discovered]);

        var start = () => Require(Sets(("queue", RedisSet(set))), destination);

        if (refused)
        {
            start.Should().Throw<InvalidOperationException>().WithMessage("*'queue'*");
        }
        else
        {
            start.Should().NotThrow("a replica both configurations discover is not an endpoint they share");
        }
    }

    [Theory]
    [InlineData(0, 0, true)]
    [InlineData(6379, 6379, true)]
    [InlineData(0, 6379, false)]
    [InlineData(6379, 0, false)]
    [InlineData(0, 6380, false)]
    public void A_port_not_resolved_matches_only_another_port_not_resolved_when_endpoints_are_compared(int setPort, int destinationPort, bool refused)
    {
        var set = ConnectorTo("set:1");
        var destination = ConnectorTo("dest:1");
        set.GetEndPoints(Arg.Any<bool>()).Returns([new System.Net.DnsEndPoint("Redis-A", setPort)]);
        destination.GetEndPoints(Arg.Any<bool>()).Returns([new System.Net.DnsEndPoint("redis-a", destinationPort)]);

        var start = () => Require(Sets(("queue", RedisSet(set))), destination);

        if (refused)
        {
            start.Should().Throw<InvalidOperationException>().WithMessage("*'queue'*");
        }
        else
        {
            start.Should().NotThrow();
        }
    }

    [Theory]
    [InlineData("app:1", "dest:1", true)]
    [InlineData("app:1", "dest:2", false)]
    public void A_set_on_a_separate_server_still_needs_the_application_and_destination_to_differ(string applicationEndpoint, string destinationEndpoint, bool refused)
    {
        var application = ConnectorTo(applicationEndpoint);
        var destination = ConnectorTo(destinationEndpoint);
        if (refused)
        {
            application.GetEndPoints(Arg.Any<bool>()).Returns([StackExchange.Redis.EndPointCollection.TryParse(destinationEndpoint)!]);
        }

        var start = () => SetKeyspaceCheck.RequireIsolated(Sets(("queue", RedisSet(ConnectorTo("other:1")))), true, destination, application);

        if (refused)
        {
            start.Should().Throw<InvalidOperationException>().WithMessage("*application's connector*");
        }
        else
        {
            start.Should().NotThrow();
        }
    }

    [Fact]
    public void A_missing_assertion_is_refused_before_the_application_and_destination_are_compared()
    {
        var application = ConnectorTo("dest:1");

        var start = () => SetKeyspaceCheck.RequireIsolated(Sets(("queue", RedisSet(ConnectorTo("other:1")))), false, ConnectorTo("dest:1"), application);

        start.Should().Throw<InvalidOperationException>().WithMessage("*'queue'*DestinationIsolated*");
    }

    [Fact]
    public void The_check_reads_no_live_connection_and_no_server()
    {
        var set = ConnectorTo("other:1");

        Require(Sets(("queue", RedisSet(set))), ConnectorTo("dest:1"));

        set.ReceivedCalls().Should().NotContain(call => call.GetMethodInfo().Name == nameof(IRedisConnector.ConnectAsync));
        set.Database.Multiplexer.ReceivedCalls().Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_set_cache_with_a_memory_tier_is_checked_as_the_redis_beneath_it(bool onDestination)
    {
        var layered = Layered(onDestination ? RedisSet(ConnectorTo("dest:1")) : new RecordingSetCache());

        var start = () => Require(Sets(("queue", layered)), ConnectorTo("dest:1"));

        if (onDestination)
        {
            start.Should().Throw<InvalidOperationException>().WithMessage("*'queue'*");
        }
        else
        {
            start.Should().NotThrow("a memory tier over no Redis reaches no server");
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_set_cache_with_no_redis_behind_it_is_never_gated(bool isolated)
    {
        var start = () => Require(Sets(("queue", new RecordingSetCache())), ConnectorTo("dest:1"), isolated: isolated);

        start.Should().NotThrow();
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

    [Theory]
    [MemberData(nameof(Names))]
    public async Task A_memory_only_set_is_served_at_once_under_a_named_destination(string name)
    {
        var plain = new RecordingSetCache();
        var builder = new RouterBuilder().AddSet(Registration(plain));
        builder.SetsWaitForLibrary = true;
        await using var router = new Router(NewCore(), builder.Registrations);

        await Operations[name].Run(router.GetSet("queue"), Ct);

        plain.Calls.Should().Equal([Operations[name].Plain], "a set with no Redis behind it never reaches the destination, so it waits for no check");
    }

    [Fact]
    public async Task A_redis_set_no_move_touches_is_closed_until_the_start_check_passes()
    {
        var builder = new RouterBuilder().AddSet(Registration(RedisSet(ConnectorTo("other:1"))));
        builder.SetsWaitForLibrary = true;
        await using var router = new Router(NewCore(), builder.Registrations);
        var set = router.GetSet("queue");

        await FluentActions.Awaiting(async () => await set.CountAsync<string>(Key, Ct)).Should().ThrowAsync<CacheUnavailableException>().WithMessage("*'queue'*not ready*");

        ((IRouterParticipant)set).Prepare(Parts(new FakeMigrationCache())).Commit();

        ((RoutedSetCache)set).Library.Should().NotBeNull("the start check has passed");
    }

    [Fact]
    public void A_builder_serves_one_service_provider_and_refuses_a_second()
    {
        var builder = new RouterBuilder();
        var first = new ServiceCollection().BuildServiceProvider();
        var second = new ServiceCollection().BuildServiceProvider();

        builder.BindTo(first);
        builder.BindTo(first);

        builder.Invoking(b => b.BindTo(second)).Should().Throw<InvalidOperationException>().WithMessage("*one service provider*new service collection*");
    }

    [Fact]
    public void A_reserved_keyspace_is_let_go_when_a_later_attempt_reserves_nothing()
    {
        var reserved = new StackReservedKeyspace();
        reserved.Reserve("ns:meta:");
        reserved.Holds("ns:meta:lock").Should().BeTrue();

        reserved.Reserve(null);

        reserved.Holds("ns:meta:lock").Should().BeFalse();
    }

    [Fact]
    public void The_quarantine_keys_of_a_prefixed_destination_are_probed_when_the_scan_pattern_names_the_prefix()
    {
        var keys = new MaintainerKeys("lock", stream => "q$" + stream + "$", (prefix, stream) => GlobPatterns.Matches("{d}:*", prefix + stream));

        RouterServiceCollectionExtensions.MaintainerProbeKeys(keys, ["st:a"], "{d}:").Should().Equal("lock", "q$st:a$");
        RouterServiceCollectionExtensions.MaintainerProbeKeys(keys, ["st:a"], string.Empty).Should().Equal("lock");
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

    private static (string Name, ISetCache Cache)[] Sets(params (string Name, ISetCache Cache)[] sets) => sets;

    // A connector whose connection reaches several servers.
    private static IRedisConnector ConnectorTo(int databaseIndex, params string[] endpoints)
    {
        var points = endpoints.Select(endpoint => StackExchange.Redis.EndPointCollection.TryParse(endpoint)!).ToArray();
        var mux = Substitute.For<StackExchange.Redis.IConnectionMultiplexer>();
        mux.GetEndPoints(Arg.Any<bool>()).Returns(points);
        foreach (var point in points)
        {
            var server = Substitute.For<StackExchange.Redis.IServer>();
            server.EndPoint.Returns(point);
            mux.GetServer(point, Arg.Any<object>()).Returns(server);
        }

        var database = Substitute.For<StackExchange.Redis.IDatabase>();
        database.Multiplexer.Returns(mux);
        database.Database.Returns(databaseIndex);
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(database);
        connector.GetEndPoints(Arg.Any<bool>()).Returns(points);
        return connector;
    }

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
        connector.GetEndPoints(Arg.Any<bool>()).Returns([point]);
        return connector;
    }
    private static void Require(IEnumerable<(string Name, ISetCache Cache)> sets, IRedisConnector destination, bool isolated = true) =>
        SetKeyspaceCheck.RequireIsolated(sets, isolated, destination);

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
