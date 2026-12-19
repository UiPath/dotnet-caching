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
    public async Task A_call_on_a_set_served_on_the_destination_that_maps_to_a_reserved_key_is_refused_before_it_reaches_the_cache(string name)
    {
        var destination = Substitute.For<IRedisConnector>();
        var reserved = new StackReservedKeyspace();
        reserved.Reserve("l:queue:", destination);
        var routed = new RoutedSetCache(NewCore(), Registration(RedisSet(destination)).WithReservedKeys(reserved), moves: false);

        await FluentActions.Awaiting(() => Operations[name].Run(routed, Ct)).Should().ThrowAsync<InvalidOperationException>().WithMessage("*'queue'*l:queue:*");
    }
    [Fact]
    public async Task A_factory_built_set_served_on_the_destination_is_refused_a_reserved_key()
    {
        var destination = Substitute.For<IRedisConnector>();
        var builder = new RouterBuilder().AddSet(new RouterSetCacheRegistration { Name = "queue", Group = "g", RedisKey = key => "l:queue:" + key }, _ => RedisSet(destination));
        builder.ReserveKeys("l:queue:", destination);
        builder.ResolveSets(new ServiceCollection().BuildServiceProvider());
        await using var router = new Router(NewCore(), builder.Registrations);

        await FluentActions.Awaiting(async () => await router.GetSet("queue").CountAsync<string>(Key, Ct)).Should().ThrowAsync<InvalidOperationException>().WithMessage("*'queue'*l:queue:*");
    }

    [Fact]
    public async Task A_set_on_an_unprefixed_connector_is_refused_a_key_that_is_physically_in_the_destinations_reserved_keyspace()
    {
        // The destination applies "dst:", this connector none: its key "dst:l:queue:k" is the physical key "dst:l:queue:k" the maintainer keeps its hashes under.
        var destination = ConnectorTo("dest:1");
        var reserved = new StackReservedKeyspace();
        reserved.Reserve("l:queue:", destination, "dst:");
        var registration = new RouterSetCacheRegistration { Name = "queue", Group = "g", Cache = RedisSet(ConnectorTo("other:1")), RedisKey = key => "dst:l:queue:" + key }.WithReservedKeys(reserved);
        var routed = new RoutedSetCache(NewCore(), registration, moves: false);

        await FluentActions.Awaiting(async () => await routed.RemoveAsync<string>(Key, Ct)).Should().ThrowAsync<InvalidOperationException>().WithMessage("*'queue'*l:queue:*");
    }

    [Fact]
    public async Task A_set_on_the_destination_is_not_refused_a_key_that_only_reads_as_reserved_without_the_destinations_prefix()
    {
        var destination = ConnectorTo("dest:1");
        var reserved = new StackReservedKeyspace();
        reserved.Reserve("l:queue:", destination, "dst:");
        var registration = new RouterSetCacheRegistration { Name = "queue", Group = "g", Cache = RedisSet(destination), RedisKey = key => "x:" + key }.WithReservedKeys(reserved);
        var routed = new RoutedSetCache(NewCore(), registration, moves: false);

        (await Record.ExceptionAsync(async () => await routed.CountAsync<string>(Key, Ct))).Should().BeNull();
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
    [Fact]
    public async Task A_set_served_on_another_connection_that_is_not_proved_apart_is_refused_a_reserved_looking_key()
    {
        var builder = new RouterBuilder().AddSet(Registration(RedisSet(Substitute.For<IRedisConnector>())));
        builder.ReserveKeys("l:queue:", Substitute.For<IRedisConnector>());
        await using var router = new Router(NewCore(), builder.Registrations);

        async Task Act() => await router.GetSet("queue").CountAsync<string>(Key, Ct);

        (await Record.ExceptionAsync(Act)).Should().BeOfType<InvalidOperationException>("a connector that cannot say which server it reaches may reach the destination's, so the guard applies");
    }

    [Theory]
    [InlineData("u1", "r1", "u2", "r2", false)]
    [InlineData("u1", "r1", "u1", "r9", true)]
    [InlineData("u1", "r1", "u9", "r1", true)]
    [InlineData(null, null, "u2", "r2", true)]
    public async Task A_set_on_another_connector_is_free_of_the_reserved_keyspace_only_once_a_probe_proved_the_servers_apart(string? runA, string? replA, string? runB, string? replB, bool guarded)
    {
        var destination = ConnectorTo("dest:1");
        var other = ConnectorTo("other:1");
        var identities = new Dictionary<string, ServerGeneration?> { ["dest:1"] = runA is null ? null : new(runA, replA!), ["other:1"] = new(runB!, replB!) };
        var reserved = new StackReservedKeyspace { ReadIdentity = (server, _) => Task.FromResult(identities[server.EndPoint.ToString()!.Replace("Unspecified/", string.Empty, StringComparison.Ordinal)]) };
        reserved.Reserve("l:queue:", destination);
        var set = RedisSet(other);

        reserved.Serves(set).Should().BeTrue("nothing has been proved yet");
        await reserved.SettleAsync(set);

        reserved.Serves(set).Should().Be(guarded);
    }

    [Fact]
    public async Task A_set_on_another_database_of_the_same_server_is_free_of_the_reserved_keyspace()
    {
        var destination = ConnectorTo("dest:1");
        var other = ConnectorTo("dest:1", databaseIndex: 4);
        var reserved = new StackReservedKeyspace { ReadIdentity = (_, _) => Task.FromResult<ServerGeneration?>(new("u1", "r1")) };
        reserved.Reserve("l:queue:", destination);
        var set = RedisSet(other);

        await reserved.SettleAsync(set);

        reserved.Serves(set).Should().BeFalse("the maintainer writes in another database, so no key of the set can collide with its keys");
    }

    [Fact]
    public async Task A_probe_that_fails_leaves_a_set_on_another_connector_guarded()
    {
        var reserved = new StackReservedKeyspace { ReadIdentity = (_, _) => throw new TimeoutException("no INFO") };
        reserved.Reserve("l:queue:", ConnectorTo("dest:1"));
        var set = RedisSet(ConnectorTo("other:1"));

        await reserved.SettleAsync(set);

        reserved.Serves(set).Should().BeTrue();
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
