using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;
using static UiPath.Caching.Migration.Tests.KeyMove.MovingCacheCalls;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A node whose cutover setting is off joins a group at each stage of its key move: the stored state alone keeps it on the library path.</summary>
[Collection("RedisIntegration")]
public sealed class KeyMoveStageRouteTests(RedisFixture fixture)
{
    private const string Skip = "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.";

    // The routers of this class advertise the key move, and the node list is one hash for every application on a database, so they get a database of their own.
    private const int Database = 4;

    private const string DeadConnection = "127.0.0.1:1,abortConnect=false,connectTimeout=100";

    private static readonly TimeSpan AlertAfter = TimeSpan.FromSeconds(60);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private string Endpoint => $"{fixture.ConnectionString},defaultDatabase={Database}";

    [Fact]
    public async Task A_node_that_joins_a_finished_move_with_its_cutover_setting_off_writes_only_standard_keys()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, mixed: true);
        await EnterAsync(host, "S5", "fwd");

        await host.RestartWithCutoverOffAsync();

        foreach (var cache in Caches)
        {
            (await SetValueAsync(host, cache, "fresh", 1)).Should().BeTrue();
            (await SetValueAsync(host, cache, "gone", 2)).Should().BeTrue();
            (await RemoveValueAsync(host, cache, "gone")).Should().BeTrue();
            (await ReadValueAsync(host, cache, "fresh")).Should().Be(1);
            (await host.KeysOfAsync(cache, MoveSide.InPlace)).Should().BeEmpty($"no other node reads an in-place row of {cache} any more");
            (await host.KeysOfAsync(cache, MoveSide.Standard)).Should().Equal(host.KeyOf(cache, MoveSide.Standard, "fresh"));
        }

        host.SourceCalls.Should().Be(0);
        host.Alerts.Should().NotContain(alert => alert.Code == "cutover_setting_missing", "the setting may only be late");
        host.Clock.Advance(AlertAfter);
        host.Cutovers.EvaluateCutovers();
        await ClusterKit.UntilAsync(() => Task.FromResult(host.Alerts.Any(alert => alert.Code == "cutover_setting_missing")));
        host.Alerts.Where(alert => alert.Code == "cutover_setting_missing").Should().ContainSingle().Which.Group.Should().Be(MovingCacheHost.Group);
    }

    [Theory]
    [InlineData("S1", "fwd")]
    [InlineData("S2", "fwd")]
    [InlineData("S3", "fwd")]
    [InlineData("S4", "fwd")]
    [InlineData("S1", "rev")]
    [InlineData("S3", "rev")]
    [InlineData("S4", "rev")]
    public async Task A_node_that_joins_a_move_under_way_with_its_cutover_setting_off_never_calls_the_older_client(string state, string direction)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, mixed: true);
        await EnterAsync(host, state, direction);

        await host.RestartWithCutoverOffAsync();

        foreach (var cache in Caches)
        {
            if ((state, direction) is ("S2", "fwd") or ("S1", "rev") && cache is MovingCacheHost.CacheId or MovingCacheHost.KeptRowsId)
            {
                // A cache without an origin closes its writes in these stages, whatever the settings say.
                (await SetValueAsync(host, cache, "fresh", 1)).Should().BeFalse();
                continue;
            }

            (await SetValueAsync(host, cache, "fresh", 1)).Should().BeTrue($"{cache} takes a write at {state} {direction}");
            (await ReadValueAsync(host, cache, "fresh")).Should().Be(1);
            if (state is "S3" or "S4")
            {
                var (owner, other) = direction == "fwd" ? (MoveSide.Standard, MoveSide.InPlace) : (MoveSide.InPlace, MoveSide.Standard);
                (await host.Db.KeyExistsAsync(host.KeyOf(cache, owner, "fresh")).WaitAsync(Ct)).Should().BeTrue();
                (await host.Db.KeyExistsAsync(host.KeyOf(cache, other, "fresh")).WaitAsync(Ct)).Should().BeFalse($"{cache} has one row on the side that owns the data");
            }
        }

        host.SourceCalls.Should().Be(0);
    }

    [Fact]
    public async Task A_node_with_its_cutover_setting_off_uses_the_older_client_while_the_group_is_at_off()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, mixed: true);

        await host.RestartWithCutoverOffAsync();

        (await SetValueAsync(host, MovingCacheHost.CacheId, "fresh", 1)).Should().BeTrue();
        host.SourceCalls.Should().Be(1);
        host.Clock.Advance(AlertAfter);
        host.Cutovers.EvaluateCutovers();
        host.Alerts.Should().NotContain(alert => alert.Code == "cutover_setting_missing");
    }

    // The key move read the later stage and this router did not, as its passes are further apart; then Redis was restored to an older copy.
    [Fact]
    public async Task An_off_that_the_key_move_refuses_as_older_does_not_open_the_older_client()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, mixed: true);
        await EnterAsync(host, "S1", "fwd");
        await host.RestartWithCutoverOffAsync();
        var seen = await host.StateAsync();
        await host.PutStateAsync("S5", "fwd", seen.Ep + 2);
        await host.ReadStateAsync();

        await host.PutStateAsync("S0", "none", seen.Ep + 1);
        await host.Cutovers.RefreshAsync(Ct);
        await host.Cutovers.RefreshAsync(Ct);

        host.Cutovers.GroupFor(MovingCacheHost.Group).Moving.Should().BeTrue("the node and its router follow one state");
    }

    // The move began and its record was lost between two passes of the router.
    [Fact]
    public async Task A_lost_record_does_not_open_the_older_client_once_the_key_move_read_a_stage_that_is_not_off()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, mixed: true);
        await host.RestartWithCutoverOffAsync();
        var ep = (await host.StateAsync()).Ep;
        await host.Cutovers.RefreshAsync(Ct);
        host.Cutovers.GroupFor(MovingCacheHost.Group).Applied.Should().BeFalse("the group is at off");
        await host.PutStateAsync("S3", "fwd", ep + 1);
        await host.ReadStateAsync();

        await host.LoseStateAsync();
        await host.Cutovers.RefreshAsync(Ct);

        host.Cutovers.GroupFor(MovingCacheHost.Group).Moving.Should().BeTrue("the node knows that the move is not at off");
    }

    // The key move and the router read the state on their own, so either may be the one that saw the off.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_group_whose_way_back_to_off_was_followed_is_not_held_again_when_the_record_is_lost(bool keyMoveReadOff)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, mixed: true);
        await host.RestartWithCutoverOffAsync();
        var ep = (await host.StateAsync()).Ep;
        await host.PutStateAsync("S4", "rev", ep + 1);
        await host.ReadStateAsync();
        await host.Cutovers.RefreshAsync(Ct);
        var group = host.Cutovers.GroupFor(MovingCacheHost.Group);
        group.Moving.Should().BeTrue();
        await host.PutStateAsync("S0", "none", ep + 2);
        await host.Cutovers.RefreshAsync(Ct);
        if (keyMoveReadOff)
        {
            await host.ReadStateAsync();
        }

        await host.LoseStateAsync();
        await host.Cutovers.RefreshAsync(Ct);

        (group.Moving, group.StateKnown(host.Clock, host.Cutovers.StateValidity)).Should().Be((false, false), "the release still waits for a read of off");
        await host.PutStateAsync("S0", "none", ep + 2);
        await host.Cutovers.RefreshAsync(Ct);
        await host.LoseStateAsync();
        await host.Cutovers.RefreshAsync(Ct);
        (group.Moving, group.StateKnown(host.Clock, host.Cutovers.StateValidity)).Should().Be((false, true), "the release was confirmed before the record was lost");
    }

    // The state is stored under the connector's prefix, on the connection the node writes it with, which need not be the source client's.
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task The_state_is_read_where_the_node_stores_it(bool prefixed, bool sourceConnection)
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var space = $"kmroute{Guid.NewGuid():N}";
        var prefix = prefixed ? "app-" + space + ":" : string.Empty;
        await using var redis = await ConnectionMultiplexer.ConnectAsync(Endpoint);
        var db = redis.GetDatabase();
        var names = new MoveKeyNames(prefix, space + ":", cluster: false);
        var stored = names.State("g").Prepend(prefix);
        await db.HashSetAsync(stored, [new("st", "S5"), new("dir", "fwd"), new("nPop", 1), new("ep", 5), new("id", "done"), new("dur", "1")]).WaitAsync(Ct);
        try
        {
            var source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch));
            await using var provider = Router(space, source, new RouterSetup { Connector = prefixed ? new PrefixingConnector(redis, prefix) : null, Prefix = prefix, SourceConnection = sourceConnection ? () => db : null });

            var router = (Router)provider.GetRequiredService<IRouter>();

            router.Core.CutoverFor("g")!.Applied.Should().BeTrue("the state is read before the first call");
            await router.Get<Item>("items").SetAsync("k", new Item("v"), Ct);
            (source.Reads, source.Writes).Should().Be((0, 0));
        }
        finally
        {
            await ForgetAsync(redis, space);
        }
    }

    // The switch record answers on the source connection and says nothing about the key move.
    [Fact]
    public async Task A_node_that_cannot_reach_the_state_at_the_start_answers_no_call_from_the_source()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        var space = $"kmroute{Guid.NewGuid():N}";
        await using var redis = await ConnectionMultiplexer.ConnectAsync(Endpoint);
        try
        {
            var source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch));
            await using var provider = Router(space, source, new RouterSetup { ConnectionString = DeadConnection, SourceConnection = () => redis.GetDatabase() });

            var router = (Router)provider.GetRequiredService<IRouter>();

            var group = router.Core.CutoverFor("g")!;
            (group.Applied, group.StateKnown(router.Core.Clock, router.Core.Cutovers!.StateValidity)).Should().Be((false, false));
            (await router.Get<Item>("items").SetAsync("k", new Item("v"), Ct)).Should().BeFalse();
            (source.Reads, source.Writes).Should().Be((0, 0));
        }
        finally
        {
            await ForgetAsync(redis, space);
        }
    }

    [Fact]
    public async Task A_group_of_an_instance_move_is_on_the_library_path_as_soon_as_the_router_exists()
    {
        var source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        await using var provider = Router("app", source, new RouterSetup { ConnectionString = DeadConnection, InstanceMove = true });

        var router = (Router)provider.GetRequiredService<IRouter>();

        router.Core.CutoverFor("g")!.Applied.Should().BeTrue("the key move it needs before it is done, so no in-place key is left");
        (await router.Get<Item>("items").SetAsync("k", new Item("v"), Ct)).Should().BeFalse();
        (source.Reads, source.Writes).Should().Be((0, 0));
    }

    private static async Task ForgetAsync(ConnectionMultiplexer redis, string space)
    {
        var db = redis.GetDatabase();
        foreach (var server in redis.GetServers().Where(server => !server.IsReplica))
        {
            await foreach (var key in server.KeysAsync(Database, $"*{space}*").WithCancellation(Ct))
            {
                await db.KeyDeleteAsync(key);
            }
        }

        await db.KeyDeleteAsync("caching:nodes");
    }

    private static async Task EnterAsync(MovingCacheHost host, string state, string direction)
    {
        await host.PrepareMoveAsync();
        await host.SetStageAsync(3);
        await host.AdvanceAsync("S1");
        if (direction == "fwd" && state == "S1")
        {
            return;
        }

        await host.AdvanceAsync("S2");
        if (state == "S2")
        {
            return;
        }

        await host.AdvanceAsync("S3");
        if (direction == "rev")
        {
            await ReturnAsync(host, state);
            return;
        }

        if (state == "S3")
        {
            return;
        }

        await host.StartMoverAsync();
        await host.WaitForCleanMoverPassAsync();
        await host.SetStageAsync(4);
        await host.AdvanceAsync("S4");
        if (state == "S5")
        {
            await host.SetStageAsync(5);
            await host.AdvanceAsync("S5");
        }
    }

    private static async Task ReturnAsync(MovingCacheHost host, string state)
    {
        await host.SetStageAsync(2);
        await host.AdvanceAsync("S1", "rev");
        if (state == "S1")
        {
            return;
        }

        await host.AdvanceAsync("S3", "rev");
        if (state == "S4")
        {
            await host.StartMoverAsync();
            await host.WaitForCleanMoverPassAsync("rev");
            await host.AdvanceAsync("S4", "rev");
        }
    }

    private ServiceProvider Router(string space, FakeBackend source, RouterSetup setup)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = space,
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = setup.ConnectionString ?? Endpoint,
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
            ["RouterCaching:KeyNamespace"] = space + "router",
            ["RouterCaching:SourceUri"] = "urn:" + space,
        }).Build();
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        services.AddCaching(configuration, builder => builder.AddRedisConnection().AddRedis());
        if (setup.Connector is { } connector)
        {
            services.AddSingleton(connector);
            services.Configure<RedisCacheOptions>(options => options.KeyPrefix = setup.Prefix);
        }

        services.AddCachingRouter(
            configuration,
            router =>
            {
                router
                    .Add(new RouterCacheRegistration<Item> { Name = "items", Group = "g", Source = source, RedisKey = key => $"{space}~{key}" })
                    .UseLibraryWhen(_ => false)
                    .UseCutoverWhen(_ => false);
                var stages = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(5));
                if (setup.InstanceMove)
                {
                    router.UseInstanceMove(new InstanceMoveOptions { Groups = ["g"], Source = new PrefixingConnector(null!, "p:"), StageSource = stages, ClockRegressionBound = TimeSpan.Zero }, AddMove);
                }
                else
                {
                    router.UseKeyMove(stages, AddMove);
                }

                if (setup.SourceConnection is { } sourceConnection)
                {
                    router.UseSourceConnection(sourceConnection);
                }
            },
            "RouterCaching");
        return services.BuildServiceProvider();

        void AddMove(KeyMoveBuilder moves) => moves.UseLibraryKeyPrefix(space + ":").AddGroup("g").AddCache(new KeyMoveCacheRegistration
        {
            Name = "items",
            Group = "g",
            InPlacePattern = $"{space}~*",
            ParseInPlaceKey = key => key.StartsWith(space + "~", StringComparison.Ordinal) ? key[(space.Length + 1)..] : null,
            StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, space, "items"),
        });
    }

    private sealed record RouterSetup
    {
        public string? ConnectionString { get; init; }

        public IRedisConnector? Connector { get; init; }

        public string Prefix { get; init; } = string.Empty;

        public Func<IDatabase>? SourceConnection { get; init; }

        public bool InstanceMove { get; init; }
    }
}
