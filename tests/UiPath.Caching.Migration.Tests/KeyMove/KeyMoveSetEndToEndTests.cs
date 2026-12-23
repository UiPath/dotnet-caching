using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Queue.Config;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A set cache with the application's real RedisSetCache: built by the container behind the router, and on the drain path with that cache's serializer and pipelines.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveSetEndToEndTests(RedisFixture fixture)
{
    private const string Key = "queue";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_router_from_the_container_builds_the_set_cache_serves_it_and_binds_its_drain_switch()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var space = "kmset" + Guid.NewGuid().ToString("N")[..8];
        await using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var clock = new ObservedClock(await KeyMoveKit.ServerTimeAsync(mux.GetDatabase()));
        await using var services = Router(fixture.ConnectionString, space, clock);
        var router = services.GetRequiredService<IRouter>();
        var redis = (RedisSetCache)services.GetRequiredService<IQueueCacheFactory>().CreateSetCache(KnownCacheProviderNames.Redis);
        await RouterTestBase.WaitForLibraryAsync(router, Ct);
        (await services.GetRequiredService<IKeyMoveOperations>().InitializeAsync("g", Ct)).Should().BeTrue();
        await ((Router)router).KeyMove!.Monitor.StepAsync("g", Ct);
        clock.Advance(TimeSpan.FromMilliseconds(100));

        var set = router.GetSet(Key);
        (await set.AddAsync(Key, new Item("a"), null, Ct)).Should().BeTrue();
        (await set.CountAsync<Item>(Key, Ct)).Should().Be(1);
        (await redis.MembersAsync<Item>(Key, null, Ct)).Should().Equal(new Item("a"));
        (await set.PopAsync<Item>(Key, null, Ct)).Should().Be(new Item("a"));
        ((RoutedSetCache)set).Library.Should().BeOfType<KeyMoveSetClient>();
    }

    [Fact]
    public async Task Every_record_of_an_in_place_move_is_under_the_connection_key_prefix()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var space = "kmpfx" + Guid.NewGuid().ToString("N")[..8];
        var prefix = space + "app:";
        await using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var clock = new ObservedClock(await KeyMoveKit.ServerTimeAsync(mux.GetDatabase()));
        await using var services = Router(fixture.ConnectionString, space, clock, new PrefixingConnector(mux, prefix), prefix);
        var router = services.GetRequiredService<IRouter>();
        await RouterTestBase.WaitForLibraryAsync(router, Ct);
        var operations = services.GetRequiredService<IKeyMoveOperations>();
        (await operations.InitializeAsync("g", Ct)).Should().BeTrue();
        await ((Router)router).KeyMove!.Monitor.StepAsync("g", Ct);
        await operations.RunDryRunAsync("g", cancellationToken: Ct);
        await operations.RunDryRunAsync("g", reverse: true, Ct);

        var server = mux.GetServer(mux.GetEndPoints()[0]);
        var records = new List<string>();
        await foreach (var key in server.KeysAsync(pattern: $"*{space}:mg:*").WithCancellation(Ct))
        {
            records.Add(key.ToString());
        }

        var group = $"{prefix}{space}:mg:{{g}}:";
        records.Should().Contain([group + "state", group + "dry", group + "dry:rev"])
            .And.OnlyContain(key => key.StartsWith(prefix, StringComparison.Ordinal));
        (await operations.GetStatusAsync("g", Ct)).Should().NotBeNull("the status reads the state the move wrote");
    }

    [Fact]
    public async Task The_drain_path_stores_what_the_set_cache_serializes_and_takes_its_default_life()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        var (app, redis) = RealSetCache.Create(fixture.ConnectionString, "kmset");
        await using var appServices = app;
        var runtime = SetCacheRuntime.Of(redis);
        var node = kit.NodeOf(redis, runtime);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);

        (await node.AddAsync(Key, new Item("a"), null, Ct)).Should().BeTrue();

        (await node.MembersAsync<Item>(Key, null, Ct)).Should().Equal(new Item("a"));
        (await kit.Db.SetMembersAsync(kit.N(Key))).Should().ContainSingle().Which.Should().Be((RedisValue)runtime.Serializer.Serialize(new Item("a")));
        var cap = await kit.ReferenceAsync(runtime.PolicyLife(null));
        (await kit.PttlAsync(kit.N(Key))).Should().BeLessThanOrEqualTo(cap, "an add with no expiration takes the set cache's default life")
            .And.BeGreaterThan(await kit.ReferenceAsync(runtime.PolicyLife(null) / 2));
    }

    private static ServiceProvider Router(string connection, string space, TimeProvider clock, IRedisConnector? connector = null, string keyPrefix = "")
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = space,
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = connection,
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
            ["RouterCaching:KeyNamespace"] = space + "router",
            ["RouterCaching:SourceUri"] = "urn:" + space,
        }).Build();
        var services = new ServiceCollection().AddLogging().AddSingleton(clock);
        services.AddCaching(configuration, builder => builder.AddRedisConnection().AddRedis().AddQueueRedis());
        if (connector is not null)
        {
            services.AddSingleton(connector);
            services.Configure<RedisCacheOptions>(options => options.KeyPrefix = keyPrefix);
        }

        services.AddCachingRouter(
            configuration,
            router => router
                .UseLibraryWhen(_ => true)
                .UseSourceConnection(() => throw new NotSupportedException())
                .AddSet(new RouterSetCacheRegistration { Name = Key, Group = "g", RedisKey = key => $"{space}:se:{key}" }, provider => provider.GetRequiredService<IQueueCacheFactory>().CreateSetCache(KnownCacheProviderNames.Redis))
                .UseKeyMove(new Off(), moves => moves.UseLibraryKeyPrefix(space + ":").AddGroup("g").OnAlert(_ => { }).AddCache(new KeyMoveCacheRegistration
                {
                    Name = Key,
                    Group = "g",
                    InPlacePattern = $"{space}:se:*",
                    ParseInPlaceKey = key => key.StartsWith($"{space}:se:", StringComparison.Ordinal) ? key[(space.Length + 4)..] : null,
                    StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, space, "s"),
                })),
            "RouterCaching");
        return services.BuildServiceProvider();
    }

    private sealed class Off : IMigrationStageSource
    {
        public ValueTask<int?> GetStageAsync(string group, CancellationToken cancellationToken) => ValueTask.FromResult<int?>(2);
    }
}
