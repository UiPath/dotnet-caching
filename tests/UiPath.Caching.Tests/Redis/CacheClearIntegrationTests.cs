using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Broadcast;

namespace UiPath.Caching.Tests.Redis;

/// <summary>A clear of one cache on a real Redis: the scan finds its keys by their start and leaves every other cache's keys.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class CacheClearIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    private const string Provider = KnownCacheProviderNames.Redis;

    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);

    private readonly ManualTimeProvider _time = new(fixture.TimeOrigin);
    private readonly string _app = $"cc{Guid.NewGuid():N}"[..10];
    private ServiceProvider? _node;
    private bool _shardKeys;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private ICacheFactory Factory => (_node ??= BuildNode()).GetRequiredService<ICacheFactory>();

    private IPrefixClearCache Tier => (IPrefixClearCache)Factory.CreateCache(Provider);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_clear_removes_every_key_of_the_cache_and_no_key_of_a_neighbour(bool shardKeys)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        _shardKeys = shardKeys;
        var roles = Create("roles");
        var rolesx = Create("rolesx");
        for (var i = 0; i < 1200; i++)
        {
            await roles.SetAsync($"k{i}", new Item(i), Hour, Ct);
        }

        await roles.SetAsync("{tenant}-7", new Item(7), Hour, Ct);
        await rolesx.SetAsync("k1", new Item(1), Hour, Ct);

        await Tier.ClearAsync<Item>(Prefix("roles"), Ct);

        (await roles.GetAsync("k0", Ct)).Should().BeNull();
        (await roles.GetAsync("k1199", Ct)).Should().BeNull();
        (await roles.GetAsync("{tenant}-7", Ct)).Should().BeNull();
        (await rolesx.GetAsync("k1", Ct)).Should().NotBeNull();
    }

    [Fact]
    public async Task A_clear_on_a_cluster_removes_the_keys_of_every_primary_and_no_key_of_a_neighbour()
    {
        var connectionString = Environment.GetEnvironmentVariable("REDIS_CLUSTER_CONNECTION_STRING");
        Assert.SkipUnless(!string.IsNullOrWhiteSpace(connectionString), "Set REDIS_CLUSTER_CONNECTION_STRING to a Redis Cluster to run.");
        await using var node = BuildNode(connectionString: connectionString);
        var factory = node.GetRequiredService<ICacheFactory>();
        var roles = Create("roles", factory);
        var rolesx = Create("rolesx", factory);
        for (var i = 0; i < 300; i++)
        {
            await roles.SetAsync($"k{i}", new Item(i), Hour, Ct);
        }

        await rolesx.SetAsync("k1", new Item(1), Hour, Ct);
        await using var redis = await ConnectionMultiplexer.ConnectAsync(connectionString!);
        var primaries = redis.GetServers().Where(static server => !server.IsReplica).ToList();
        Func<IServer, int> held = server => server.Keys(pattern: $"{_app}:s:roles:*").Count();
        primaries.Should().HaveCountGreaterThan(1).And.OnlyContain(server => held(server) > 0);

        await ((IPrefixClearCache)factory.CreateCache(Provider)).ClearAsync<Item>(Prefix("roles"), Ct);

        primaries.Should().OnlyContain(server => held(server) == 0);
        (await rolesx.GetAsync("k1", Ct)).Should().NotBeNull();
    }

    [Fact]
    public async Task A_clear_of_a_prefix_with_glob_characters_keeps_other_caches()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var odd = Create("a[b]");
        var plain = Create("ab");
        await odd.SetAsync("k", new Item(1), Hour, Ct);
        await plain.SetAsync("k", new Item(2), Hour, Ct);

        await Tier.ClearAsync<Item>(Prefix("a[b]"), Ct);

        (await odd.GetAsync("k", Ct)).Should().BeNull();
        (await plain.GetAsync("k", Ct)).Should().NotBeNull();
    }

    [Fact]
    public async Task A_clear_behind_a_connector_key_prefix_keeps_the_keys_behind_another()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        await using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);

        // Read as a glob pattern, the first prefix names the second.
        await using var first = BuildNode(new ReadScriptKeyPrefixIntegrationTests.PrefixedConnector(mux, $"{_app}[1]:"));
        await using var second = BuildNode(new ReadScriptKeyPrefixIntegrationTests.PrefixedConnector(mux, $"{_app}1:"));
        var mine = Create("roles", first.GetRequiredService<ICacheFactory>());
        var theirs = Create("roles", second.GetRequiredService<ICacheFactory>());
        await mine.SetAsync("k", new Item(1), Hour, Ct);
        await theirs.SetAsync("k", new Item(2), Hour, Ct);

        await ((IPrefixClearCache)first.GetRequiredService<ICacheFactory>().CreateCache(Provider)).ClearAsync<Item>(Prefix("roles"), Ct);

        (await mine.GetAsync("k", Ct)).Should().BeNull();
        (await theirs.GetAsync("k", Ct)).Should().NotBeNull();
    }

    [Fact]
    public async Task A_cancelled_clear_throws()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var roles = Create("roles");
        await roles.SetAsync("k", new Item(1), Hour, Ct);
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        var act = async () => await Tier.ClearAsync<Item>(Prefix("roles"), cancelled.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Theory]
    [InlineData(KnownCacheProviderNames.InMemoryRedisStreams, KnownTopicNames.RedisStreams)]
    [InlineData(KnownCacheProviderNames.InMemoryRedisPubSub, KnownTopicNames.RedisPubSub)]
    public async Task A_clear_on_one_node_drops_the_memory_copy_of_a_peer(string flavor, string transport)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipWhen(transport == KnownTopicNames.RedisStreams && !fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);
        await using var nodeA = BuildLayeredNode("a", transport);
        var signals = new RedisTestSignals();
        await using var nodeB = BuildLayeredNode("b", transport, signals);
        var a = nodeA.GetRequiredService<ICacheFactory>().CreateCache<Item>(flavor, new PrefixCacheKeyStrategy("roles"));
        var b = nodeB.GetRequiredService<ICacheFactory>().CreateCache<Item>(flavor, new PrefixCacheKeyStrategy("roles"));

        // Both nodes listen before A writes: a group made just after a write counts it as missed, and B then drops what it read meanwhile.
        await nodeA.ListenAsync(typeof(Item));
        await nodeB.ListenAsync(typeof(Item));

        // Only the signals of the test hear the writes: the cache of B attaches with its first read, below.
        nodeB.GetRequiredService<ITopicFactory>().Get().Create(new DefaultTopicKeyStrategy().GetTopicKey(typeof(Item)));
        await a.SetAsync("listed", new Item(1), Hour, Ct);
        await a.SetAsync("unlisted", new Item(2), Hour, Ct);

        // Pub/Sub can hand on two events in any order, so each write is waited for. A stream hands them on one by one, so B is done with both once it hears a later one.
        await signals.DeliveredAsync(":listed", 1, Ct);
        await signals.DeliveredAsync(":unlisted", 1, Ct);
        await a.SetAsync("last", new Item(3), Hour, Ct);
        await signals.DeliveredAsync("last", 1, Ct);
        (await b.GetAsync("listed", Ct)).Should().NotBeNull();
        (await b.GetAsync("unlisted", Ct)).Should().NotBeNull();
        await using var redis = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        (await redis.GetDatabase().KeyDeleteAsync($"{_app}:s:roles:unlisted")).Should().BeTrue();
        (await b.GetAsync("unlisted", Ct)).Should().NotBeNull("B answers from its memory copy");

        await a.ClearAsync(Ct);

        await signals.UntilAsync(async () => await b.GetAsync("listed", Ct) is null && await b.GetAsync("unlisted", Ct) is null, Ct);
    }

    public void Dispose()
    {
        _node?.Dispose();
        GC.SuppressFinalize(this);
    }

    private static string Prefix(string name)
    {
        FactoryCacheKeyspace.TryPrefixOf<Item>(new PrefixCacheKeyStrategy(name), out var prefix, out var reason, out _).Should().BeTrue(reason);
        return prefix!;
    }

    private static ICache<Item> Create(string name, ICacheFactory factory) => factory.CreateCache<Item>(Provider, new PrefixCacheKeyStrategy(name));

    private ICache<Item> Create(string name) => Create(name, Factory);

    private ServiceProvider BuildLayeredNode(string source, string transport, RedisTestSignals? signals = null)
    {
        var services = new ServiceCollection()
            .AddSingleton<TimeProvider>(_time)
            .SubscribeBroadcastAtOnce()
            .AddLogging()
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedisStreams(o => o.MaintainerEnabled = false);
                    b.AddRedisPubSub(o => o.Enabled = true);
                    b.AddRedis();
                    b.AddInMemoryRedis();
                },
                o =>
                {
                    o.KeyNamespace = _app;
                    o.DefaultTopic = transport;
                    o.SourceUri = new Uri($"urn:{source}-{_app}");
                });
        signals?.Observe(services);
        return services.BuildServiceProvider();
    }

    private ServiceProvider BuildNode(IRedisConnector? connector = null, string? connectionString = null)
    {
        var services = new ServiceCollection().AddSingleton<TimeProvider>(_time);
        if (connector is not null)
        {
            services.AddSingleton(connector);
        }

        return services
            .AddLogging()
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = connectionString ?? fixture.ConnectionString);
                    b.AddRedis();
                },
                o =>
                {
                    o.KeyNamespace = _app;
#pragma warning disable CS0618 // the shard format is what the sharded case scans
                    o.ShardKeyEnabled = _shardKeys;
#pragma warning restore CS0618
                })
            .BuildServiceProvider();
    }

    private sealed record Item(int Value);
}
