using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;

namespace UiPath.Caching.Migration.Tests;

/// <summary>A router node and a node with a direct cache of the same value type, on one Redis, as in a rolling deploy that mixes them.</summary>
[Collection(CacheKeyCasingCollection.Name)]
[Trait("Category", "Integration")]
public sealed class RouterDirectPeerRedisTests(RedisFixture fixture) : IAsyncLifetime
{
    private const string CacheName = "lists";
    private const string RouterTopic = "router:lists";

    /// <summary>The topic a direct cache of <c>List&lt;long&gt;</c> uses with the default strategy and separator.</summary>
    private const string DirectTopic = "List:long";

    private const string Write = "write";
    private const string Remove = "remove";
    private const string BatchRemove = "batch remove";
    private const string Clear = "clear";

    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(5);

    private readonly string _cacheName = $"Rd{Guid.NewGuid():N}"[..12];
    private readonly string _app = $"rd{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];
    private readonly CacheKeyCasingScope _casing = new();
    private DateTimeOffset _serverTime;
    private ConnectionMultiplexer? _redis;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private IDatabase Db => _redis!.GetDatabase();

    public async ValueTask InitializeAsync()
    {
        if (fixture.Enabled)
        {
            _redis = await ConnectionMultiplexer.ConnectAsync($"{fixture.ConnectionString},allowAdmin=true");
            _serverTime = await _redis.GetServer(_redis.GetEndPoints()[0]).TimeAsync();
        }
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var node in _nodes)
        {
            await node.DisposeAsync();
        }

        if (_redis is not null)
        {
            var server = _redis.GetServer(_redis.GetEndPoints()[0]);
            foreach (var key in server.Keys(pattern: $"n:{_cacheName},c:*").Concat(server.Keys(pattern: $"*{_app}*")))
            {
                await Db.KeyDeleteAsync(key);
            }

            await _redis.DisposeAsync();
        }

        _casing.Dispose();
    }

    [Theory]
    [InlineData(KnownTopicNames.RedisStreams, Write)]
    [InlineData(KnownTopicNames.RedisStreams, Remove)]
    [InlineData(KnownTopicNames.RedisStreams, BatchRemove)]
    [InlineData(KnownTopicNames.RedisStreams, Clear)]
    [InlineData(KnownTopicNames.RedisPubSub, Write)]
    [InlineData(KnownTopicNames.RedisPubSub, Remove)]
    [InlineData(KnownTopicNames.RedisPubSub, BatchRemove)]
    [InlineData(KnownTopicNames.RedisPubSub, Clear)]
    public async Task A_change_on_the_router_evicts_the_direct_nodes_local_copy(string transport, string change)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var (routerNode, directNode) = await PairAsync(transport);
        var router = RouterCache(routerNode);
        var direct = DirectCache(directNode);
        var key = NewKey();
        await direct.SetAsync(key, [1], Lifetime, Ct);
        await DeleteDirectCopyAsync(key);
        (await direct.GetAsync(key, Ct)).Should().Equal([1L], "only the direct node's local copy can answer now");

        async Task ActAsync()
        {
            switch (change)
            {
                case Write:
                    await router.SetAsync(key, [2], Lifetime, Ct);
                    break;
                case Remove:
                    await router.RemoveAsync(key, Ct);
                    break;
                case BatchRemove:
                    await router.RemoveAsync([key, NewKey()], Ct);
                    break;
                default:
                    await routerNode.GetRequiredService<IRouter>().ClearAsync(CacheName, Ct);
                    break;
            }
        }

        var routerSource = RouterSource(routerNode);
        await RedisTopicSignals.ObserveChangeAsync(
            RouterDirectTopic(routerNode),
            DirectNodeTopic(directNode),
            ActAsync,
            Ct,
            change == Clear ? null : message => message.Key == key && message.Source == routerSource);

        (await direct.GetAsync(key, Ct)).Should().BeNull($"the router's {change} reached the direct cache's topic and evicted the stale local copy");
    }

    [Theory]
    [InlineData(KnownTopicNames.RedisStreams, Write)]
    [InlineData(KnownTopicNames.RedisStreams, Remove)]
    [InlineData(KnownTopicNames.RedisStreams, BatchRemove)]
    [InlineData(KnownTopicNames.RedisStreams, Clear)]
    [InlineData(KnownTopicNames.RedisPubSub, Write)]
    [InlineData(KnownTopicNames.RedisPubSub, Remove)]
    [InlineData(KnownTopicNames.RedisPubSub, BatchRemove)]
    [InlineData(KnownTopicNames.RedisPubSub, Clear)]
    public async Task A_change_on_the_direct_node_evicts_the_routers_local_copy(string transport, string change)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var (routerNode, directNode) = await PairAsync(transport);
        var router = RouterCache(routerNode);
        var direct = DirectCache(directNode);
        var key = NewKey();
        await router.SetAsync(key, [1], Lifetime, Ct);
        (await router.GetAsync(key, Ct)).Should().Equal(1L);
        await Db.KeyDeleteAsync(SourceKeyOf(key));
        (await router.GetAsync(key, Ct)).Should().Equal([1L], "only the router's local copy can answer now");

        // Above two keys the direct node's batch invalidates the whole topic, as a direct cache's clear does.
        async Task ActAsync()
        {
            switch (change)
            {
                case Write:
                    await direct.SetAsync(key, [2], Lifetime, Ct);
                    break;
                case Remove:
                    await direct.RemoveAsync(key, Ct);
                    break;
                case BatchRemove:
                    await direct.RemoveManyAsync([key, NewKey()], Ct);
                    break;
                default:
                    await direct.RemoveManyAsync([key, NewKey(), NewKey()], Ct);
                    break;
            }
        }

        await RedisTopicSignals.ObserveChangeAsync(
            DirectNodeTopic(directNode),
            RouterDirectTopic(routerNode),
            ActAsync,
            Ct,
            change == Clear ? null : message => message.Key == key);

        (await router.GetAsync(key, Ct)).Should().BeNull($"the direct node's {change} reached the router and evicted the stale local copy");
    }

    [Theory]
    [InlineData(KnownTopicNames.RedisStreams)]
    [InlineData(KnownTopicNames.RedisPubSub)]
    public async Task A_removal_told_after_the_routers_store_of_a_factory_value_takes_it_back(string transport)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var (routerNode, directNode) = await PairAsync(transport);
        var router = RouterCache(routerNode);
        var direct = DirectCache(directNode);
        var key = NewKey();

        await RedisTopicSignals.ObserveChangeAsync(DirectNodeTopic(directNode), RouterDirectTopic(routerNode), () => direct.SetAsync(key, [2], Lifetime, Ct).AsTask(), Ct, message => message.Key == key);
        await DeleteDirectCopyAsync(key);

        // The store lands between the command of the direct node's removal and its event.
        await router.GetOrAddAsync(key, _ => Task.FromResult<List<long>?>([1]), Lifetime, Ct);
        (await Db.KeyExistsAsync(SourceKeyOf(key))).Should().BeTrue();
        var removed = new CacheEvent { Id = Guid.NewGuid().ToString(), Type = KnownEventTypes.CacheRemoved, Source = new Uri($"urn:direct-host-{_app}"), Data = new CacheEventData(key, null) };
        var routerSource = RouterSource(routerNode);
        await RedisTopicSignals.ObserveChangeAsync(
            RouterDirectTopic(routerNode),
            DirectNodeTopic(directNode),
            () => DirectNodeTopic(directNode).PublishAsync(removed, Ct).AsTask(),
            Ct,
            message => message.Key == key && message.Source == routerSource && message.Type == KnownEventTypes.CacheRemoved);

        (await Db.KeyExistsAsync(SourceKeyOf(key))).Should().BeFalse();
        (await direct.GetAsync(key, Ct)).Should().BeNull("the direct node dropped its copy on the router's event");
    }

    [Theory]
    [InlineData(KnownTopicNames.RedisStreams)]
    [InlineData(KnownTopicNames.RedisPubSub)]
    public async Task A_router_does_not_apply_its_own_event_from_either_topic(string transport)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var (routerNode, directNode) = await PairAsync(transport);
        var router = RouterCache(routerNode);
        var key = NewKey();
        var routerSource = RouterSource(routerNode);

        // The direct node hears the write on the direct topic, so the router has published on both topics.
        await RedisTopicSignals.ObserveChangeAsync(
            RouterDirectTopic(routerNode),
            DirectNodeTopic(directNode),
            () => router.SetAsync(key, [2], Lifetime, Ct).AsTask(),
            Ct,
            message => message.Key == key && message.Source == routerSource);
        (await router.GetAsync(key, Ct)).Should().Equal(2L);
        await Db.KeyDeleteAsync(SourceKeyOf(key));

        // Markers from the direct node on each topic: once they reach the router, its readers are past its own events.
        await RedisTopicSignals.BarrierAsync(DirectNodeTopic(directNode), RouterDirectTopic(routerNode), Ct);
        await RedisTopicSignals.BarrierAsync(DirectNodeTopicOf(directNode, RouterTopic), RouterOwnTopic(routerNode), Ct);

        (await router.GetAsync(key, Ct)).Should().Equal([2L], "the router's own events, on its topic and on the direct topic, never evict its own copy");
    }

    [Theory]
    [InlineData(KnownTopicNames.RedisStreams)]
    [InlineData(KnownTopicNames.RedisPubSub)]
    public async Task A_mixed_case_key_crosses_both_ways_when_the_direct_node_keeps_key_case(string transport)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var (routerNode, directNode) = await PairAsync(transport, keepKeyCase: true);
        var router = RouterCache(routerNode);
        var direct = DirectCache(directNode);
        var key = $"Mixed:Case-{NewKey()}";
        var routerSource = RouterSource(routerNode);
        await direct.SetAsync(key, [1], Lifetime, Ct);
        await DeleteDirectCopyAsync(key);
        (await direct.GetAsync(key, Ct)).Should().Equal([1L], "only the direct node's local copy can answer now");

        await RedisTopicSignals.ObserveChangeAsync(
            RouterDirectTopic(routerNode),
            DirectNodeTopic(directNode),
            () => router.SetAsync(key, [2], Lifetime, Ct).AsTask(),
            Ct,
            message => message.Key == key && message.Source == routerSource);
        (await direct.GetAsync(key, Ct)).Should().BeNull("the router's event names the key with its case, as the direct cache holds it");

        (await router.GetAsync(key, Ct)).Should().Equal([2L], "the router's write is its own local copy");
        await Db.KeyDeleteAsync(SourceKeyOf(key));
        await RedisTopicSignals.ObserveChangeAsync(
            DirectNodeTopic(directNode),
            RouterDirectTopic(routerNode),
            () => direct.RemoveAsync(key, Ct).AsTask(),
            Ct,
            message => message.Key == key);
        (await router.GetAsync(key, Ct)).Should().BeNull("the direct node's event names the key with its case, as the router holds it");
    }

    [Fact]
    public async Task A_router_without_direct_peer_topics_keeps_its_own_topic_only()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var routerNode = RouterNode(KnownTopicNames.RedisStreams, directPeers: false);
        await RedisTopicSignals.ReadyAsync(routerNode, Ct);

        var participant = (IRouterParticipant)RouterCache(routerNode);

        participant.Topic.Should().NotBeNull();
        participant.DirectTopic.Should().BeNull("the router opted out, so it neither publishes on nor listens to a direct cache's topic");
    }

    private static ICache<List<long>> RouterCache(ServiceProvider node) => node.GetRequiredService<IRouter>().Get<List<long>>(CacheName);

    private static ICache<List<long>> DirectCache(ServiceProvider node) => node.GetRequiredService<ICacheFactory>().CreateCache<List<long>>(KnownCacheProviderNames.InMemoryRedis);

    private static Uri RouterSource(ServiceProvider node) => ((Router)node.GetRequiredService<IRouter>()).Library!.Source;

    private static ITopic<ICacheEvent> RouterOwnTopic(ServiceProvider node) =>
        ((Router)node.GetRequiredService<IRouter>()).Library!.Topics.Create(((IRouterParticipant)RouterCache(node)).Topic!.Value);

    private static ITopic<ICacheEvent> RouterDirectTopic(ServiceProvider node) =>
        ((Router)node.GetRequiredService<IRouter>()).Library!.Topics.Create(((IRouterParticipant)RouterCache(node)).DirectTopic!.Value);

    private static ITopic<ICacheEvent> DirectNodeTopic(ServiceProvider node) => DirectNodeTopicOf(node, DirectTopic);

    private static ITopic<ICacheEvent> DirectNodeTopicOf(ServiceProvider node, string topic) => node.GetRequiredService<ITopicFactory>().Get().Create(new TopicKey(topic));

    private static string NewKey() => $"k{Guid.NewGuid():N}"[..12];

    private string SourceKeyOf(string key) => $"n:{_cacheName},c:{key}";

    /// <summary>Deletes the direct cache's Redis copy of the key behind its back, so a read that misses the local tier finds nothing.</summary>
    private async Task DeleteDirectCopyAsync(string key)
    {
        var copies = _redis!.GetServer(_redis.GetEndPoints()[0]).Keys(pattern: $"*{_app}*{key}*").ToList();
        copies.Should().ContainSingle("the direct cache wrote one Redis key for it");
        (await Db.KeyDeleteAsync(copies[0])).Should().BeTrue();
    }

    private async Task<(ServiceProvider Router, ServiceProvider Direct)> PairAsync(string transport, bool keepKeyCase = false)
    {
        var router = RouterNode(transport, directPeers: true);
        var direct = DirectNode(transport, keepKeyCase);
        await Task.WhenAll(RedisTopicSignals.ReadyAsync(router, Ct), RedisTopicSignals.ReadyAsync(direct, Ct));
        return (router, direct);
    }

    private Dictionary<string, string?> Settings(string transport, string host)
    {
        var pubSub = transport == KnownTopicNames.RedisPubSub;
        return new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = _app,
            ["Caching:SourceUri"] = $"urn:{host}-{_app}",
            ["Caching:Connections:Redis:ConnectionString"] = $"{fixture.ConnectionString},name=rd{host}",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
            ["Caching:DefaultTopic"] = transport,
            ["Caching:Broadcast:RedisPubSub:Enabled"] = pubSub ? "true" : "false",
            ["Caching:Broadcast:RedisStreams:Enabled"] = pubSub ? "false" : "true",
        };
    }

    private ServiceProvider RouterNode(string transport, bool directPeers)
    {
        var settings = Settings(transport, "router-host");
        settings["Caching:DefaultCache"] = KnownCacheProviderNames.Redis;
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).AddInMemoryCollection(RedisTopicSignals.SubscribeAtOnce).Build();
        var source = new InPlaceSource(_redis!, _cacheName);
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(new SignalingTimeProvider(_serverTime));
        RedisTopicSignals.Add(services, directPeers ? [RouterTopic, DirectTopic] : [RouterTopic], streams: transport == KnownTopicNames.RedisStreams);
        services.AddCaching(configuration, builder => builder.AddRedisConnection());
        services.AddCachingRouter(
            configuration,
            router =>
            {
                router
                    .Add(new RouterCacheRegistration<List<long>>
                    {
                        Name = CacheName,
                        Group = "g",
                        Source = source,
                        RedisKey = source.RedisKey,
                        LocalCap = TimeSpan.FromMinutes(5),
                        DefaultExpiry = Lifetime,
                    })
                    .UseLibraryWhen(_ => true)
                    .UseEnvelope(new InPlaceEnvelopeProxy());
                if (directPeers)
                {
                    router.UseDirectPeerTopics();
                }
            });
        var provider = services.BuildServiceProvider();
        _nodes.Add(provider);
        _ = provider.GetRequiredService<IRouter>();
        return provider;
    }

    private ServiceProvider DirectNode(string transport, bool keepKeyCase)
    {
        var settings = Settings(transport, "direct-host");
        if (keepKeyCase)
        {
            settings["Caching:KeyCasing"] = nameof(CacheKeyCasing.Sensitive);
        }

        settings["Caching:DefaultCache"] = KnownCacheProviderNames.InMemoryRedis;
        settings["Caching:InMemoryRedis:BatchTopicInvalidationThreshold"] = "2";

        // A peer's write then drops the local copy at once, rather than refreshing it from Redis in the background.
        settings["Caching:DefaultCachePolicy:RefreshLocalOnPeerWrite"] = "false";
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).AddInMemoryCollection(RedisTopicSignals.SubscribeAtOnce).Build();
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(new SignalingTimeProvider(_serverTime));
        RedisTopicSignals.Add(services, [DirectTopic], streams: transport == KnownTopicNames.RedisStreams);
        services.AddCaching(configuration, builder =>
        {
            builder.AddRedisConnection();
            builder.AddRedis();
            builder.AddBroadcast();
            builder.AddInMemoryRedis();
        });
        var provider = services.BuildServiceProvider();
        _nodes.Add(provider);

        // A direct cache subscribes to its topic at its first local entry; this listener makes the subscription before the test starts.
        _ = DirectNodeTopic(provider).Subscribe(new Listener());
        return provider;
    }

    private sealed class Listener : IObserver<ICacheEvent>
    {
        public void OnCompleted()
        {
        }

        public void OnError(Exception error)
        {
        }

        public void OnNext(ICacheEvent value)
        {
        }
    }
}
