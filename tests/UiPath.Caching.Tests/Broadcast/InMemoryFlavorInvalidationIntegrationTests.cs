using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests.Broadcast;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class InMemoryFlavorInvalidationIntegrationTests(RedisContainerFixture fixture)
{
    private const string Skipped = "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.";
    private const string Original = "original";
    private const string Replacement = "replacement";
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan DeliveryBudget = TimeSpan.FromSeconds(15);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(KnownCacheProviderNames.InMemoryRedisStreams, KnownTopicNames.RedisStreams)]
    [InlineData(KnownCacheProviderNames.InMemoryRedisPubSub, KnownTopicNames.RedisPubSub)]
    public async Task An_overwrite_on_one_node_invalidates_the_copy_on_the_other(string flavor, string transport)
    {
        Assert.SkipUnless(fixture.Enabled, Skipped);
        Assert.SkipWhen(transport == KnownTopicNames.RedisStreams && !fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);
        var app = App();
        using var nodeA = Node(app, "a");
        using var nodeB = Node(app, "b");
        var a = nodeA.GetRequiredService<ICacheFactory>().CreateCache(flavor);
        var b = nodeB.GetRequiredService<ICacheFactory>().CreateCache(flavor);
        await a.SetAsync("warm", Original, Lifetime, null, Ct);
        await b.SetAsync("key", Original, Lifetime, null, Ct);
        await SubscribedAsync(nodeA, transport);
        await SubscribedAsync(nodeB, transport);
        await a.SetAsync("key", Replacement, Lifetime, null, Ct);

        await WaitUntilAsync(async () => await b.GetAsync<string>("key", null, Ct) != Original);
        (await b.GetAsync<string>("key", null, Ct)).Should().Be(Replacement);
    }

    [Theory]
    [InlineData(KnownCacheProviderNames.InMemoryStreams, KnownTopicNames.RedisStreams)]
    [InlineData(KnownCacheProviderNames.InMemoryPubSub, KnownTopicNames.RedisPubSub)]
    public async Task An_overwrite_on_one_node_never_gives_the_other_of_a_memory_only_flavor_the_new_value(string flavor, string transport)
    {
        Assert.SkipUnless(fixture.Enabled, Skipped);
        Assert.SkipWhen(transport == KnownTopicNames.RedisStreams && !fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);
        var app = App();
        using var nodeA = Node(app, "a");
        using var nodeB = Node(app, "b");
        var a = nodeA.GetRequiredService<ICacheFactory>().CreateCache(flavor);
        var b = nodeB.GetRequiredService<ICacheFactory>().CreateCache(flavor);
        await PopulateAsync(a, "warm");
        await PopulateAsync(b, "key");
        await PopulateAsync(b, "marker");
        (await b.GetAsync<string>("key", null, Ct)).Should().Be(Original);
        await SubscribedAsync(nodeA, transport);
        await SubscribedAsync(nodeB, transport);
        await a.SetAsync("key", Replacement, Lifetime, null, Ct);
        await a.RemoveAsync<string>("marker", Ct);

        await WaitUntilAsync(async () => await b.GetAsync<string>("marker", null, Ct) is null);
        (await b.GetAsync<string>("key", null, Ct)).Should().NotBe(Replacement, "a memory-only cache has no inner tier to carry the new value to a peer");
    }

    [Theory]
    [InlineData(KnownCacheProviderNames.InMemoryRedisStreams, KnownTopicNames.RedisStreams)]
    [InlineData(KnownCacheProviderNames.InMemoryRedisPubSub, KnownTopicNames.RedisPubSub)]
    [InlineData(KnownCacheProviderNames.InMemoryStreams, KnownTopicNames.RedisStreams)]
    [InlineData(KnownCacheProviderNames.InMemoryPubSub, KnownTopicNames.RedisPubSub)]
    public async Task A_removal_on_one_node_invalidates_the_copy_on_the_other(string flavor, string transport)
    {
        Assert.SkipUnless(fixture.Enabled, Skipped);
        Assert.SkipWhen(transport == KnownTopicNames.RedisStreams && !fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);
        var app = App();
        using var nodeA = Node(app, "a");
        using var nodeB = Node(app, "b");
        var a = nodeA.GetRequiredService<ICacheFactory>().CreateCache(flavor);
        var b = nodeB.GetRequiredService<ICacheFactory>().CreateCache(flavor);
        await a.SetAsync("warm", Original, Lifetime, null, Ct);
        await PopulateAsync(b, "key");
        (await b.GetAsync<string>("key", null, Ct)).Should().Be(Original);
        await SubscribedAsync(nodeA, transport);
        await SubscribedAsync(nodeB, transport);
        await a.RemoveAsync<string>("key", Ct);

        await WaitUntilAsync(async () => await b.GetAsync<string>("key", null, Ct) is null);
    }

    [Theory]
    [InlineData(KnownCacheProviderNames.InMemoryRedisStreams, KnownCacheProviderNames.InMemoryStreams, KnownTopicNames.RedisStreams)]
    [InlineData(KnownCacheProviderNames.InMemoryRedisPubSub, KnownCacheProviderNames.InMemoryPubSub, KnownTopicNames.RedisPubSub)]
    public async Task A_removal_told_after_the_store_of_a_generated_value_takes_it_back(string flavor, string memoryOnly, string transport)
    {
        Assert.SkipUnless(fixture.Enabled, Skipped);
        Assert.SkipWhen(transport == KnownTopicNames.RedisStreams && !fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);
        var app = App();
        using var nodeA = Node(app, "a");
        using var nodeB = Node(app, "b");
        var a = nodeA.GetRequiredService<ICacheFactory>().CreateCache(flavor);
        var redis = nodeB.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);

        // The store landed between the command of a removal and its event, which a memory-only cache of the peer sends alone.
        var told = nodeB.GetRequiredService<ICacheFactory>().CreateCache(memoryOnly);
        await PopulateAsync(told, "warm");
        await PopulateAsync(a, "key");
        (await redis.GetAsync<string>("key", null, Ct)).Should().Be(Original);
        await SubscribedAsync(nodeA, transport);
        await told.RemoveAsync<string>("key", Ct);

        await WaitUntilAsync(async () => await redis.GetAsync<string>("key", null, Ct) is null);
        (await a.GetAsync<string>("key", null, Ct)).Should().BeNull();
    }

    private static async Task PopulateAsync(ICache cache, string key) =>
        await cache.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>(Original), Lifetime, null, Ct);

    private static string App() => $"fl{Guid.NewGuid():N}"[..12];

    private static async Task SubscribedAsync(ServiceProvider node, string transport)
    {
        ITopicProvider provider = transport == KnownTopicNames.RedisPubSub
            ? node.GetRequiredService<RedisPubSubTopicProvider>()
            : node.GetRequiredService<RedisStreamsTopicProvider>();
        await WaitUntilAsync(() =>
        {
            var topics = ((RedisTopicProviderBase)provider).CreatedTopics().OfType<ITopicSubscriptionState>().ToList();
            return Task.FromResult(topics.Count > 0 && topics.All(t => t.IsSubscribed));
        });
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        using var timeout = new CancellationTokenSource(DeliveryBudget);
        while (!await condition())
        {
            await Task.Yield();
            timeout.Token.ThrowIfCancellationRequested();
        }
    }

    private ServiceProvider Node(string app, string source) =>
        new ServiceCollection()
            .AddLogging()
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedisStreams(o => o.MaintainerEnabled = false);
                    b.AddRedisPubSub(o => o.Enabled = true);
                    b.AddRedis();
                    b.AddInMemoryRedis();
                    b.AddMemory(o => o.BroadcastEnable = true);
                },
                o =>
                {
                    o.KeyNamespace = app;
                    o.SourceUri = new Uri($"urn:{source}-{app}");
                })
            .BuildServiceProvider();
}
