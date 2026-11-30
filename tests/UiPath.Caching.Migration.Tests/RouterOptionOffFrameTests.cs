using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

// The router's stack refuses EntryMetadataEnabled, so on the library path with no move on it is the node with the option off.
// A windowed frame set raw stands for one that a group left behind. The test pins the documented limit of the four commands.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class RouterOptionOffFrameTests(RedisFixture fixture) : IAsyncLifetime
{
    private const string Skip = "Set RUN_REDIS_INTEGRATION_TESTS=1 (Redis at 127.0.0.1:6379) to run.";
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(60);

    private readonly string _cacheName = $"Of{Guid.NewGuid():N}"[..12];
    private ConnectionMultiplexer? _redis;
    private SignalingTimeProvider _clock = new(DateTimeOffset.UnixEpoch);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        if (fixture.Enabled)
        {
            _redis = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
            _clock = new SignalingTimeProvider(await _redis.GetServer(_redis.GetEndPoints()[0]).TimeAsync());
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_redis is not null)
        {
            await _redis.DisposeAsync();
        }
    }

    [Fact]
    public async Task Through_the_router_the_four_commands_answer_as_on_a_node_with_the_option_off()
    {
        Assert.SkipUnless(fixture.Enabled, Skip);
        await using var provider = Provider();
        var router = provider.GetRequiredService<IRouter>();
        await RouterTestBase.WaitForLibraryAsync(router, Ct);
        router.Mode.Should().Be(RouterMode.Library);
        var cache = router.Get<List<long>>(_cacheName);
        var db = _redis!.GetDatabase();
        var key = (RedisKey)$"n:{_cacheName},c:framed";
        var frame = Redis.EntryFrame.Write(InPlaceEnvelope.Write(new List<long> { 1, 2 }), _clock.GetUtcNow() - TimeSpan.FromSeconds(5), Window, null);
        await db.StringSetAsync(key, frame, Window);
        try
        {
            (await cache.ContainsAsync("framed", Ct)).Should().BeTrue("the command answers from the key, which still has life");
            (await cache.TimeToLiveAsync("framed", Ct)).Should().BeGreaterThan(TimeSpan.FromSeconds(30), "the key's life, not the frame's");
            (await cache.ExpireTimeAsync("framed", Ct)).Should().BeAfter(_clock.GetUtcNow().AddSeconds(30));

            (await cache.GetAsync("framed", Ct)).Should().BeNull("a value read judges the frame, which has expired");
            (await cache.TryAddAsync("framed", [9], TimeSpan.FromMinutes(10), Ct)).Should().BeFalse("an add loses to an expired frame until the key leaves");
            await SettleAsync(cache);

            // The refresh is fire and forget on this stack, so its answer says nothing; the next command on the same connection sees its effect.
            await cache.RefreshAsync("framed", TimeSpan.FromMinutes(10), Ct);
            await SettleAsync(cache);
            (await cache.TimeToLiveAsync("framed", Ct)).Should().BeGreaterThan(TimeSpan.FromMinutes(9), "the refresh set the TTL of the key and read nothing");
            ((byte[]?)await db.StringGetAsync(key)).Should().Equal(frame, "the frame is as it was");

            var filled = await cache.TryFillAsync("framed", [7], TimeSpan.FromMinutes(10), Ct);

            filled.Outcome.Should().Be(FillOutcome.Added, "a fill replaces an expired frame");
            (await cache.GetAsync("framed", Ct)).Should().Equal([7]);
            ((byte[]?)await db.StringGetAsync(key)).Should().Equal(InPlaceEnvelope.Write(new List<long> { 7 }));
        }
        finally
        {
            await SettleAsync(cache);
            await db.KeyDeleteAsync(key);
        }
    }

    /// <summary>Advances the router clock after the pending-write worker registers its timer.</summary>
    private async Task SettleAsync(ICache<List<long>> cache)
    {
        var routed = (IRouterParticipant)cache;
        var pending = routed.PendingKeys();
        if (pending.Count > 0)
        {
            var delay = pending.Max(item => item.Until) - _clock.GetUtcNow();
            await _clock.WaitForTimerAsync(delay, Ct);
            _clock.Advance(delay);
        }

        await routed.WhenPendingSettledAsync().WaitAsync(Ct);
    }

    private ServiceProvider Provider()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:AppShortName"] = "oftest",
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = fixture.ConnectionString,
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
        }).Build();
        var source = new InPlaceSource(_redis!, _cacheName);
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(_clock);
        services.AddCaching(configuration, builder => builder.AddRedisConnection());
        services.AddCachingRouter(configuration, router =>
        {
            router.UseLibraryWhen(_ => true);
            router.UseEnvelope(new InPlaceEnvelopeProxy());
            router.Add(new RouterCacheRegistration<List<long>> { Name = _cacheName, Group = "ofg", Source = source, RedisKey = source.RedisKey });
        });
        var provider = services.BuildServiceProvider();
        _ = provider.GetRequiredService<IRouter>();
        return provider;
    }
}
