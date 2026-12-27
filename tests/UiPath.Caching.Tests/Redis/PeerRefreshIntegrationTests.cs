using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Broadcast;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

/// <summary>Two nodes on one Redis with broadcast: a peer's write refreshes the local copy instead of dropping it.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class PeerRefreshIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    private readonly RedisTestSignals _signals = new();
    private readonly string _app = $"pr{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];
    private bool _onStreams = true;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_peer_keeps_serving_its_copy_and_then_serves_the_new_value()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var telemetry = new RecordingTelemetryProvider();
        var writer = await NodeAsync("a");
        var peer = await NodeAsync("b", telemetry);
        var before = await WarmAsync(writer, peer, telemetry);
        var key = Unique();
        // The peer's own write is not heard back, so no event of the old value can reach the copy.
        (await peer.SetAsync(key, "old", Ct)).Should().BeTrue();
        (await peer.GetAsync<string>(key, Ct)).Should().Be("old");

        (await writer.SetAsync(key, "new", Ct)).Should().BeTrue();
        Read();
        var seen = new List<string?>();
        var arrived = await EventuallyAsync(async () =>
        {
            var value = await peer.GetAsync<string>(key, Ct);
            seen.Add(value);
            return value == "new";
        });

        arrived.Should().BeTrue();
        seen.Should().OnlyContain(v => v == "old" || v == "new", "the peer serves its copy until the refresh replaces it, and never misses");
        (await EventuallyAsync(() => Task.FromResult(telemetry.Metrics.Skip(before).Any(m => m.Name == "uipath.caching.peer_refresh.kept")))).Should().BeTrue("the peer's own refresh read installed the new value");
        telemetry.Metrics.Skip(before).Where(m => m.Name == "uipath.caching.peer_refresh.started").Sum(m => m.Value).Should().Be(1, "a drop-and-read-through would start no refresh");
    }

    [Fact]
    public async Task A_peer_batch_of_20_keys_in_one_slot_is_refreshed_in_at_most_two_reads()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var telemetry = new RecordingTelemetryProvider();
        var writer = await NodeAsync("a");
        var peer = await NodeAsync("b", telemetry);
        Assert.SkipUnless(_onStreams, "The two reads count the peer's refresh over one stream event; this server's topics broadcast over Pub/Sub, where a warm-up can miss events.");
        var before = await WarmAsync(writer, peer, telemetry);
        var keys = Enumerable.Range(0, 20).Select(i => (CacheKey)$"{{t{_app}}}-{i}-{Guid.NewGuid():N}").ToArray();
        // The peer's own write is not heard back, so no event of the old values can reach the copies.
        (await peer.SetManyAsync(keys.Select(k => new KeyValuePair<CacheKey, string?>(k, "old")), (CachePolicy?)null, Ct)).Should().BeEmpty();
        foreach (var key in keys)
        {
            (await peer.GetAsync<string>(key, null, Ct)).Should().Be("old");
        }

        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var layered = (MultilayerCache)peer;
        layered.PeerRefreshHold = release.Task;
        (await writer.SetManyAsync(keys.Select(k => new KeyValuePair<CacheKey, string?>(k, "new")), (CachePolicy?)null, Ct)).Should().BeEmpty();
        Read();
        await EventuallyAsync(() => Task.FromResult(layered.RunsInFlight >= keys.Length));
        release.SetResult();

        foreach (var key in keys)
        {
            (await EventuallyAsync(async () => await peer.GetAsync<string>(key, null, Ct) == "new")).Should().BeTrue($"the peer refreshes {key.Name}");
        }

        (await EventuallyAsync(() => Task.FromResult(telemetry.Metrics.Skip(before).Where(m => m.Name == "uipath.caching.peer_refresh.started").Sum(m => m.Value) >= 20))).Should().BeTrue();
        telemetry.Metrics.Skip(before).Where(m => m.Name == "uipath.caching.peer_refresh.started").Sum(m => m.Value).Should().Be(20);
        telemetry.Metrics.Skip(before).Count(m => m.Name == "uipath.caching.peer_refresh.read_ms").Should().BeLessThanOrEqualTo(2);
    }

    [Fact]
    public async Task A_removal_still_drops_on_the_peer()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var telemetry = new RecordingTelemetryProvider();
        var writer = await NodeAsync("a");
        var peer = await NodeAsync("b", telemetry);
        var before = await WarmAsync(writer, peer, telemetry);
        var key = Unique();
        (await peer.SetAsync(key, "v", Ct)).Should().BeTrue();
        (await peer.GetAsync<string>(key, Ct)).Should().Be("v");

        await writer.RemoveAsync<string>(key, Ct);
        Read();

        (await EventuallyAsync(async () => await peer.GetAsync<string>(key, Ct) is null)).Should().BeTrue("a removal is dropped, not refreshed");
        telemetry.Metrics.Skip(before).Should().NotContain(m => m.Name == "uipath.caching.peer_refresh.started", "a removal starts no refresh");
    }

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }

        GC.SuppressFinalize(this);
    }

    // The peer's subscription starts while its first read returns; a write before its consumer group exists is reported as a gap that clears the peer's copies instead of refreshing them. Returns the telemetry metrics the warm-up produced, which the test skips.
    private static string Unique() => $"it-{Guid.NewGuid():N}";

    private void Read()
    {
        foreach (var topic in _nodes.SelectMany(n => n.GetRequiredService<RedisStreamsTopicProvider>().CreatedTopics()))
        {
            BroadcastNodeSignals.Read(topic);
        }
    }

    // A group made after the writer's entry would skip it, and on a clock that stands still the skip check cannot place the subscriber's join before that entry.
    private async Task SubscribedAsync()
    {
        foreach (var node in _nodes)
        {
            var clock = (ManualTimeProvider)node.GetRequiredService<TimeProvider>();
            foreach (var topic in node.GetRequiredService<RedisStreamsTopicProvider>().CreatedTopics())
            {
                BroadcastNodeSignals.Read(topic);
                await clock.WhenTimerAsync(() => ((ITopicSubscriptionState)topic).IsSubscribed);
            }
        }
    }

    private Task<bool> EventuallyAsync(Func<Task<bool>> condition) => _signals.UntilAsync(condition, Ct);

    private async Task<ICache> NodeAsync(string source, ICachingTelemetryProvider? telemetry = null)
    {
        var clock = new ManualTimeProvider(fixture.TimeOrigin);
        var services = new ServiceCollection().AddSingleton<TimeProvider>(clock).WithoutResilience();
        if (telemetry is not null)
        {
            services.AddSingleton(telemetry);
        }

        var provider = services
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis();
                    b.AddBroadcast();
                    b.AddInMemoryRedis(o => o.LocalMaxExpiration = TimeSpan.FromMinutes(1));
                },
                o =>
                {
                    o.KeyNamespace = _app;
                    o.SourceUri = new Uri($"urn:{source}-{_app}");
                })
            .ObserveRedisSignals(_signals)
            .BuildServiceProvider();
        _nodes.Add(provider);
        await StreamsReady.AwaitAsync(provider);
        var cache = provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemoryRedis);
        _onStreams &= await StreamsReady.AwaitAsync(provider);
        foreach (var topic in provider.GetRequiredService<RedisStreamsTopicProvider>().CreatedTopics())
        {
            await BroadcastNodeSignals.ReadyAsync(topic, clock);
        }

        return cache;
    }

    private async Task<int> WarmAsync(ICache writer, ICache peer, RecordingTelemetryProvider telemetry)
    {
        var key = Unique();
        // The peer writes the old value itself, so only the writer's one event can reach its copy.
        (await peer.SetAsync(key, "old", Ct)).Should().BeTrue();
        (await peer.GetAsync<string>(key, Ct)).Should().Be("old");
        await SubscribedAsync();
        (await writer.SetAsync(key, "new", Ct)).Should().BeTrue();
        Read();
        (await EventuallyAsync(async () => await peer.GetAsync<string>(key, Ct) == "new")).Should().BeTrue("the peer's subscription to the topic is live");

        // The refresh the warm-up's own write may have started ends, and is reported, before the test counts from here.
        var cache = (MultilayerCache)peer;
        (await EventuallyAsync(() => Task.FromResult(cache.RunsInFlight == 0))).Should().BeTrue("the warm-up's refresh ended");
        cache.FlushPeerRefreshMetrics();
        return telemetry.Metrics.Count;
    }

}
