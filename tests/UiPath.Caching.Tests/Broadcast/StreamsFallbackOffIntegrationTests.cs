using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Redis;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Broadcast;

/// <summary>A server that refuses Streams: the topics move to Pub/Sub, or turn off when Pub/Sub is refused too, and the cache keeps working.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class StreamsFallbackOffIntegrationTests(RedisContainerFixture fixture) : IAsyncLifetime
{
    private readonly string _app = $"off{Guid.NewGuid():N}"[..10];
    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly TaskCompletionSource _off = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private ConnectionMultiplexer? _admin;
    private ServiceProvider? _node;
    private ServiceProvider? _peer;
    private string? _user;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        _telemetry.EventRecorded += record =>
        {
            if (record.Name == Metrics.TransportChanged && record.Properties?[Metrics.TransportTo] == Metrics.TransportOff)
            {
                _off.TrySetResult();
            }
        };
        if (fixture.Enabled)
        {
            _admin = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        }
    }

    public async ValueTask DisposeAsync()
    {
        // The node first: its topics and probe stop before the user they connect as goes.
        _node?.Dispose();
        _peer?.Dispose();
        if (_admin is not null)
        {
            if (_user is not null)
            {
                await RedisTestKeys.OnPrimariesAsync(_admin, "ACL", "DELUSER", _user);
            }

            await _admin.DisposeAsync();
        }
    }

    [Fact]
    public async Task A_layered_write_succeeds_and_the_topic_is_off_when_the_server_refuses_Streams_and_Pub_Sub()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.SupportsAcl, "Needs ACL SETUSER, which this server does not allow.");
        var user = $"it-nobroadcast-{Guid.NewGuid():N}"[..20];
        string[] rules = ["on", ">pw", "~*", "&*", "+@all", "-@stream", "-xgroup", "-xadd", "-xreadgroup", "-publish", "-subscribe"];
        // A server without sharded Pub/Sub refuses its commands already, and ACL SETUSER rejects a rule naming an unknown command.
        await RedisTestKeys.OnPrimariesAsync(_admin!, "ACL", ["SETUSER", user, .. rules, .. (string[])(fixture.SupportsShardedPubSub ? ["-spublish", "-ssubscribe"] : [])]);
        _user = user;
        _node = Node($"{fixture.ConnectionString},user={user},password=pw");
        var cache = _node.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemoryRedis);
        var capability = BroadcastCapability.For(_node.GetRequiredService<IRedisConnector>());
        var key = $"it-{Guid.NewGuid():N}";

        (await cache.SetAsync(key, "value", Ct)).Should().BeTrue("Off publishes true, so the write is not reported as unbroadcast");

        await _off.Task.WaitAsync(Ct);
        capability.PubSubIsRefused.Should().BeTrue("the refused PUBLISH or SUBSCRIBE latched");
        var topics = _node.GetRequiredService<RedisStreamsTopicProvider>().CreatedTopics().OfType<StreamsFallbackTopic>().ToList();
        topics.Should().NotBeEmpty();
        topics.Should().OnlyContain(t => !t.OnStreams && !t.IsSubscribed, "the topic is Off");
        (await cache.GetAsync<string>(key, Ct)).Should().Be("value", "the local tier serves it");
        (await cache.SetAsync(key, "second", Ct)).Should().BeTrue();
        (await cache.GetAsync<string>(key, Ct)).Should().Be("second");
    }

    [Fact]
    public async Task A_server_that_refuses_Streams_moves_the_topics_to_Pub_Sub_and_the_other_node_hears_a_publish()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.SupportsAcl, "Needs ACL SETUSER, which this server does not allow.");
        var user = $"it-nostreams-{Guid.NewGuid():N}"[..20];
        await RedisTestKeys.OnPrimariesAsync(_admin!, "ACL", "SETUSER", user, "on", ">pw", "~*", "&*", "+@all", "-@stream");
        _user = user;
        var connectionString = $"{fixture.ConnectionString},user={user},password=pw";
        var peerTelemetry = new RecordingTelemetryProvider();
        var moved = MovedToPubSub(_telemetry);
        var peerMoved = MovedToPubSub(peerTelemetry);
        _node = Node(connectionString);
        _peer = Node(connectionString, "b", peerTelemetry);
        var key = new DefaultTopicKeyStrategy().GetTopicKey(typeof(string));
        var topic = _node.GetRequiredService<RedisStreamsTopicProvider>().Create(key);
        var peerTopic = _peer.GetRequiredService<RedisStreamsTopicProvider>().Create(key);
        var heard = new Heard();
        using var subscription = peerTopic.Subscribe(heard);

        await Task.WhenAll(moved, peerMoved).WaitAsync(Ct);
        topic.Transport.Should().Be(Metrics.TransportPubSub);
        peerTopic.Transport.Should().Be(Metrics.TransportPubSub);
        // The provider hands back the topic made above, now on its Pub/Sub channel, and waits for its subscription.
        await _peer.ListenAsync();
        // The publishing node's connection too: a publish while it still connects is reported unsent.
        await _node.SubscriptionConnectedAsync();
        var removed = _node.GetRequiredService<ICacheEventFactory>().Create("test", KnownEventTypes.CacheRemoved, new CacheEventData("order:1"), "1");
        (await topic.PublishAsync(removed, Ct)).Should().BeTrue();

        (await heard.Next.Task.WaitAsync(Ct)).Id.Should().Be("1");
        BroadcastCapability.For(_peer.GetRequiredService<IRedisConnector>()).PubSubIsRefused.Should().BeFalse();
    }

    private static Task MovedToPubSub(RecordingTelemetryProvider telemetry)
    {
        var moved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        telemetry.EventRecorded += record =>
        {
            if (record.Name == Metrics.TransportChanged && record.Properties?[Metrics.TransportTo] == Metrics.TransportPubSub)
            {
                moved.TrySetResult();
            }
        };
        return moved.Task;
    }

    private ServiceProvider Node(string connectionString, string source = "a", RecordingTelemetryProvider? telemetry = null) =>
        new ServiceCollection()
            .AddSingleton<TimeProvider>(_clock)
            .AddSingleton<ICachingTelemetryProvider>(telemetry ?? _telemetry)
            .SubscribeBroadcastAtOnce()
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = connectionString);
                    b.AddRedis();
                    b.AddRedisStreams(o => o.MaintainerEnabled = false);
                    b.AddBroadcast();
                    b.AddInMemoryRedis(o => o.LocalMaxExpiration = TimeSpan.FromMinutes(1));
                },
                o =>
                {
                    o.AppShortName = _app;
                    o.SourceUri = new Uri($"urn:{source}-{_app}");
                    o.DefaultTopic = KnownTopicNames.RedisStreams;
                })
            .BuildServiceProvider();

    private sealed class Heard : IObserver<ICacheEvent>
    {
        public TaskCompletionSource<ICacheEvent> Next { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void OnNext(ICacheEvent value) => Next.TrySetResult(value);

        public void OnError(Exception error)
        {
        }

        public void OnCompleted()
        {
        }
    }
}
