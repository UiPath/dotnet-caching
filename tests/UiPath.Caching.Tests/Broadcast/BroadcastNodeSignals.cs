using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.CloudEvents;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Broadcast;

internal sealed class BroadcastNodeSignals : IObserver<ICacheEvent>, IMissedEventsObserver, IDisposable
{
    /// <summary>The longest <see cref="ReadyAsync"/> waits for a Pub/Sub subscription, so a regression fails instead of hanging.</summary>
    private static readonly TimeSpan WaitBound = TimeSpan.FromSeconds(30);

    private readonly ManualTimeProvider _clock;
    private readonly List<IDisposable> _subscriptions = [];
    private readonly List<ITopic<ICacheEvent>> _topics = [];
    private readonly TaskCompletionSource _received = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _refreshed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private TaskCompletionSource? _marker;
    private string? _markerId;
    private bool _armed;
    private string? _key;

    private BroadcastNodeSignals(ManualTimeProvider clock) => _clock = clock;

    /// <summary>Whether the node's InMemoryRedis cache broadcasts over Pub/Sub; Pub/Sub being enabled is not enough, since it is on by default beside Streams.</summary>
    public static bool UsesPubSub(IServiceProvider node) =>
        string.Equals(
            node.GetRequiredService<IOptions<InMemoryRedisCacheOptions>>().Value.Topic ?? node.GetRequiredService<IOptions<CacheOptions>>().Value.DefaultTopic,
            KnownTopicNames.RedisPubSub,
            StringComparison.OrdinalIgnoreCase);

    public static async Task<BroadcastNodeSignals> AttachAsync(ServiceProvider node, string key)
    {
        var clock = (ManualTimeProvider)node.GetRequiredService<TimeProvider>();
        var signals = new BroadcastNodeSignals(clock) { _key = key };
        var pubSub = node.GetRequiredService<RedisPubSubTopicProvider>();
        var usesPubSub = UsesPubSub(node);
        var topics = usesPubSub
            ? pubSub.CreatedTopics().ToArray()
            : [.. node.GetRequiredService<RedisStreamsTopicProvider>().CreatedTopics()];
        foreach (var topic in topics)
        {
            signals._topics.Add(topic);
            signals._subscriptions.Add(topic.Subscribe(signals));
            await node.SubscriptionConnectedAsync();
            await ReadyAsync(topic, clock);

            signals._markerId = Guid.NewGuid().ToString("N");
            signals._marker = new(TaskCreationOptions.RunContinuationsAsynchronously);
            var options = Options.Create(new CacheOptions { SourceUri = new Uri("urn:test-signal") });
            ICacheEventFactory factory = node.GetRequiredService<ICacheEventFactory>() is CloudCacheEventFactory
                ? new CloudCacheEventFactory(options)
                : new CacheEventFactory(options);
            var marker = factory.Create("test", KnownEventTypes.CacheRemoved, new CacheEventData(signals._markerId), signals._markerId);
            (await topic.PublishAsync(marker, TestContext.Current.CancellationToken)).Should().BeTrue();
            if (!usesPubSub)
            {
                await signals.TickAsync();
            }
            await signals._marker.Task.WaitAsync(TestContext.Current.CancellationToken);
        }
        signals._marker = null;
        signals._armed = true;
        var telemetry = (RecordingTelemetryProvider)node.GetRequiredService<ICachingTelemetryProvider>();
        telemetry.MetricRecorded += metric =>
        {
            if (metric.Name is "uipath.caching.peer_refresh.kept" or "uipath.caching.peer_refresh.discarded" or "uipath.caching.peer_refresh.dropped")
            {
                signals._refreshed.TrySetResult();
            }
        };
        return signals;
    }

    /// <summary>Waits until the topic hears its peers. The node must run <see cref="ResilienceServiceCollectionExtensions.WithoutResilience"/>: a timeout of its pipeline is a timer on the same clock, which this would take for the topic's and run out.</summary>
    public static async Task ReadyAsync(ITopic<ICacheEvent> topic, ManualTimeProvider clock, TimeSpan? due = null)
    {
        if (topic is RedisPubSubTopic<ICacheEvent> channel)
        {
            var subscribed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            channel.Subscribed += () => subscribed.TrySetResult();
            clock.Advance(due ?? TimeSpan.FromSeconds(5));
            if (!channel.IsSubscribed)
            {
                await subscribed.Task.WaitAsync(WaitBound, TestContext.Current.CancellationToken);
            }
        }
        else
        {
            await clock.WhenTimerAsync(() => clock.HasTimers);
            clock.Advance(TimeSpan.FromSeconds(1));
            await clock.WhenTimerAsync(() => ((ITopicSubscriptionState)topic).IsSubscribed && clock.HasTimers);
        }
    }

    /// <summary>The topic a Streams topic with a Pub/Sub fallback runs on now; any other topic is its own.</summary>
    public static ITopic<ICacheEvent>? Inner(ITopic<ICacheEvent> topic)
    {
        if (topic is not StreamsFallbackTopic)
        {
            return topic;
        }

        var state = typeof(StreamsFallbackTopic).GetField("_state", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(topic)!;
        return (ITopic<ICacheEvent>?)state.GetType().GetProperty("Inner")!.GetValue(state);
    }

    public static void Read(ITopic<ICacheEvent> topic)
    {
        topic = Inner(topic)!;
        if (topic is RedisStreamsTopic<ICacheEvent>)
        {
            var waiter = (SignalingFetchWaiter)typeof(RedisStreamsTopic<ICacheEvent>).GetField("_waiter", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(topic)!;
            waiter.Signal();
        }
    }

    public Task TickAsync()
    {
        _clock.Advance(TimeSpan.FromSeconds(1));
        foreach (var topic in _topics)
        {
            Read(topic);
        }
        return Task.CompletedTask;
    }

    public async Task ReceivedAsync(object cache)
    {
        await _received.Task.WaitAsync(TestContext.Current.CancellationToken);
        var pending = cache switch
        {
            MultilayerCache value => value.RunsInFlight,
            MultilayerHashCache hash => hash.RunsInFlight,
            _ => 0,
        };
        if (pending > 0)
        {
            await _refreshed.Task.WaitAsync(TestContext.Current.CancellationToken);
        }
    }

    public void OnNext(ICacheEvent value)
    {
        if (value.Id == _markerId)
        {
            _marker?.TrySetResult();
        }
        else if (_armed && value.Key == _key)
        {
            _received.TrySetResult();
        }
    }

    public void OnEventsMissed(MissedEventsReason reason)
    {
        if (_armed && reason == MissedEventsReason.Lost)
        {
            _received.TrySetResult();
        }
    }

    public void OnError(Exception error) => _received.TrySetException(error);

    public void OnCompleted() { }

    public void Dispose()
    {
        foreach (var subscription in _subscriptions)
        {
            subscription.Dispose();
        }
    }
}


