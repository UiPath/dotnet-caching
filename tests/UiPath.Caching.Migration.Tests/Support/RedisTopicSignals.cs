using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.Support;

internal sealed class RedisTopicSignals(string[] topicNames, bool streams = true)
{
    private readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly HashSet<string> _groupsMade = [with(StringComparer.Ordinal)];
    private readonly HashSet<string> _doorbellsSubscribed = [with(StringComparer.Ordinal)];
    private readonly Lock _gate = new();
    private Func<Task>? _ring;
    private PublishHold? _hold;

    public RedisTopicSignals(string topicName, bool streams = true)
        : this([topicName], streams)
    {
    }

    /// <summary>What <see cref="Add(IServiceCollection, string, bool)"/> sets, for a stack that takes its options from configuration, as a router's does.</summary>
    public static IReadOnlyDictionary<string, string?> SubscribeAtOnce { get; } = new Dictionary<string, string?>
    {
        ["Caching:Broadcast:RedisStreams:NotifySubscriberDueTime"] = "00:00:00",
        ["Caching:Broadcast:RedisPubSub:SubscriberDueTime"] = "00:00:00",
    };

    public static async Task BarrierAsync(ITopic<ICacheEvent> publisher, ITopic<ICacheEvent> subscriber, CancellationToken token, RedisTopicSignals? own = null)
    {
        var id = Guid.NewGuid().ToString("N");
        var observer = new Receipt(message => message.Id == id);
        using var subscription = subscriber.Subscribe(observer);
        var marker = new CacheEvent
        {
            Id = id,
            Source = new Uri("urn:test-topic-barrier"),
            Type = KnownEventTypes.CacheRemoved,
            Data = new CacheEventData(CacheKey.Verbatim(id)),
        };
        (await publisher.PublishAsync(marker, token)).Should().BeTrue();
        if (own?._ring is { } ring)
        {
            await ring();
        }

        await observer.Delivered.Task.WaitAsync(token);
    }

    public static async Task ObserveChangeAsync(
        ITopic<ICacheEvent> publisher,
        ITopic<ICacheEvent> subscriber,
        Func<Task> change,
        CancellationToken token,
        Predicate<ICacheEvent>? matches = null)
    {
        var observer = new Receipt(matches, listenForInvalidation: matches is null);
        using var subscription = subscriber.Subscribe(observer);
        await change();
        await observer.Delivered.Task.WaitAsync(token);
        await BarrierAsync(publisher, subscriber, token);
    }

    public static void Add(IServiceCollection services, string topicName, bool streams = true) => Add(services, [topicName], streams);

    public static void Add(IServiceCollection services, string[] topicNames, bool streams)
    {
        var signals = new RedisTopicSignals(topicNames, streams);
        services.AddSingleton(signals);
        services.PostConfigure<RedisConnectionOptions>(options => options.ConnectionFactory = signals.ConnectAsync);

        // Due at once: the node's clock is stopped, and ReadyAsync runs the timers that are due without moving it.
        services.PostConfigure<RedisStreamsTopicOptions>(options => options.NotifySubscriberDueTime = TimeSpan.Zero);
        services.PostConfigure<RedisPubSubTopicOptions>(options => options.SubscriberDueTime = TimeSpan.Zero);
    }

    /// <summary>Waits until the node hears its peers on the topic. The broadcast subscribes from a timer on the node's stopped clock, which is run here.</summary>
    public static Task ReadyAsync(IServiceProvider node, CancellationToken token) =>
        ((SignalingTimeProvider)node.GetRequiredService<TimeProvider>()).RunDueTimersUntilAsync(node.GetRequiredService<RedisTopicSignals>()._ready.Task, token);

    public Task WaitAsync(CancellationToken token) => _ready.Task.WaitAsync(token);

    /// <summary>Holds the next publish this node makes to one of its topics, as a hung broker would, until the hold is released.</summary>
    internal PublishHold HoldNextPublish()
    {
        var hold = new PublishHold();
        Volatile.Write(ref _hold, hold);
        return hold;
    }

    internal IDatabase Observe(IDatabase db) => InterceptingProxy.Wrap(db, (method, args) => method.Name switch
    {
        nameof(IDatabase.StreamAddAsync) or nameof(IDatabase.PublishAsync) or nameof(IDatabase.ScriptEvaluateAsync)
            when Volatile.Read(ref _hold) is not null && IsPublish(method, args) && args.Any(IsTopicArgument) && Interlocked.Exchange(ref _hold, null) is { } hold =>
            HeldPublish(hold, method, db, args),

        // A Pub/Sub publish goes through the database the connection hands out, so while a hold waits that connection is observed too.
        "get_Multiplexer" when Volatile.Read(ref _hold) is not null => Observe(db.Multiplexer),
        nameof(IDatabase.ExecuteAsync) when streams && args is ["XGROUP", object[] { Length: >= 3 } command] && TopicOf(command[1]) is { } topic =>
            CreatedAsync(topic, db.ExecuteAsync("XGROUP", command)),
        nameof(IDatabase.StreamCreateConsumerGroupAsync)
            when streams && args is [RedisKey key, RedisValue group, var position, bool createStream, CommandFlags flags] && TopicOf(key) is { } topic =>
            CreatedAsync(topic, db.StreamCreateConsumerGroupAsync(key, group, (RedisValue?)position, createStream, flags)),
        _ => InterceptingProxy.Proceed,
    });

    internal ISubscriber Observe(ISubscriber subscriber) => InterceptingProxy.Wrap(subscriber, (method, args) =>
    {
        if (streams && method.Name == nameof(ISubscriber.SubscribeAsync) &&
            args is [RedisChannel doorbell, Action<RedisChannel, RedisValue> ring, CommandFlags ringFlags] && TopicOf(doorbell) is { } topic)
        {
            if (topic == topicNames[0])
            {
                _ring = () => subscriber.PublishAsync(doorbell, "urn:test-topic-barrier");
            }

            return SubscribedAsync(topic, subscriber.SubscribeAsync(doorbell, ring, ringFlags));
        }

        if (!streams && method.Name == nameof(ISubscriber.Subscribe) &&
            args is [RedisChannel channel, Action<RedisChannel, RedisValue> handler, CommandFlags flags] && TopicOf(channel) is { } subscribed)
        {
            subscriber.Subscribe(channel, handler, flags);
            Mark(_groupsMade, subscribed);
            Mark(_doorbellsSubscribed, subscribed);
            return null;
        }

        return InterceptingProxy.Proceed;
    });

    // A subscribe that finds the subscription connection down is tried again a timer period later, which a stopped clock never reaches.
    private static async Task SubscriptionConnectedAsync(ConnectionMultiplexer mux, CancellationToken token)
    {
        using var restored = new SemaphoreSlim(0);
        void Restored(object? sender, ConnectionFailedEventArgs e) => restored.Release();
        mux.ConnectionRestored += Restored;
        try
        {
            // Only once commands go through: a server that is not there is the test's to report.
            var subscriber = mux.GetSubscriber();
            while (mux.IsConnected && !subscriber.IsConnected())
            {
                await restored.WaitAsync(token);
            }
        }
        finally
        {
            mux.ConnectionRestored -= Restored;
        }
    }

    private static async Task<T> HeldAsync<T>(PublishHold hold, MethodInfo method, object target, object?[] args)
    {
        hold.TakenSource.TrySetResult();
        await hold.ReleasedSource.Task;
        return await (Task<T>)method.Invoke(target, args)!;
    }

    // The publish call is answered with a task of its own result type, so the caller cannot tell it from the broker's.
    private static object HeldPublish(PublishHold hold, MethodInfo method, object target, object?[] args) =>
        typeof(RedisTopicSignals).GetMethod(nameof(HeldAsync), BindingFlags.NonPublic | BindingFlags.Static)!
            .MakeGenericMethod(method.ReturnType.GetGenericArguments()[0])
            .Invoke(null, [hold, method, target, args])!;

    // The stream reader also evaluates a script on the topic's key (check and read), so a script is a publish only when it adds to the stream: it holds the XADD and the reader's script does not.
    private static bool IsPublish(MethodInfo method, object?[] args) =>
        method.Name != nameof(IDatabase.ScriptEvaluateAsync) || args is [string script, ..] && script.Contains("'XADD'", StringComparison.Ordinal);

    private async ValueTask<IConnectionMultiplexer> ConnectAsync(ConfigurationOptions configuration, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var mux = await ConnectionMultiplexer.ConnectAsync(configuration);
        await SubscriptionConnectedAsync(mux, token);
        return Observe(mux);
    }

    private IConnectionMultiplexer Observe(IConnectionMultiplexer mux) => InterceptingProxy.Wrap(mux, (method, args) => method.Name switch
    {
        nameof(IConnectionMultiplexer.GetDatabase) => Observe(mux.GetDatabase((int)args[0]!, args[1])),
        nameof(IConnectionMultiplexer.GetSubscriber) => Observe(mux.GetSubscriber(args[0])),
        _ => InterceptingProxy.Proceed,
    });

    private bool IsTopicArgument(object? argument) =>
        argument is RedisKey[] keys ? keys.Any(key => TopicOf(key) is not null) : argument is RedisKey or RedisChannel && TopicOf(argument) is not null;

    private string? TopicOf(object? name) =>
        name?.ToString() is { } text ? Array.Find(topicNames, topic => text.Contains(topic, StringComparison.OrdinalIgnoreCase)) : null;

    private async Task SubscribedAsync(string topic, Task subscribing)
    {
        await subscribing;
        Mark(_doorbellsSubscribed, topic);
    }

    private async Task<T> CreatedAsync<T>(string topic, Task<T> creating)
    {
        var result = await creating;
        Mark(_groupsMade, topic);
        return result;
    }

    // A stream is heard once its group is made and its doorbell subscribed: the reader is woken for every entry added from then on. A Pub/Sub channel is heard once subscribed.
    private void Mark(HashSet<string> step, string topic)
    {
        lock (_gate)
        {
            step.Add(topic);
            if (_groupsMade.Count == topicNames.Length && _doorbellsSubscribed.Count == topicNames.Length)
            {
                _ready.TrySetResult();
            }
        }
    }

    /// <summary>A publish held back by <see cref="HoldNextPublish"/>: <see cref="Taken"/> completes when a publish waits, and <see cref="Release"/> lets it go.</summary>
    internal sealed class PublishHold
    {
        public Task Taken => TakenSource.Task;

        internal TaskCompletionSource TakenSource { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource ReleasedSource { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Release() => ReleasedSource.TrySetResult();
    }

    private sealed class Receipt(Predicate<ICacheEvent>? matches, bool listenForInvalidation = false) : IObserver<ICacheEvent>, IMissedEventsObserver
    {
        public TaskCompletionSource Delivered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void OnNext(ICacheEvent value)
        {
            if (matches?.Invoke(value) == true)
            {
                Delivered.TrySetResult();
            }
        }

        public void OnEventsMissed(MissedEventsReason reason)
        {
            if (listenForInvalidation && reason == MissedEventsReason.Lost)
            {
                Delivered.TrySetResult();
            }
        }

        public void OnCompleted() => Delivered.TrySetCanceled();

        public void OnError(Exception error) => Delivered.TrySetException(error);
    }
}
