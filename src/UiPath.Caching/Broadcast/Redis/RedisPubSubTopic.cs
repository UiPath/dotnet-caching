using UiPath.Caching.Policies;

namespace UiPath.Caching.Broadcast.Redis;

public sealed partial class RedisPubSubTopic<T> : ITopic<T>, ITopicSubscriptionState, IDetachableTopic<T>
     where T : IEvent
{
    private readonly RedisChannel _redisChannel;
    private readonly CancellationTokenSource _stopTokenSource;
    private readonly IEventSubject<T> _subject;
    private readonly IRedisConnector _redis;
    private readonly ILogger _logger;
    private readonly IEventFormatterProxy<T> _formatter;
    private readonly IResiliencePipeline _write;
    private readonly RedisPubSubSubjectWriter<T> _subscriber;
    private readonly EventDispatcher<T> _dispatcher;
    private readonly IConnectionState _connectionState;
    private readonly RedisPubSubTopicOptions _options;
    private readonly Lock _refusedGate = new();
    private Action<Exception>? _refused;
    private bool _disposed;

    public RedisPubSubTopic(
        TopicKey topicKey,
        Uri sourceUri,
        IConnectionState connectionState,
        IRedisConnector redis,
        IRedisChannelStrategy redisChannelStrategy,
        Func<IEventSubject<T>> subjectFactory,
        IEventFormatterProxy<T> formatter,
        IResiliencePipelineProvider resiliencePipelineProvider,
        RedisPubSubTopicOptions options,
        ILogger<RedisPubSubTopic<T>> logger,
        CancellationToken stopToken)
        : this(topicKey, sourceUri, connectionState, redis, redisChannelStrategy, subjectFactory, formatter, resiliencePipelineProvider, options, logger, TimeProvider.System, stopToken)
    {
    }

    public RedisPubSubTopic(
        TopicKey topicKey,
        Uri sourceUri,
        IConnectionState connectionState,
        IRedisConnector redis,
        IRedisChannelStrategy redisChannelStrategy,
        Func<IEventSubject<T>> subjectFactory,
        IEventFormatterProxy<T> formatter,
        IResiliencePipelineProvider resiliencePipelineProvider,
        RedisPubSubTopicOptions options,
        ILogger<RedisPubSubTopic<T>> logger,
        TimeProvider clock,
        CancellationToken stopToken)
    {
        TopicKey = topicKey;
        _connectionState = connectionState;
        _redisChannel = redisChannelStrategy.GetRedisChannel(topicKey);
        _stopTokenSource = CancellationTokenSource.CreateLinkedTokenSource(stopToken);
        _formatter = formatter;
        _write = DefaultResiliencePipeline.ForRemovals(resiliencePipelineProvider.Get(ResiliencePipelineNames.Write), repeatable: false);
        _redis = redis;
        _logger = logger;
        _options = options;
        _subject = subjectFactory();
        var dropped = new DroppedEvents(topicKey, () => _subject.Invalidate(MissedEventsReason.Lost), _logger);
        var channel = ChannelHelper.Create<T>(options.ConsumerCapacity < 1, options.ConsumerCapacity, options.FullMode, _ => dropped.Dropped());
        _subscriber = new RedisPubSubSubjectWriter<T>(sourceUri, _redisChannel, _redis, channel, _formatter, options, _logger, () => _subject.Invalidate(MissedEventsReason.SubscriptionGap), dropped.Dropped, clock);
        _dispatcher = new EventDispatcher<T>(topicKey, channel, _subject, _logger, _stopTokenSource.Token);
    }

    /// <summary>Raised when the server refuses a publish or the subscription (unknown command or missing permission), besides the usual log and retry; nobody listening changes nothing.</summary>
    event Action<Exception>? ITopic<T>.Refused
    {
        add
        {
            lock (_refusedGate)
            {
                _refused += value;
                _subscriber.Refused += value;
            }
        }
        remove
        {
            lock (_refusedGate)
            {
                _refused -= value;
                _subscriber.Refused -= value;
            }
        }
    }

    internal event Action? Subscribed
    {
        add => _subscriber.Subscribed += value;
        remove => _subscriber.Subscribed -= value;
    }

    public TopicKey TopicKey { get; }

    public EventHandler? OnDisposed { get; set; }

    public bool IsSubscribed => _subscriber.IsSubscribed;

    string? ITopic<T>.Transport => Metrics.TransportPubSub;

    internal string ChannelName => _redisChannel.ToString();

    internal bool IsPattern => _redisChannel.IsPattern;

    internal bool Countable => !_redisChannel.IsPattern && !_redisChannel.IsSharded;

    public IDisposable Subscribe(IObserver<T> observer)
    {
        var mark = _subscriber.MarkSubscribed();
        var subscription = _subject.Subscribe(observer);
        TellActivatedSince(mark, observer);
        return subscription;
    }

    bool IDetachableTopic<T>.TryAttach(ITopicObserver<T> observer)
    {
        // A subject from outside the library hands out its own subscription.
        if (_subject is not KeyedSubject<T> keyed)
        {
            return false;
        }

        var mark = _subscriber.MarkSubscribed();
        keyed.Attach(observer);
        TellActivatedSince(mark, observer);
        return true;
    }

    void IDetachableTopic<T>.Detach(ITopicObserver<T> observer) => (_subject as KeyedSubject<T>)?.Detach(observer);

    IDisposable? IDetachableTopic<T>.SubscribeAfterKeys(IObserver<T> observer)
    {
        // A subject from outside the library tells its observers in its own order.
        if (_subject is not KeyedSubject<T> keyed || observer is ITopicObserver<T>)
        {
            return null;
        }

        var mark = _subscriber.MarkSubscribed();
        var subscription = keyed.SubscribeAfterKeys(observer);
        TellActivatedSince(mark, observer);
        return subscription;
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    public async ValueTask<bool> PublishAsync(T @event, CancellationToken token = default)
    {
        token.ThrowIfCancellationRequested();

        if (!_connectionState.IsConnected)
        {
            return false;
        }

        try
        {
            RedisValue message = _formatter.Encode(@event);
            LogPublishing(TopicKey, @event.Id);
            var response = await _write.ExecuteAsync(static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                // The multiplexer's own database: a connector's key-prefixed one would prefix the channel too, and the subscriber, which carries no key prefix, would never hear it.
                return s.Self._redis.Database.Multiplexer.GetDatabase().PublishAsync(s.Self._redisChannel, s.Message, CommandFlags.DemandMaster).AsValueTask();
            },
            (Self: this, Message: message),
            defaultValue: -1,
            token).ConfigureAwait(false);
            return response >= 0;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && token.IsCancellationRequested))
        {
            LogPublishError(ex, TopicKey);
            NotifyRefused(ex);
            return false;
        }
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }
        _disposed = true;
        _stopTokenSource?.Cancel();
        _stopTokenSource?.Dispose();
        _dispatcher.Dispose();
        _subject.Dispose();
        _subscriber.Dispose();
        OnDisposed?.Invoke(this, EventArgs.Empty);
    }

    internal RedisPubSubTopicOptions GetResolvedOptionsForTests() => _options;

    private void NotifyRefused(Exception ex)
    {
        if (!RedisUtils.IsServerRefusal(ex))
        {
            return;
        }

        try
        {
            Volatile.Read(ref _refused)?.Invoke(ex);
        }
        catch (Exception handlerEx)
        {
            LogPublishError(handlerEx, TopicKey);
        }
    }

    /// <summary>Tells an observer that joined after <paramref name="mark"/> was taken of a subscription that went in place meanwhile.</summary>
    private void TellActivatedSince(int mark, IObserver<T> observer)
    {
        // Publications are missed while the Redis subscription is not in place, so the mark, taken before the observer joins,
        // makes the next one that goes in place expire this observer too. One that went in place while the observer was
        // being added expired the others before reaching it, so this observer is told here.
        if (_subscriber.ActivatedSince(mark) && observer is IMissedEventsObserver missed)
        {
            TellMissed(missed, MissedEventsReason.SubscriptionGap);
        }
    }

    /// <summary>Tells an observer that joined as the subscription went in place that it may hold stale entries; what it throws is logged, not passed to Subscribe.</summary>
    private void TellMissed(IMissedEventsObserver missed, MissedEventsReason reason)
    {
        try
        {
            missed.OnEventsMissed(reason);
        }
        catch (Exception ex)
        {
            LogObserverMissedEventsFailed(ex, TopicKey);
        }
    }

    [LoggerMessage(Level = LogLevel.Trace, Message = "Publishing to topic {TopicKey} event {EventId}")]
    private partial void LogPublishing(TopicKey topicKey, string? eventId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Observer threw in OnEventsMissed on topic {TopicKey}; it stays subscribed.")]
    private partial void LogObserverMissedEventsFailed(Exception ex, TopicKey topicKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Error when publishing to Topic {TopicKey}")]
    private partial void LogPublishError(Exception ex, TopicKey topicKey);
}
