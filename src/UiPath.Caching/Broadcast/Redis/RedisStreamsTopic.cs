using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Broadcast.Redis;

public sealed partial class RedisStreamsTopic<T> : ITopic<T>, ITopicSubscriptionState, IDetachableTopic<T>
     where T : IEvent
{
    private const int DoorbellIdle = 0;
    private const int DoorbellSending = 1;
    private const int DoorbellRingAgain = 2;
    private const int MaxDoorbellRetries = 2;
    // Where the doorbell goes relative to the XADD; decided from the topology once it is known, and again after a reconnect.
    private const int RingUndecided = 0;
    private const int RingAfterReply = 1;
    private const int RingBehindAdd = 2;

    // The entry and its doorbell in one command: the PUBLISH runs on the stream's node right after the XADD, so a node it wakes
    // finds the entry, and the doorbell costs no command, reply or continuation of its own. ARGV: max length ('' for none),
    // channel, publisher, then the entry's fields and values. Returns the id, 1 when the PUBLISH ran or 0 and its error: a script
    // does not roll back, so a refused PUBLISH is caught rather than failing the script with the entry already added.
    private const string AddAndRingScript = """
        local id
        if ARGV[1] == '' then
            id = redis.call('XADD', KEYS[1], '*', unpack(ARGV, 4))
        else
            id = redis.call('XADD', KEYS[1], 'MAXLEN', '~', ARGV[1], '*', unpack(ARGV, 4))
        end
        local rung = redis.pcall('PUBLISH', ARGV[2], ARGV[3])
        if type(rung) == 'table' and rung.err then
            return {id, 0, rung.err}
        end
        return {id, 1}
        """;

    private readonly IRedisStreamKeyStrategy _redisStreamKeyStrategy;
    private readonly RedisStreamSubjectWriter<T> _subscriber;
    private readonly CancellationTokenSource _stopTokenSource;
    private readonly RedisStreamContext _context;
    private readonly TimeProvider _clock;
    private readonly IEventSubject<T> _subject;
    private readonly IConnectionState _connectionState;
    private readonly IRedisConnector _redis;
    private readonly IEventFormatterProxy<T> _formatter;
    private readonly IResiliencePipeline _write;
    private readonly ILogger _logger;
    private readonly ICachingTelemetryProvider _cachingTelemetryProvider;
    private readonly RedisStreamsTopicOptions _streamOptions;
    private readonly EventDispatcher<T> _dispatcher;
    private readonly Action<Exception>? _onRefused;
    private readonly RedisStreamNotifyChannel? _notifyChannel;
    private readonly SignalingFetchWaiter _waiter;
    private readonly bool _builtInSharded;
    private readonly CacheOptions _cacheOptions;
    private readonly Lock _switchGate = new();
    // Half of MaxLength; 0 = no trim.
    private readonly long _wakeEvery;
    // This node's source as the entries carry it, so a publish of its own events allocates no new text for it.
    private readonly RedisValue _ownSource;
    // Swapped whole, so a reader never sees half a channel; replaced once, by the switch from sharded to literal.
    private volatile NotifyTarget? _notify;
    private long _published;
    private int _doorbell;
    private int _doorbellFailures;
    private long _lastDoorbell;
    private int _ringMode;
    // Off for good once the server refuses the script, and for a channel a script may not publish to (sharded, or a custom strategy's).
    private volatile bool _ringInAdd;
    private volatile bool _prefixChecked;
    // The script went off for a channel prefix, not for a refusal: a new connection may have none.
    private volatile bool _ringInAddOffForPrefix;
    private bool _disposed;

    public RedisStreamsTopic(
        TopicKey topicKey,
        IConnectionState connectionState,
        IRedisConnector redis,
        Func<IEventSubject<T>> subjectFactory,
        IEventFormatterProxy<T> formatter,
        IResiliencePipelineProvider resiliencePipelineProvider,
        RedisStreamsTopicOptions streamOptions,
        CacheOptions cacheOptions,
        ILogger<RedisStreamsTopic<T>> logger,
        ICachingTelemetryProvider cachingTelemetryProvider,
        IRedisProfiler redisProfiler,
        CancellationToken stopToken)
        : this(topicKey, connectionState, redis, subjectFactory, formatter, resiliencePipelineProvider, streamOptions, cacheOptions, logger, cachingTelemetryProvider, redisProfiler, onRefused: null, onRead: null, stopToken)
    {
    }

    public RedisStreamsTopic(
        TopicKey topicKey,
        IConnectionState connectionState,
        IRedisConnector redis,
        Func<IEventSubject<T>> subjectFactory,
        IEventFormatterProxy<T> formatter,
        IResiliencePipelineProvider resiliencePipelineProvider,
        RedisStreamsTopicOptions streamOptions,
        CacheOptions cacheOptions,
        ILogger<RedisStreamsTopic<T>> logger,
        ICachingTelemetryProvider cachingTelemetryProvider,
        IRedisProfiler redisProfiler,
        TimeProvider clock,
        CancellationToken stopToken)
        : this(topicKey, connectionState, redis, subjectFactory, formatter, resiliencePipelineProvider, streamOptions, cacheOptions, logger, cachingTelemetryProvider, redisProfiler, onRefused: null, onRead: null, stopToken, clock)
    {
    }

    internal RedisStreamsTopic(
        TopicKey topicKey,
        IConnectionState connectionState,
        IRedisConnector redis,
        Func<IEventSubject<T>> subjectFactory,
        IEventFormatterProxy<T> formatter,
        IResiliencePipelineProvider resiliencePipelineProvider,
        RedisStreamsTopicOptions streamOptions,
        CacheOptions cacheOptions,
        ILogger<RedisStreamsTopic<T>> logger,
        ICachingTelemetryProvider cachingTelemetryProvider,
        IRedisProfiler redisProfiler,
        Action<Exception>? onRefused,
        Action? onRead,
        CancellationToken stopToken,
        TimeProvider? clock = null)
    {
        _clock = clock ?? TimeProvider.System;
        _onRefused = onRefused;
        RedisStreamsTopicOptionsValidator.ThrowIfInvalid(streamOptions);
        TopicKey = topicKey;
        _connectionState = connectionState;
        _formatter = formatter;
        _write = DefaultResiliencePipeline.ForRemovals(resiliencePipelineProvider.Get(ResiliencePipelineNames.Write), repeatable: false);
        _stopTokenSource = CancellationTokenSource.CreateLinkedTokenSource(stopToken);
        _redis = redis;
        _logger = logger;
        _cachingTelemetryProvider = cachingTelemetryProvider;
        _streamOptions = streamOptions;
        _subject = subjectFactory();
        _cacheOptions = cacheOptions;
        _redisStreamKeyStrategy = streamOptions.RedisStreamKeyStrategy ?? new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions);
        _context = GetContext(topicKey, cacheOptions, streamOptions);
        _ownSource = StreamSource.Of(_context.SourceUri);
        _waiter = new SignalingFetchWaiter(streamOptions.PollInterval, streamOptions.EffectiveNotifiedPollInterval, _clock, streamOptions.EffectiveIdlePollInterval, streamOptions.MinReadInterval, Random.Shared);
        _wakeEvery = streamOptions.MaxLength is { } maxLength ? Math.Max(1, maxLength / 2) : 0;
        DoorbellSpacing = streamOptions.EffectiveNotifyMinInterval;
        _lastDoorbell = _clock.GetTimestamp() - (long)(DoorbellSpacing.TotalSeconds * _clock.TimestampFrequency);
        if (_streamOptions.NotifyEnabled)
        {
            // A custom strategy is not switched: its channel is the operator's, and a literal one of ours may not be where they listen.
            _builtInSharded = streamOptions.NotifyChannelStrategy is null && streamOptions.NotifyShardedPubSub;
            var shardedRefused = _builtInSharded && BroadcastCapability.For(redis).ShardedPubSubIsRefused;
            var notifyChannelStrategy = streamOptions.NotifyChannelStrategy
                ?? StreamSuffixChannel.Create(_redisStreamKeyStrategy, cacheOptions, streamOptions.NotifyChannelName, streamOptions.NotifyShardedPubSub && !shardedRefused);
            _notify = new NotifyTarget(notifyChannelStrategy.GetRedisChannel(topicKey));
            _ringInAdd = streamOptions.NotifyChannelStrategy is null && !streamOptions.NotifyShardedPubSub;
            _notifyChannel = new RedisStreamNotifyChannel(
                _notify.Channel,
                _redis,
                _logger,
                _waiter,
                streamOptions.NotifySubscriberTimeout,
                streamOptions.NotifySubscriberDueTime,
                _context.ConsumerName,
                _clock,
                SwitchToLiteral);
            // A new connection may be to another topology.
            _redis.OnReconnected += OnReconnected;
        }
        var capacity = ChannelHelper.CalculateBoundedCapacity(streamOptions.ConsumerCapacity, streamOptions.PollBatchSize);
        // Run later on the pool, by which time the writer the drop reports through is in place.
        var dropped = new DroppedEvents(topicKey, () => _subscriber!.ReportLoss(), _logger);
        var channel = ChannelHelper.Create<T>(streamOptions.ConsumerCapacity < 0, capacity, streamOptions.FullMode, _ => dropped.Dropped());
        _subscriber = new RedisStreamSubjectWriter<T>(_context, _connectionState, _redis, channel, _formatter, _logger, _cachingTelemetryProvider, redisProfiler, _waiter, () => _subject.Invalidate(MissedEventsReason.Lost), _stopTokenSource.Token, clock: _clock, onRefused: onRefused, onRead: onRead);
        _dispatcher = new EventDispatcher<T>(topicKey, channel, _subject, _logger, _stopTokenSource.Token);
    }

    /// <summary>Raised when this topic's doorbell subscription turns live.</summary>
    internal event Action? NotifyLiveSet
    {
        add => _waiter.BecameLive += value;
        remove => _waiter.BecameLive -= value;
    }

    public TopicKey TopicKey { get; }

    public EventHandler? OnDisposed { get; set; }

    public bool IsSubscribed => !_disposed && _subscriber.IsReading;

    string? ITopic<T>.Transport => Metrics.TransportStreams;

    // A doorbell is a hint: one stalled on Redis must not hold the rings behind it for the whole command timeout.
    internal TimeSpan DoorbellTimeout { get; set; } = TimeSpan.FromSeconds(1);

    internal TimeSpan DoorbellSpacing { get; set; }

    /// <summary>Whether an entry may carry its doorbell in one scripted command; off for a sharded or custom channel and after a refusal.</summary>
    internal bool RingInAdd
    {
        get => _ringInAdd;
        set => _ringInAdd = value;
    }

    /// <summary>Whether this topic's doorbell subscription is live.</summary>
    internal bool NotifyLive => _waiter.NotifyLive;

    /// <summary>Whether entries that no doorbell announced brought this topic's waits back to the poll interval.</summary>
    internal bool DoorbellShortened => _waiter.Shortened;

    public IDisposable Subscribe(IObserver<T> observer)
    {
        var mark = MarkJoining();
        var subscription = _subject.Subscribe(observer);
        TellLostSince(mark, observer);
        return subscription;
    }

    bool IDetachableTopic<T>.TryAttach(ITopicObserver<T> observer)
    {
        // A subject from outside the library hands out its own subscription.
        if (_subject is not KeyedSubject<T> keyed)
        {
            return false;
        }

        var mark = MarkJoining();
        keyed.Attach(observer);
        TellLostSince(mark, observer);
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

        var mark = MarkJoining();
        var subscription = keyed.SubscribeAfterKeys(observer);
        TellLostSince(mark, observer);
        return subscription;
    }

    public async ValueTask<bool> PublishAsync(T @event, CancellationToken token = default)
    {
        token.ThrowIfCancellationRequested();

        if (!_connectionState.IsConnected)
        {
            return false;
        }

        try
        {
            var message = Fields(@event);
            // While no doorbell is in flight this entry carries one; otherwise its ring folds into the one in flight, as before.
            if (_notify is not null && TryTakeDoorbellForAdd())
            {
                return await PublishRingingAsync(@event, message, token).ConfigureAwait(false);
            }

            var behindAdd = _notify is not null && RingsBehindAdd();
            var id = await _write.ExecuteAsync(static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                var added = s.Self._redis.Database.StreamAddAsync(
                    s.Self._context.Topic,
                    s.Message,
                    maxLength: s.Self._streamOptions.MaxLength,
                    useApproximateMaxLength: true,
                    flags: CommandFlags.DemandMaster);
                if (s.BehindAdd)
                {
                    // Enqueued behind the XADD rather than after its reply: the one connection to a single primary runs them in
                    // order, so a consumer the doorbell wakes finds the entry. Each attempt rings for itself, so a retried XADD is
                    // followed by its own doorbell.
                    s.Self.RingDoorbell();
                }

                return added.AsValueTask();
            },
            (Self: this, Message: message, BehindAdd: behindAdd),
            defaultValue: RedisValue.Null,
            token).ConfigureAwait(false);
            _cachingTelemetryProvider.TrackTopicWriteMetric(_context.Topic, id, Metrics.TransportStreams);
            if (!id.IsNull)
            {
                Ring(doorbell: !behindAdd);
            }

            LogPublished(TopicKey, @event.Id, id);
            return !id.IsNull;
        }
        catch (Exception ex) when (!(ex is OperationCanceledException && token.IsCancellationRequested))
        {
            LogPublishError(ex, TopicKey, @event.Id);
            _onRefused?.Invoke(ex);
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
        _redis.OnReconnected -= OnReconnected;
        _stopTokenSource?.Cancel();
        _stopTokenSource?.Dispose();
        _dispatcher.Dispose();
        _subject.Dispose();
        _subscriber.Dispose();
        _notifyChannel?.Dispose();
        _waiter.Dispose();
        OnDisposed?.Invoke(this, EventArgs.Empty);
    }

    internal RedisStreamsTopicOptions GetResolvedOptionsForTests() => _streamOptions;

    internal RedisStreamContext GetContextForTests() => _context;

    /// <summary>Whether the multiplexer prepends a channel prefix, which the subscription gets and a script's channel argument does not.</summary>
    private static bool PrefixesChannels(IDatabase database)
    {
        try
        {
            return ConfigurationOptions.Parse(database.Multiplexer.Configuration).ChannelPrefix is { IsNullOrEmpty: false };
        }
        catch (Exception)
        {
            // A configuration that does not parse is not one to bet the doorbell on.
            return true;
        }
    }

    private async ValueTask<bool> PublishRingingAsync(T @event, NameValueEntry[] message, CancellationToken token)
    {
        var rung = false;
        var added = false;
        try
        {
            var (id, replyRung) = await _write.ExecuteAsync(static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                return s.Self.AddAndRingAsync(s.Message);
            },
            (Self: this, Message: message),
            defaultValue: (Id: RedisValue.Null, Rung: false),
            token).ConfigureAwait(false);
            rung = replyRung;
            added = !id.IsNull;
            _cachingTelemetryProvider.TrackTopicWriteMetric(_context.Topic, id, Metrics.TransportStreams);
            if (added)
            {
                Ring(doorbell: false);
            }

            LogPublished(TopicKey, @event.Id, id);
            return added;
        }
        finally
        {
            EndRingInAdd(rung, owed: added && !rung);
        }
    }

    private async ValueTask<(RedisValue Id, bool Rung)> AddAndRingAsync(NameValueEntry[] message)
    {
        CheckPrefixOnce();
        if (_ringInAdd)
        {
            try
            {
                var result = await _redis.Database.ScriptEvaluateAsync(AddAndRingScript, [_context.Topic], AddAndRingArguments(message), CommandFlags.DemandMaster).ConfigureAwait(false);
                if ((RedisResult[]?)result is not [var idPart, var rungPart, ..] reply)
                {
                    throw new RedisException("The script that adds an entry and rings its doorbell returned an unexpected reply.");
                }

                var scriptedId = (RedisValue)idPart;
                if ((int)rungPart == 1)
                {
                    return (scriptedId, true);
                }

                // Added but not rung: the caller sends the doorbell for it, and this topic rings with a command of its own from now on.
                _ringInAdd = false;
                LogRingInAddPublishRefused(TopicKey, reply.Length > 2 ? (string?)reply[2] : null);
                return (scriptedId, false);
            }
            catch (Exception ex) when (RedisUtils.RefusesScript(ex))
            {
                // Scripts refused (ACL, disabled, or no PUBLISH from a script): this topic rings with a command of its own from now on.
                _ringInAdd = false;
                LogRingInAddRefused(ex, TopicKey);
            }
        }

        var id = await _redis.Database.StreamAddAsync(_context.Topic, message, maxLength: _streamOptions.MaxLength, useApproximateMaxLength: true, flags: CommandFlags.DemandMaster).ConfigureAwait(false);
        return (id, false);
    }

    private void CheckPrefixOnce()
    {
        if (_prefixChecked)
        {
            return;
        }

        _prefixChecked = true;
        if (PrefixesChannels(_redis.Database))
        {
            _ringInAddOffForPrefix = true;
            _ringInAdd = false;
            LogRingInAddPrefixed(TopicKey);
        }
    }

    private RedisValue[] AddAndRingArguments(NameValueEntry[] message)
    {
        var values = new RedisValue[3 + message.Length * 2];
        values[0] = _streamOptions.MaxLength is { } maxLength ? maxLength : RedisValue.EmptyString;
        values[1] = _notify!.Channel.ToString();
        values[2] = _context.ConsumerName;
        for (var i = 0; i < message.Length; i++)
        {
            values[3 + i * 2] = message[i].Name;
            values[4 + i * 2] = message[i].Value;
        }

        return values;
    }

    /// <summary>Takes the doorbell for an entry that rings in its own command: only while none is in flight and the spacing has passed.</summary>
    private bool TryTakeDoorbellForAdd() =>
        _ringInAdd
        && (DoorbellSpacing <= TimeSpan.Zero || _clock.GetElapsedTime(Volatile.Read(ref _lastDoorbell)) >= DoorbellSpacing)
        && Interlocked.CompareExchange(ref _doorbell, DoorbellSending, DoorbellIdle) == DoorbellIdle;

    /// <summary>Hands the doorbell back after an entry that carried it; the rings folded meanwhile, or an entry added without its doorbell (<paramref name="owed"/>), get a doorbell of their own.</summary>
    private void EndRingInAdd(bool rung, bool owed)
    {
        if (rung)
        {
            Volatile.Write(ref _lastDoorbell, _clock.GetTimestamp());
            Volatile.Write(ref _doorbellFailures, 0);
        }

        if (Interlocked.CompareExchange(ref _doorbell, DoorbellIdle, DoorbellSending) == DoorbellSending)
        {
            if (owed)
            {
                RingDoorbell();
            }

            return;
        }

        // Rings folded meanwhile: only the holder moves the state out of RingAgain, so the one sender starts here, owing them.
        Volatile.Write(ref _doorbell, DoorbellSending);
        _ = SendDoorbellsAsync(owed: true);
    }

    /// <summary>Wakes the other nodes unless the doorbell went out behind the XADD, and this one every <see cref="_wakeEvery"/> own entries: nothing else rings for those, and a burst of them could be trimmed unread.</summary>
    private void Ring(bool doorbell)
    {
        if (doorbell && _notify is not null)
        {
            RingDoorbell();
        }

        if (_wakeEvery > 0 && Interlocked.Increment(ref _published) % _wakeEvery == 0)
        {
            _waiter.Signal();
        }
    }

    /// <summary>Whether the doorbell may go out behind the XADD rather than after its reply: true with a standalone primary, whose one connection carries both in order. A cluster or a proxy may route the stream and the channel to different nodes, and an unknown topology is treated the same way.</summary>
    private bool RingsBehindAdd()
    {
        var mode = Volatile.Read(ref _ringMode);
        if (mode == RingUndecided)
        {
            mode = DecideRingMode();
        }

        return mode == RingBehindAdd;
    }

    // Undecided while the connector has no primary to show, so a later publish asks again.
    private int DecideRingMode()
    {
        var mode = RingUndecided;
        try
        {
            foreach (var primary in _redis.GetPrimaries())
            {
                if (primary.ServerType != ServerType.Standalone)
                {
                    mode = RingAfterReply;
                    break;
                }

                mode = RingBehindAdd;
            }
        }
        catch (Exception ex)
        {
            LogTopologyUnknown(ex, TopicKey);
            mode = RingAfterReply;
        }

        if (mode != RingUndecided)
        {
            Volatile.Write(ref _ringMode, mode);
        }

        return mode;
    }

    private void OnReconnected(object? sender, EventArgs e)
    {
        Volatile.Write(ref _ringMode, RingUndecided);
        // A new multiplexer may prefix channels differently, so the next add checks again.
        if (_ringInAddOffForPrefix)
        {
            _ringInAddOffForPrefix = false;
            _prefixChecked = false;
            _ringInAdd = true;
        }
    }

    /// <summary>One doorbell in flight; the rings meanwhile coalesce into one more.</summary>
    // A doorbell per event in a burst would flood the subscribers' output buffers.
    private void RingDoorbell()
    {
        while (true)
        {
            var state = Volatile.Read(ref _doorbell);
            if (state == DoorbellIdle)
            {
                if (Interlocked.CompareExchange(ref _doorbell, DoorbellSending, DoorbellIdle) == DoorbellIdle)
                {
                    _ = SendDoorbellsAsync();
                    return;
                }
            }
            else if (state == DoorbellSending)
            {
                if (Interlocked.CompareExchange(ref _doorbell, DoorbellRingAgain, DoorbellSending) == DoorbellSending)
                {
                    return;
                }
            }
            else
            {
                return;
            }
        }
    }

    private async Task SendDoorbellsAsync(bool owed = false)
    {
        // Taken once: Dispose cancels and then disposes the source, which a later read of Token would throw on.
        CancellationToken stop;
        try
        {
            stop = _stopTokenSource.Token;
        }
        catch (ObjectDisposedException)
        {
            return;
        }

        // Rings folded into a doorbell that failed are retried a few times, so the consumers they were for are still woken.
        var retries = 0;
        do
        {
            if (stop.IsCancellationRequested)
            {
                return;
            }

            bool sent;
            try
            {
                if (await WaitDoorbellSpacingAsync(stop).ConfigureAwait(false))
                {
                    owed = true;
                    retries = 0;
                }

                sent = await PublishDoorbellAsync(stop).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
                return;
            }

            if (!RingAgain(sent, ref owed, ref retries))
            {
                return;
            }
        }
        while (true);
    }

    // False once no ring is left to answer; otherwise the state is Sending again for the next doorbell.
    private bool RingAgain(bool sent, ref bool owed, ref int retries)
    {
        if (sent)
        {
            owed = false;
            retries = 0;
        }

        // A ring that lands after the budget is spent is a new one and gets its own retries.
        var retried = !sent && owed && retries < MaxDoorbellRetries
            && Interlocked.CompareExchange(ref _doorbell, DoorbellRingAgain, DoorbellSending) == DoorbellSending;
        if (retried)
        {
            retries++;
        }

        if (Interlocked.CompareExchange(ref _doorbell, DoorbellIdle, DoorbellSending) == DoorbellSending
            || Interlocked.Exchange(ref _doorbell, DoorbellSending) != DoorbellRingAgain)
        {
            return false;
        }

        if (!retried)
        {
            owed = true;
            retries = 0;
        }

        return true;
    }

    // True when rings came during the wait: the doorbell about to go out answers them.
    private async Task<bool> WaitDoorbellSpacingAsync(CancellationToken stop)
    {
        // Rings that arrive while this wait runs fold into the doorbell it lets through.
        var wait = DoorbellSpacing - _clock.GetElapsedTime(Volatile.Read(ref _lastDoorbell));
        if (wait <= TimeSpan.Zero)
        {
            return false;
        }

        await Task.Delay(wait, _clock, stop).ConfigureAwait(false);
        return Interlocked.Exchange(ref _doorbell, DoorbellSending) == DoorbellRingAgain;
    }

    private async Task<bool> PublishDoorbellAsync(CancellationToken stop)
    {
        Task<long>? publish = null;
        try
        {
            Volatile.Write(ref _lastDoorbell, _clock.GetTimestamp());
            // On the primary, like the XADD: a doorbell behind it on the same connection cannot overtake the entry.
            // Through the multiplexer's own database: a connector's key-prefixed one would prefix the channel too, and the subscriber, which carries no key prefix, would never hear it.
            publish = _redis.Database.Multiplexer.GetDatabase().PublishAsync(_notify!.Channel, _context.ConsumerName, CommandFlags.DemandMaster);
            await publish.WaitAsync(DoorbellTimeout, _clock, stop).ConfigureAwait(false);
            Volatile.Write(ref _doorbellFailures, 0);
            return true;
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            publish?.Forget();
            throw;
        }
        catch (TimeoutException ex)
        {
            publish?.Forget();
            DoorbellFailed(ex);
            return false;
        }
        catch (Exception ex)
        {
            // The refusal is logged once by the connector; the next doorbell goes out on the literal channel.
            if (!SwitchToLiteral(ex))
            {
                DoorbellFailed(ex);
            }

            return false;
        }
    }

    /// <summary>Moves the doorbell from the built-in sharded channel to the literal one of the same name, once the server refused SPUBLISH or SSUBSCRIBE (Redis 6.2, Kvrocks, some proxies). Nodes that switched and nodes still on the sharded channel do not hear each other's doorbells; that is acceptable, as a doorbell is a hint and the poll interval backstops it. A custom channel strategy is never switched.</summary>
    private bool SwitchToLiteral(Exception exception)
    {
        if (!_builtInSharded || _notify is not { } current)
        {
            return false;
        }

        var capability = BroadcastCapability.For(_redis);
        if (current.Literal)
        {
            // Already switched, by the other of the two commands or an earlier refusal.
            return capability.ShardedPubSubIsRefused;
        }

        if (!capability.ShardedPubSubRefused(exception, _logger))
        {
            return false;
        }

        var literal = StreamSuffixChannel.Create(_redisStreamKeyStrategy, _cacheOptions, _streamOptions.NotifyChannelName, sharded: false).GetRedisChannel(TopicKey);
        lock (_switchGate)
        {
            if (_notify is { Literal: false })
            {
                _notify = new NotifyTarget(literal, Literal: true);
                _notifyChannel?.UseChannel(literal);
            }
        }

        return true;
    }

    // Once per streak at warning: a stalled Redis would otherwise log every second for every topic.
    private void DoorbellFailed(Exception ex)
    {
        var failures = Interlocked.Increment(ref _doorbellFailures);
        if (failures == 1)
        {
            LogNotifyPublishError(ex, TopicKey);
        }
        else
        {
            LogNotifyPublishErrorAgain(ex, TopicKey, failures);
        }
    }

    /// <summary>The mark an observer takes before it joins. A disposed topic takes no observer.</summary>
    private int MarkJoining()
    {
        this.ThrowIfDisposed(_disposed);

        // Marked first, so a loss reported next expires this observer too.
        return _subscriber.MarkSubscribed();
    }

    /// <summary>Tells an observer of a loss reported while it joined, which may have expired the others before it.</summary>
    private void TellLostSince(int mark, IObserver<T> observer)
    {
        if (_subscriber.LostSince(mark) && observer is IMissedEventsObserver missed)
        {
            TellMissed(missed, MissedEventsReason.Lost);
        }
    }

    /// <summary>Isolated like the subject's own notifications, so a throwing observer cannot fail the subscribe that registered it.</summary>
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

    /// <summary>The entry's fields: the payload under the configured name, then the event's source, which a reader compares with its own before it decodes. A 3.0 reader ignores the second field.</summary>
    private NameValueEntry[] Fields(T @event)
    {
        var payload = new NameValueEntry(_context.FieldName, _formatter.Encode(@event));
        if (@event.Source is not { } source || _context.FieldName == StreamConstants.SourceField)
        {
            return [payload];
        }

        return [payload, new NameValueEntry(StreamConstants.SourceField, ReferenceEquals(source, _context.SourceUri) ? _ownSource : StreamSource.Of(source))];
    }

    private RedisStreamContext GetContext(
        TopicKey topicKey,
        CacheOptions cacheOptions,
        RedisStreamsTopicOptions options)
    {
        var sourceUri = cacheOptions.SourceUri ?? CacheOptions.MachineUri;
        var sourceUriAsString = sourceUri.ToString().ToLowerInvariant();
        return new RedisStreamContext(
            Topic: _redisStreamKeyStrategy.GetRedisKey(topicKey),
            FieldName: options.FieldName,
            ConsumerName: sourceUriAsString,
            ConsumerGroup: sourceUriAsString,
            SourceUri: sourceUri,
            PollBatchSize: options.PollBatchSize,
            PollInterval: options.PollInterval,
            ProfilerEnabled: options.ProfilerEnabled,
            EmitStreamReceivedEvent: options.EmitStreamReceivedEvent,
            AutoAck: options.AutoAck,
            MaxLength: options.MaxLength,
            PositionCheckInterval: options.EffectiveIdlePollInterval
            );
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "Published to topic {TopicKey} event {EventId} stream id {StreamId}")]
    private partial void LogPublished(TopicKey topicKey, string? eventId, RedisValue streamId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Observer threw in OnEventsMissed on topic {TopicKey}; it stays subscribed.")]
    private partial void LogObserverMissedEventsFailed(Exception ex, TopicKey topicKey);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Error when publishing to topic {TopicKey} event {EventId}")]
    private partial void LogPublishError(Exception ex, TopicKey topicKey, string? eventId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Best-effort notify doorbell publish failed for topic {TopicKey}")]
    private partial void LogNotifyPublishError(Exception ex, TopicKey topicKey);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Best-effort notify doorbell publish failed again for topic {TopicKey} ({Failures} in a row)")]
    private partial void LogNotifyPublishErrorAgain(Exception ex, TopicKey topicKey, int failures);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The server refused the script that adds an entry and rings its doorbell on topic {TopicKey}; the doorbell goes out as a command of its own")]
    private partial void LogRingInAddRefused(Exception ex, TopicKey topicKey);

    [LoggerMessage(Level = LogLevel.Information, Message = "A script on topic {TopicKey} added its entry but could not publish its doorbell ({Reason}); the topic rings with a PUBLISH of its own from now on")]
    private partial void LogRingInAddPublishRefused(TopicKey topicKey, string? reason);

    [LoggerMessage(Level = LogLevel.Debug, Message = "The connection behind topic {TopicKey} prefixes channels; the topic rings with a PUBLISH of its own")]
    private partial void LogRingInAddPrefixed(TopicKey topicKey);

    [LoggerMessage(Level = LogLevel.Debug, Message = "The topology behind topic {TopicKey} could not be read; the doorbell waits for the XADD reply")]
    private partial void LogTopologyUnknown(Exception ex, TopicKey topicKey);

    private sealed record NotifyTarget(RedisChannel Channel, bool Literal = false);
}
