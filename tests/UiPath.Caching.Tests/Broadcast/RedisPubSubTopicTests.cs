using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute.ExceptionExtensions;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Broadcast;

public class RedisPubSubTopicTests(ITestContextAccessor testContextAccessor) : IAsyncLifetime
{
    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);
    private readonly TaskCompletionSource _received = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private readonly List<ICacheEvent> _onNextMessages = [];
    private readonly TimeSpan _delay = 50.Milliseconds();
    private readonly TaskCompletionSource _subscribeCalled = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _unsubscribeCalled = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly string _value = default!;

    private TopicKey _topicKey;
    private ISubscriber _subscriber = default!;
    private IObserver<ICacheEvent> _observer = default!;
    private bool _onCompleted = false;
    private Action<RedisChannel, RedisValue>? _handler;
    private TestCacheEventFormatterProxy _formatter = default!;
    private IDatabase _database = default!;
    private IRedisConnector _redisConnector = default!;
    private string _channel = default!;
    private IRedisChannelStrategy _redisChannelStrategy = default!;
    private IResiliencePipelineProvider _resiliencePipelineProvider = default!;
    private RedisPubSubTopicOptions _options = default!;
    private string? _actualRedisChannel;
    private bool _isConnected = true;

    private RedisPubSubTopic<ICacheEvent>? _sut;

    [Fact]
    public async Task Publish_WhenDisconnected()
    {
        _isConnected = false;
        var sut = await Sut();
        var actual = await sut.PublishAsync(new TestCacheEvent(), testContextAccessor.Current.CancellationToken);
        actual.Should().BeFalse();
        await _database.DidNotReceive().PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task It_Subscribes_to_subscriber()
    {
        var sut = await Sut();
        var disposable = sut.Subscribe(_observer);
        disposable.Should().NotBeNull();
        await WaitForSubscribeAsync();
#pragma warning disable S6966 // The code under test uses the sync API, so the verification must match it.
        _subscriber.Received().Subscribe(Arg.Is<RedisChannel>(rc => rc.ToString().EndsWith((string)_topicKey)), Arg.Any<Action<RedisChannel, RedisValue>>(), Arg.Any<CommandFlags>());
#pragma warning restore S6966
    }

    [Fact]
    public async Task Message_received_when_channel_event_received()
    {
        var sut = await Sut();
        sut.Subscribe(_observer);
        var machineName = _fixture.Create<string>();

        var cloudEvent = new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri($"urn:{machineName}"),
        };
        var bytes = _formatter.Encode(cloudEvent);
        var message = Encoding.UTF8.GetString(bytes.Span);

        await WaitForSubscribeAsync();
        _handler.Should().NotBeNull("the topic must subscribe and capture the message handler");

        _handler!.Invoke(RedisChannel.Literal(_topicKey.Name), message);
        await _received.Task.WaitAsync(testContextAccessor.Current.CancellationToken);
        _onNextMessages.FirstOrDefault().Should().BeEquivalentTo(cloudEvent);
        _onCompleted.Should().BeFalse();
    }

    [Fact]
    public async Task An_event_in_a_known_format_that_cannot_be_decoded_reaches_an_observer_behind_the_gap_filter_as_lost()
    {
        var sut = await Sut();
        var observer = new MissedObserver();
        using var subscription = new GapFilteringTopic(sut).Subscribe(observer);
        await WaitForSubscribeAsync();
        await WaitForSubscribeAsync();

        _handler!.Invoke(RedisChannel.Literal(_topicKey.Name), (RedisValue)new byte[] { 0x02, 0x81, 0x01 });

        (await observer.Lost.Task.WaitAsync(testContextAccessor.Current.CancellationToken)).Should().Be(MissedEventsReason.Lost);
    }

    [Fact]
    public async Task No_message_when_subscription_disposed()
    {
        var sut = await Sut();
        sut.Subscribe(_observer);
        var message = _fixture.Create<string>();
        sut.Dispose();
        _handler?.Invoke(RedisChannel.Literal(_topicKey.Name), message);
        _onNextMessages.Should().BeEmpty();
        _onCompleted.Should().BeTrue();
    }

    [Fact]
    public async Task No_message_when_channel_is_unknown()
    {
        var sut = await Sut();
        sut.Subscribe(_observer);
        var message = _fixture.Create<string>();
        RedisChannel newChannel = RedisChannel.Literal(_fixture.Create<string>());

        _handler?.Invoke(newChannel, message);
        _onNextMessages.Should().BeEmpty();
        _onCompleted.Should().BeFalse();
    }


    [Fact]
    public async Task Exception_is_not_thrown_when_subscribe_fails()
    {
        var sut = await Sut();
        _subscriber.When(x => x.Subscribe(Arg.Any<RedisChannel>(), Arg.Any<Action<RedisChannel, RedisValue>>(), Arg.Any<CommandFlags>()))
            .Do(_ => throw new Exception());

        Action act = () => sut.Subscribe(_fixture.Create<IObserver<ICacheEvent>>());
        act.Should().NotThrow<Exception>();
    }

    [Fact]
    public async Task Subscriber_is_called_for_specific_redis_channel()
    {
        var sut = await Sut();
        var disposable = sut.Subscribe(_observer);
        await WaitForSubscribeAsync();
#pragma warning disable S6966 // The code under test uses the sync API, so the verification must match it.
        _subscriber.Received().Subscribe(Arg.Any<RedisChannel>(), Arg.Any<Action<RedisChannel, RedisValue>>(), Arg.Any<CommandFlags>());
#pragma warning restore S6966
        await _subscriber.DidNotReceive().SubscribeAsync(Arg.Any<RedisChannel>(), Arg.Any<Action<RedisChannel, RedisValue>>(), Arg.Any<CommandFlags>());
        disposable.Should().NotBeNull();
        _topicKey.Name.Should().BeEquivalentTo(_actualRedisChannel);
    }

    [Fact]
    public async Task Unsubscribe_is_called_when_subscriber_is_disposed()
    {
        var sut = await Sut();
        await WaitForSubscribeAsync();
        sut.Dispose();
        await _unsubscribeCalled.Task.WaitAsync(testContextAccessor.Current.CancellationToken);
#pragma warning disable S6966 // The code under test uses the sync API, so the verification must match it.
        _subscriber.Received().Unsubscribe(Arg.Any<RedisChannel>(), Arg.Any<Action<RedisChannel, RedisValue>?>(), Arg.Any<CommandFlags>());
#pragma warning restore S6966
        _topicKey.Name.Should().BeEquivalentTo(_actualRedisChannel);
    }
    [Fact]
    public async Task Publish_works_as_expected()
    {
        var sut = await Sut();
        var cloudEvent = new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
        };
        _database.ClearReceivedCalls();
        var executed = false;
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .Returns(c =>
            {
                executed = true;
                return _fixture.Create<long>();
            });
        await sut.PublishAsync(cloudEvent, testContextAccessor.Current.CancellationToken);
        executed.Should().BeTrue();
    }


    [Fact]
    public async Task An_open_circuit_still_sends_an_event()
    {
        _resiliencePipelineProvider = new DefaultResiliencePipelineProvider(new ResilienceOptions { ExceptionsAllowedBeforeBreaking = 2 }, _clock, Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance, NullTelemetryProvider.Instance, disruptionState: null);
        _database.Multiplexer.GetDatabase(Arg.Any<int>(), Arg.Any<object?>()).Returns(_database);
        var unanswered = Task.FromException<long>(new RedisTimeoutException(CommandFlags.None, "client timeout", CommandStatus.Sent));
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>()).Returns(unanswered, unanswered, Task.FromResult(1L));
        var sut = await Sut();
        var ev = new TestCacheEvent { Id = Guid.NewGuid().ToString(), Source = new Uri("urn:machine") };
        await sut.PublishAsync(ev, testContextAccessor.Current.CancellationToken);
        await sut.PublishAsync(ev, testContextAccessor.Current.CancellationToken);

        (await sut.PublishAsync(ev, testContextAccessor.Current.CancellationToken)).Should().BeTrue("an event that is not sent leaves the old value in the memory of the other nodes");
    }

    [Fact]
    public async Task A_connector_that_prefixes_its_keys_publishes_on_the_channel_it_subscribes_to()
    {
        _database.Multiplexer.GetDatabase(Arg.Any<int>(), Arg.Any<object?>()).Returns(_database);
        _redisConnector.Database.Returns(_database.WithKeyPrefix("pfx:"));
        var sut = await Sut();

        (await sut.PublishAsync(new TestCacheEvent { Id = Guid.NewGuid().ToString(), Source = new Uri("urn:machine") }, testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        _channel.ToString().Should().Be(_topicKey, "the subscriber carries no key prefix, so an event published with one reaches nobody");
    }

    [Fact]
    public async Task Canceling_token_stops_execution()
    {
        var sut = await Sut();
        var cloudEvent = new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
        };
        using var cancelSource = new CancellationTokenSource();
        var token = cancelSource.Token;
        await cancelSource.CancelAsync();
        Func<Task> act = async () => await sut.PublishAsync(cloudEvent, token);
        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task A_publish_the_caller_cancels_reaches_the_caller_and_is_not_logged()
    {
        var logger = _fixture.Freeze<ILogger<RedisPubSubTopic<ICacheEvent>>>();
        logger.IsEnabled(Arg.Any<LogLevel>()).Returns(true);
        var sut = await Sut();
        using var cts = new CancellationTokenSource();
        var pending = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>()).Returns(pending.Task);

        var publish = sut.PublishAsync(new TestCacheEvent { Id = Guid.NewGuid().ToString(), Source = new Uri("urn:machine") }, cts.Token).AsTask();
        await cts.CancelAsync();
        pending.SetException(new OperationCanceledException(cts.Token));

        await publish.Invoking(p => p).Should().ThrowAsync<OperationCanceledException>();
        logger.ReceivedCalls().Should().NotContain(c => c.GetMethodInfo().Name == "Log" && (LogLevel)c.GetArguments()[0]! >= LogLevel.Warning && c.GetArguments()[3] is OperationCanceledException);
    }

    [Fact]
    public async Task No_exceptions_are_thrown_when_redis_fails()
    {
        var sut = await Sut();
        var cloudEvent = new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
        };
        _database.ClearReceivedCalls();
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisException("test"));
        Func<Task> act = async () => await sut.PublishAsync(cloudEvent);
        await act.Should().NotThrowAsync();
        _channel.Should().BeNull();
        _value.Should().BeNull();
    }


    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_observer_joining_while_the_first_subscription_goes_in_place_is_expired(bool throws)
    {
        var subject = new HeldSubject();
        _fixture.Inject<Func<IEventSubject<ICacheEvent>>>(() => subject);
        // The subscription goes in place only once the observer is mid-join, so no scheduling delay can reorder the two.
        _subscriber.When(x => x.Subscribe(Arg.Any<RedisChannel>(), Arg.Any<Action<RedisChannel, RedisValue>>(), Arg.Any<CommandFlags>()))
            .Do(_ => subject.Joining.Wait(testContextAccessor.Current.CancellationToken));
        var sut = await Sut(startSubscription: false);
        var entry = new KeptEntry { Throws = throws };

        var joining = Task.Run(() => sut.Subscribe(entry), testContextAccessor.Current.CancellationToken);
        subject.Joining.Wait(testContextAccessor.Current.CancellationToken);
        _clock.Advance(TimeSpan.Zero);
        (await joining).Dispose();

        entry.Missed.Task.IsCompleted.Should().BeTrue("the subscription went in place after the mark but before this observer joined");
    }

    [Fact]
    public async Task A_restored_connection_expires_an_attached_observer_until_it_detaches()
    {
        var sut = await Sut();
        await WaitForSubscribeAsync();
        IDetachableTopic<ICacheEvent> detachable = sut;
        var left = new KeptEntry();
        var kept = new KeptEntry();
        detachable.TryAttach(left).Should().BeTrue();
        detachable.TryAttach(kept).Should().BeTrue();
        detachable.Detach(left);

        _redisConnector.OnConnectionFailed += Raise.Event<EventHandler>(_redisConnector, EventArgs.Empty);
        _redisConnector.OnConnectionRestored += Raise.Event<EventHandler>(_redisConnector, EventArgs.Empty);

        await kept.Missed.Task.WaitAsync(testContextAccessor.Current.CancellationToken);

        left.Missed.Task.IsCompleted.Should().BeFalse("it left before the connection came back");
    }

    [Fact]
    public async Task A_restored_connection_expires_an_observer_after_the_keys_until_it_leaves()
    {
        var sut = await Sut();
        await WaitForSubscribeAsync();
        IDetachableTopic<ICacheEvent> detachable = sut;
        var left = new UnplacedEntry();
        var kept = new UnplacedEntry();
        var leaving = detachable.SubscribeAfterKeys(left);
        using var staying = detachable.SubscribeAfterKeys(kept);
        staying.Should().NotBeNull();
        leaving!.Dispose();

        _redisConnector.OnConnectionFailed += Raise.Event<EventHandler>(_redisConnector, EventArgs.Empty);
        _redisConnector.OnConnectionRestored += Raise.Event<EventHandler>(_redisConnector, EventArgs.Empty);

        await kept.Missed.Task.WaitAsync(testContextAccessor.Current.CancellationToken);

        left.Missed.Task.IsCompleted.Should().BeFalse("it left before the connection came back");
        detachable.SubscribeAfterKeys(new KeptEntry()).Should().BeNull("an observer with a place joins as one");
    }

    [Fact]
    public async Task An_entry_stored_while_the_first_subscription_goes_in_place_does_not_stay()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var sut = await Sut(startSubscription: false);
        using var joining = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        // The subject compares the observers it holds with the one that joins, so this one holds the cache's in the middle of its join.
        var there = new UnplacedEntry
        {
            Compared = () =>
            {
                joining.Set();
                release.Wait(token);
            },
        };
        using var staying = ((IDetachableTopic<ICacheEvent>)sut).SubscribeAfterKeys(there);
        var options = new InMemoryRedisCacheOptions();
        using var local = new MemoryCacheFactory(_clock, NullLoggerFactory.Instance).Get(options);
        var setter = SetterOver(sut, local, options);
        var expiration = _clock.GetUtcNow().AddHours(1);
        var stored = new CacheEntryOptions { CacheKey = "k", TopicKey = _topicKey, Expiration = expiration };

        // The value was read before a peer's write, which was published while the subscription was not in place.
        var storing = Task.Run(() => setter.Set(stored, new CacheEntryFactory().Create("older", expiration), typeof(string), null), token);
        joining.Wait(token);
        try
        {
            _clock.Advance(TimeSpan.Zero);
            there.Missed.Task.IsCompleted.Should().BeTrue("the subscription is in place and told the observers it found");
        }
        finally
        {
            release.Set();
        }

        (await storing).Should().BeTrue();
        local.TryGetValue("k", out _).Should().BeFalse("nothing else tells the cache of the write it missed");
        setter.Set(stored, new CacheEntryFactory().Create("newer", expiration), typeof(string), null).Should().BeTrue();
        local.TryGetValue("k", out _).Should().BeTrue("the subscription is in place now");
    }

    [Fact]
    public async Task A_subject_from_outside_the_library_takes_no_observer_after_the_keys()
    {
        var subject = new HeldSubject();
        _fixture.Inject<Func<IEventSubject<ICacheEvent>>>(() => subject);
        var sut = await Sut();

        ((IDetachableTopic<ICacheEvent>)sut).SubscribeAfterKeys(new UnplacedEntry()).Should().BeNull();

        subject.Joining.IsSet.Should().BeFalse("the topic did not subscribe the observer either");
    }

    [Fact]
    public async Task A_subject_from_outside_the_library_attaches_no_observer()
    {
        var subject = new HeldSubject();
        _fixture.Inject<Func<IEventSubject<ICacheEvent>>>(() => subject);
        var sut = await Sut();

        ((IDetachableTopic<ICacheEvent>)sut).TryAttach(new KeptEntry()).Should().BeFalse();

        subject.Joining.IsSet.Should().BeFalse("the topic did not subscribe the observer either");
    }

    [Fact]
    public async Task A_restored_connection_expires_what_the_topic_keeps()
    {
        var sut = await Sut();
        await WaitForSubscribeAsync();
        var entry = new KeptEntry();
        using var subscription = sut.Subscribe(entry);

        _redisConnector.OnConnectionFailed += Raise.Event<EventHandler>(_redisConnector, EventArgs.Empty);
        _redisConnector.OnConnectionRestored += Raise.Event<EventHandler>(_redisConnector, EventArgs.Empty);

        await entry.Missed.Task.WaitAsync(testContextAccessor.Current.CancellationToken);

        entry.Missed.Task.IsCompletedSuccessfully.Should().BeTrue("the topic expires what it keeps");
    }

    [Fact]
    public async Task A_resubscribe_after_a_reconnect_expires_what_the_topic_keeps()
    {
        var sut = await Sut();
        await WaitForSubscribeAsync();
        var entry = new KeptEntry();
        using var subscription = sut.Subscribe(entry);

        _redisConnector.OnReconnected += Raise.Event<EventHandler>(_redisConnector, EventArgs.Empty);

        _clock.Advance(_options.SubscriberDueTime!.Value);
        await entry.Missed.Task.WaitAsync(testContextAccessor.Current.CancellationToken);

        entry.Missed.Task.IsCompletedSuccessfully.Should().BeTrue("the topic expires what it keeps");
    }

    public ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    public ValueTask InitializeAsync()
    {
        _fixture.Inject<TimeProvider>(_clock);
        _database = _fixture.Freeze<IDatabase>();

        _fixture.Inject<Func<IDatabase>>(() => _database);
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .Returns(c =>
            {
                _channel = c.Arg<RedisChannel>()!;
                return 1;
            });
        _topicKey = _fixture.Freeze<string>();
        _fixture.Inject(_topicKey);
        _fixture.Inject<Func<IEventSubject<ICacheEvent>>>(() => new KeyedSubject<ICacheEvent>(Microsoft.Extensions.Logging.Abstractions.NullLogger<KeyedSubject<ICacheEvent>>.Instance));
        _redisChannelStrategy = _fixture.Freeze<IRedisChannelStrategy>();
        _redisChannelStrategy.GetRedisChannel(_topicKey).Returns(c => new RedisChannel(_topicKey, RedisChannel.PatternMode.Auto));
        _resiliencePipelineProvider = EmptyResiliencePipelineProvider.Instance;
        _fixture.Inject(_resiliencePipelineProvider);
        _subscriber = _fixture.Freeze<ISubscriber>();
        _observer = _fixture.Freeze<IObserver<ICacheEvent>>();
        _observer.When(x => x.OnNext(Arg.Any<ICacheEvent>()))
            .Do(c => { _onNextMessages.Add(c.Arg<ICacheEvent>()!); _received.TrySetResult(); });
        _observer.When(x => x.OnCompleted())
            .Do(c => _onCompleted = true);
        _subscriber.When(x => x.Subscribe(Arg.Any<RedisChannel>(), Arg.Any<Action<RedisChannel, RedisValue>>(), Arg.Any<CommandFlags>()))
            .Do(c =>
            {
                _actualRedisChannel = c.Arg<RedisChannel>().ToString();
                _handler = c.Arg<Action<RedisChannel, RedisValue>>();
                _subscribeCalled.TrySetResult();
            });
        _subscriber.When(x => x.Unsubscribe(Arg.Any<RedisChannel>(), Arg.Any<Action<RedisChannel, RedisValue>?>(), Arg.Any<CommandFlags>()))
            .Do(c =>
            {
                _actualRedisChannel = c.Arg<RedisChannel>().ToString();
                _unsubscribeCalled.TrySetResult();
            });
        _formatter = new TestCacheEventFormatterProxy();
        _fixture.Inject<IEventFormatterProxy<ICacheEvent>>(_formatter);
        _options = new RedisPubSubTopicOptions
        {
            SubscriberTimeout = _delay,
            SubscriberDueTime = TimeSpan.Zero,
            ConnectionMonitorEnabled = true,
        };
        _fixture.Inject(_options);

        _redisConnector = _fixture.Freeze<IRedisConnector>();
        _redisConnector.Database.Returns(_database);
        _redisConnector.Subscriber.Returns(_subscriber);
        _redisConnector.IsConnected.Returns(ctx => _isConnected);

        _fixture.Inject<IConnectionState>(_redisConnector);

        return ValueTask.CompletedTask;
    }
    private Task<RedisPubSubTopic<ICacheEvent>> Sut(bool startSubscription = true)
    {
        if (_sut != null)
        {
            return Task.FromResult(_sut);
        }
        _sut = new RedisPubSubTopic<ICacheEvent>(_topicKey, _fixture.Create<Uri>(), _redisConnector, _redisConnector, _redisChannelStrategy, _fixture.Create<Func<IEventSubject<ICacheEvent>>>(), _formatter, _resiliencePipelineProvider, _options, _fixture.Create<ILogger<RedisPubSubTopic<ICacheEvent>>>(), _clock, testContextAccessor.Current.CancellationToken);
        if (startSubscription) { _clock.Advance(TimeSpan.Zero); }
        return Task.FromResult(_sut);
    }

    /// <summary>The local tier of a layered string cache whose one observer joins <paramref name="topic"/>.</summary>
    private LocalMemorySetter SetterOver(ITopic<ICacheEvent> topic, Microsoft.Extensions.Caching.Memory.IMemoryCache local, InMemoryRedisCacheOptions options)
    {
        var telemetry = Substitute.For<ICachingTelemetryProvider>();
        var topics = Substitute.For<ITopicProvider>();
        topics.Create(Arg.Any<TopicKey>()).Returns(topic);
        return new LocalMemorySetter(
            "cache",
            new ChangeTokenFactory<byte[]>(Options.Create(new CacheOptions()), new SystemJsonByteSerializerProxy(), NullLoggerFactory.Instance, telemetry),
            topics,
            local,
            NullLogger.Instance,
            _clock,
            options,
            options,
            telemetry)
        {
            DropsOnRefreshEvent = true,
            OwnMemoryCache = true,
        };
    }

    private Task WaitForSubscribeAsync() =>
        _subscribeCalled.Task.WaitAsync(testContextAccessor.Current.CancellationToken);

    private sealed class MissedObserver : IObserver<ICacheEvent>, IMissedEventsObserver
    {
        public TaskCompletionSource<MissedEventsReason> Lost { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void OnNext(ICacheEvent value)
        {
        }

        public void OnError(Exception error)
        {
        }

        public void OnCompleted()
        {
        }

        public void OnEventsMissed(MissedEventsReason reason) => Lost.TrySetResult(reason);
    }

    /// <summary>A subject whose next subscription waits, mid-join, until the subscription that expires it goes in place.</summary>
    private sealed class HeldSubject : IEventSubject<ICacheEvent>
    {
        private readonly KeyedSubject<ICacheEvent> _inner = new(Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        private readonly ManualResetEventSlim _invalidated = new();

        public ManualResetEventSlim Joining { get; } = new();

        public IDisposable Subscribe(IObserver<ICacheEvent> observer)
        {
            Joining.Set();
            _invalidated.Wait(TestContext.Current.CancellationToken);
            return _inner.Subscribe(observer);
        }

        public void OnNext(ICacheEvent value) => _inner.OnNext(value);

        public void OnCompleted() => _inner.OnCompleted();

        public void Invalidate(MissedEventsReason reason)
        {
            _inner.Invalidate(reason);
            _invalidated.Set();
        }

        public void Dispose() => _inner.Dispose();
    }

    private sealed class UnplacedEntry : IObserver<ICacheEvent>, IMissedEventsObserver
    {
        public TaskCompletionSource Missed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Runs when the subject compares it with another observer, which it does as that one joins.</summary>
        public Action? Compared { get; init; }

        public override bool Equals(object? obj)
        {
            if (!ReferenceEquals(this, obj))
            {
                Compared?.Invoke();
            }

            return ReferenceEquals(this, obj);
        }

        public override int GetHashCode() => System.Runtime.CompilerServices.RuntimeHelpers.GetHashCode(this);

        public void OnNext(ICacheEvent value)
        {
        }

        public void OnError(Exception error)
        {
        }

        public void OnCompleted()
        {
        }

        public void OnEventsMissed(MissedEventsReason reason) => Missed.TrySetResult();
    }

    private sealed class KeptEntry : ITopicObserver<ICacheEvent>, IMissedEventsObserver
    {
        public TaskCompletionSource Missed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public string Key => "order:1";

        public bool Throws { get; init; }

        public void OnNext(ICacheEvent value)
        {
        }

        public void OnError(Exception error)
        {
        }

        public void OnCompleted()
        {
        }

        public void OnEventsMissed(MissedEventsReason reason)
        {
            Missed.TrySetResult();
            if (Throws)
            {
                throw new InvalidOperationException("boom");
            }
        }
    }
}
