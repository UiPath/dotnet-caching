using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using NSubstitute.ExceptionExtensions;
using NSubstitute.Extensions;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Broadcast;

public class RedisStreamsTopicTests(ITestContextAccessor testContextAccessor) : IAsyncLifetime
{
    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);
    private readonly System.Threading.Channels.Channel<bool> _published = System.Threading.Channels.Channel.CreateUnbounded<bool>();
    private readonly TaskCompletionSource _invalidated = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private int _doorbellsObserved;
    private RedisStreamsTopicOptions _redisStreamsTopicOptions = default!;
    private RedisCacheOptions _redisCacheOptions = default!;
    private CacheOptions _cacheOptions = default!;
    private IEventSubject<ICacheEvent> _subject = default!;
    private CancellationTokenSource _cancellationTokenSource = default!;
    private IObserver<ICacheEvent> _observer = default!;
    private IConnectionState _connectionState = default!;
    private IDatabase _database = default!;
    private IRedisConnector _redis = default!;
    private IResiliencePipelineProvider _resiliencePipelineProvider = default!;
    private bool _isConnected = true;

    private RedisStreamsTopic<ICacheEvent>? _sut = null;
    private RedisStreamsTopic<ICacheEvent> Sut => _sut ??= _fixture.Create<RedisStreamsTopic<ICacheEvent>>();

    [Fact]
    public void A_notified_interval_below_the_poll_interval_is_refused_when_the_topic_is_made()
    {
        _redisStreamsTopicOptions.PollInterval = TimeSpan.FromSeconds(1);
        _redisStreamsTopicOptions.NotifiedPollInterval = TimeSpan.FromMilliseconds(500);
        _redisStreamsTopicOptions.NotifyMinInterval = TimeSpan.Zero;

        var act = () => Sut;

        act.Should().Throw<Exception>().Which.ToString().Should().Contain(nameof(RedisStreamsTopicOptions.NotifiedPollInterval));
    }

    [Fact]
    public void Dispose_works_as_expected()
    {
        var act = () => Sut.Dispose();
        act.Should().NotThrow();
    }

    [Theory]
    [InlineData("ERR something")]
    [InlineData("BUSYGROUP Consumer Group name already exists")]
    public void Subscribe_sends_no_synchronous_group_create(string error)
    {
        var observer = _fixture.Create<IObserver<ICacheEvent>>();
        _database.StreamCreateConsumerGroup(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<RedisValue>())
            .Throws(new RedisServerException(RedisErrorKind.None, CommandFlags.None, error));

        Action act = () => Sut.Subscribe(observer);

        act.Should().NotThrow();
        _database.DidNotReceiveWithAnyArgs().StreamCreateConsumerGroup(default, default, default);
    }

    [Fact]
    public async Task Publish_When_NotConnected()
    {
        _isConnected = false;
        var actual = await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), testContextAccessor.Current.CancellationToken);
        actual.Should().BeFalse();
        await _database.DidNotReceive().StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>());
    }

    [Fact]
    public void A_subject_from_outside_the_library_attaches_no_observer()
    {
        var observer = new AttachedObserver("k");

        ((IDetachableTopic<ICacheEvent>)Sut).TryAttach(observer).Should().BeFalse();
        ((IDetachableTopic<ICacheEvent>)Sut).Detach(observer);

        _subject.DidNotReceive().Subscribe(Arg.Any<IObserver<ICacheEvent>>());
    }

    [Fact]
    public void A_subject_from_outside_the_library_takes_no_observer_after_the_keys()
    {
        ((IDetachableTopic<ICacheEvent>)Sut).SubscribeAfterKeys(new UnplacedObserver()).Should().BeNull();

        _subject.DidNotReceive().Subscribe(Arg.Any<IObserver<ICacheEvent>>());
    }

    [Fact]
    public void An_observer_after_the_keys_hears_every_event_until_it_leaves()
    {
        // The reader finds nothing in the stream, so the subject is told only what the test tells it.
        _database.StreamReadGroupAsync((RedisKey)"stream", "group", "consumer", ">", 1)
            .ReturnsForAnyArgs(Task.FromResult(Array.Empty<StreamEntry>()));
        var subject = new KeyedSubject<ICacheEvent>(Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        _fixture.Inject<Func<IEventSubject<ICacheEvent>>>(() => subject);
        IDetachableTopic<ICacheEvent> detachable = Sut;
        var observer = new UnplacedObserver();

        var subscription = detachable.SubscribeAfterKeys(observer);
        subject.OnNext(new TestCacheEvent { Id = "1", Source = new Uri("urn:test"), Data = new CacheEventData("k") });
        subject.OnNext(new TestCacheEvent { Id = "2", Source = new Uri("urn:test"), Data = new CacheEventData("other") });
        subscription!.Dispose();
        subject.OnNext(new TestCacheEvent { Id = "3", Source = new Uri("urn:test"), Data = new CacheEventData("k") });

        observer.Events.Should().Be(2);
        detachable.SubscribeAfterKeys(new AttachedObserver("k")).Should().BeNull("an observer with a place joins as one");
    }

    [Fact]
    public async Task An_observer_after_the_keys_that_joins_while_a_loss_is_reported_is_told_itself()
    {
        var lose = false;
        var lost = 0;
        var reads = 0;
        // As in the test below: only reads of new entries count, and the loss is decided before the count.
        _database.StreamReadGroupAsync((RedisKey)"stream", "group", "consumer", ">", 1)
            .ReturnsForAnyArgs(call =>
            {
                if (call.ArgAt<RedisValue?>(3) != StreamConstants.UndeliveredMessages)
                {
                    return Task.FromResult(Array.Empty<StreamEntry>());
                }

                var failing = Volatile.Read(ref lose);
                Interlocked.Increment(ref reads);
                return failing && Interlocked.Increment(ref lost) == 1
                    ? Task.FromException<StreamEntry[]>(new RedisException("NOGROUP No such key or consumer group"))
                    : Task.FromResult(Array.Empty<StreamEntry>());
            });
        _redisStreamsTopicOptions.PollInterval = TimeSpan.FromMilliseconds(20);
        _redisStreamsTopicOptions.NotifyEnabled = false;
        var subject = new KeyedSubject<ICacheEvent>(Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        _fixture.Inject<Func<IEventSubject<ICacheEvent>>>(() => subject);
        using var joining = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var token = testContextAccessor.Current.CancellationToken;
        IDetachableTopic<ICacheEvent> detachable = Sut;
        var late = new UnplacedObserver();
        // The subject compares the observers it holds with the one that joins, so this one holds the late one in the middle of its join.
        var joined = new UnplacedObserver(other =>
        {
            if (ReferenceEquals(other, late))
            {
                joining.Set();
                release.Wait(token);
            }
        });
        using var first = detachable.SubscribeAfterKeys(joined);

        var subscribing = Task.Run(() => detachable.SubscribeAfterKeys(late), token);
        joining.Wait(token);
        // A read issued before the observers joined may answer after them. The loss comes to a read issued after.
        await ReadsAfterAsync(() => Volatile.Read(ref reads));
        Volatile.Write(ref lose, true);
        await PollAsync();
        await joined.Told.WaitAsync(token);

        release.Set();
        using var second = await subscribing;

        using var scope = new AwesomeAssertions.Execution.AssertionScope();
        second.Should().NotBeNull();
        joined.Losses.Should().Be(1);
        late.Losses.Should().Be(1, "a loss reported while it joined expired the others before it, so it is told itself");
    }

    [Fact]
    public void An_attached_observer_hears_its_key_until_it_detaches()
    {
        var subject = new KeyedSubject<ICacheEvent>(Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        _fixture.Inject<Func<IEventSubject<ICacheEvent>>>(() => subject);
        IDetachableTopic<ICacheEvent> detachable = Sut;
        var observer = new AttachedObserver("k");
        var cacheEvent = new TestCacheEvent { Id = "1", Source = new Uri("urn:test"), Data = new CacheEventData("k") };

        detachable.TryAttach(observer).Should().BeTrue();
        subject.OnNext(cacheEvent);
        detachable.Detach(observer);
        detachable.Detach(observer);
        subject.OnNext(cacheEvent);

        observer.Events.Should().Be(1);
    }

    [Fact]
    public void It_Subscribes_to_subject()
    {
        var disposable = Sut.Subscribe(_observer);
        disposable.Should().NotBeNull();
        _subject.Received().Subscribe(Arg.Any<IObserver<ICacheEvent>>());
    }

    [Fact]
    public async Task Publish_event()
    {
        var ev = _fixture.Create<ICacheEvent>();
        var actual = await Sut.PublishAsync(ev, testContextAccessor.Current.CancellationToken);

        await _database.Received()
            .StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>());
        actual.Should().BeTrue();
    }

    [Fact]
    public async Task A_publish_the_caller_cancels_reaches_the_caller_and_is_not_logged()
    {
        var logger = _fixture.Freeze<ILogger<RedisStreamsTopic<ICacheEvent>>>();
        logger.IsEnabled(Arg.Any<LogLevel>()).Returns(true);
        var pending = new TaskCompletionSource<RedisValue>(TaskCreationOptions.RunContinuationsAsynchronously);
        _database.StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .Returns(pending.Task);
        using var cts = new CancellationTokenSource();

        var publish = Sut.PublishAsync(_fixture.Create<ICacheEvent>(), cts.Token).AsTask();
        await cts.CancelAsync();
        pending.SetException(new OperationCanceledException(cts.Token));

        await publish.Invoking(p => p).Should().ThrowAsync<OperationCanceledException>();
        logger.ReceivedCalls().Should().NotContain(c => c.GetMethodInfo().Name == nameof(ILogger.Log) && (LogLevel)c.GetArguments()[0]! >= LogLevel.Warning && c.GetArguments()[3] is OperationCanceledException);
    }

    [Fact]
    public async Task A_published_entry_carries_the_payload_under_the_field_name_and_the_source_after_it()
    {
        var formatter = _fixture.Freeze<IEventFormatterProxy<ICacheEvent>>();
        var ev = _fixture.Create<ICacheEvent>();
        ev.Source.Returns(new Uri("urn:Writer-Node"));
        byte[] payload = [1, 2, 3];
        formatter.Encode(ev).Returns(payload);
        var fields = ArrangeAddCapture();

        (await Sut.PublishAsync(ev, testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        fields.Value.Should().NotBeNull();
        fields.Value!.Select(f => f.Name.ToString()).Should().Equal(_redisStreamsTopicOptions.FieldName, "src");
        ((byte[]?)fields.Value[0].Value).Should().Equal(payload);
        fields.Value[1].Value.ToString().Should().Be("urn:Writer-Node");
        // A 3.0 reader takes the payload by its field name (`@event[_context.FieldName]` in RedisStreamSubjectWriter at v3.0.0), so the second field is ignored.
        var entry = new StreamEntry("1-0", fields.Value);
        ((ReadOnlyMemory<byte>)entry[_redisStreamsTopicOptions.FieldName]).ToArray().Should().Equal(payload);
    }

    [Fact]
    public async Task An_event_without_a_source_is_published_with_the_payload_alone()
    {
        var ev = _fixture.Create<ICacheEvent>();
        ev.Source.Returns((Uri?)null);
        var fields = ArrangeAddCapture();

        (await Sut.PublishAsync(ev, testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        fields.Value.Should().ContainSingle().Which.Name.Should().Be((RedisValue)_redisStreamsTopicOptions.FieldName);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_open_circuit_still_sends_an_event(bool notify)
    {
        _redisStreamsTopicOptions.NotifyEnabled = notify;
        _fixture.Inject<IResiliencePipelineProvider>(new DefaultResiliencePipelineProvider(new ResilienceOptions { ExceptionsAllowedBeforeBreaking = 2 }, _clock, Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance, NullTelemetryProvider.Instance, disruptionState: null));
        var unanswered = Task.FromException<RedisValue>(new RedisTimeoutException(CommandFlags.None, "client timeout", CommandStatus.Sent));
        _database
            .StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .Returns(unanswered, unanswered, Task.FromResult<RedisValue>("1-1"));
        var ev = _fixture.Create<ICacheEvent>();
        await Sut.PublishAsync(ev, testContextAccessor.Current.CancellationToken);
        await Sut.PublishAsync(ev, testContextAccessor.Current.CancellationToken);

        (await Sut.PublishAsync(ev, testContextAccessor.Current.CancellationToken)).Should().BeTrue("an event that is not sent leaves the old value in the memory of the other nodes");
    }

    [Fact]
    public async Task Publish_event_exception()
    {
        var ev = _fixture.Create<ICacheEvent>();
        _database
            .StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .ThrowsAsync<Exception>();
        var actual = await Sut.PublishAsync(ev, testContextAccessor.Current.CancellationToken);
        actual.Should().BeFalse();
    }

    [Fact]
    public async Task Publish_does_not_publish_pubsub_when_notify_disabled()
    {
        _redisStreamsTopicOptions.NotifyEnabled = false;
        _sut = null;

        _database.StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .Returns("1-0");

        var ev = _fixture.Create<ICacheEvent>();
        var ok = await Sut.PublishAsync(ev, testContextAccessor.Current.CancellationToken);

        ok.Should().BeTrue();
        await _database.DidNotReceiveWithAnyArgs().PublishAsync(
            channel: default,
            message: default,
            flags: default);
    }

    [Fact]
    public async Task Publish_publishes_pubsub_after_xadd_when_notify_enabled()
    {
        _redisStreamsTopicOptions.NotifyEnabled = true;
        _redisStreamsTopicOptions.NotifySubscriberTimeout = TimeSpan.FromSeconds(60);
        _redisStreamsTopicOptions.NotifySubscriberDueTime = TimeSpan.FromSeconds(60);
        _sut = null;

        _database.StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .Returns("1-0");

        var ev = _fixture.Create<ICacheEvent>();
        var ok = await Sut.PublishAsync(ev, testContextAccessor.Current.CancellationToken);

        ok.Should().BeTrue();
        await _database.Received(1).PublishAsync(
            Arg.Any<RedisChannel>(),
            (RedisValue)(_cacheOptions.SourceUri ?? CacheOptions.MachineUri).ToString().ToLowerInvariant(),
            CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task On_a_single_primary_the_doorbell_goes_out_behind_the_xadd_before_its_reply()
    {
        ArrangeDoorbell();
        Primaries(ServerType.Standalone);
        var added = ArrangeGatedAdd();

        var publishing = Sut.PublishAsync(_fixture.Create<ICacheEvent>(), testContextAccessor.Current.CancellationToken);

        await _database.Received(1).PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), CommandFlags.DemandMaster);
        publishing.IsCompleted.Should().BeFalse("the XADD has not been answered yet");
        added.SetResult("1-0");
        (await publishing).Should().BeTrue();
        await _database.Received(1).PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task On_a_cluster_or_before_the_topology_is_known_the_doorbell_waits_for_the_xadd_reply(bool cluster)
    {
        ArrangeDoorbell();
        if (cluster)
        {
            Primaries(ServerType.Cluster, ServerType.Cluster);
        }

        var added = ArrangeGatedAdd();

        var publishing = Sut.PublishAsync(_fixture.Create<ICacheEvent>(), testContextAccessor.Current.CancellationToken);

        await _database.DidNotReceiveWithAnyArgs().PublishAsync(default, default, default);
        added.SetResult("1-0");
        (await publishing).Should().BeTrue();
        await _database.Received(1).PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task The_topology_is_read_once_it_is_known_and_again_after_a_reconnect()
    {
        ArrangeDoorbell();
        var token = testContextAccessor.Current.CancellationToken;
        var added = ArrangeGatedAdd();
        var publishingRead = Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token);
        var publishing = publishingRead.AsTask();
        await _database.DidNotReceiveWithAnyArgs().PublishAsync(default, default, default);
        added.SetResult("1-0");
        (await publishing).Should().BeTrue();

        // Known now: the next doorbell goes out behind the XADD, and the one after that too, without asking again.
        Primaries(ServerType.Standalone);
        for (var i = 2; i <= 3; i++)
        {
            added = ArrangeGatedAdd();
            var loopPublish = Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token);
            publishing = loopPublish.AsTask();
            await _database.Received(i).PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
            added.SetResult("1-0");
            (await publishing).Should().BeTrue();
        }

        _redis.Received(2).GetPrimaries();

        // A reconnect may be to a cluster: asked again, and the doorbell waits for the reply.
        Primaries(ServerType.Cluster);
        _redis.OnReconnected += Raise.Event<EventHandler>(_redis, EventArgs.Empty);
        added = ArrangeGatedAdd();
        publishing = Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token).AsTask();
        await _database.Received(3).PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
        added.SetResult("1-0");
        (await publishing).Should().BeTrue();
        await _database.Received(4).PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task With_no_minimum_interval_set_the_folded_ring_goes_out_as_soon_as_the_doorbell_is_answered()
    {
        ArrangeDoorbell();
        Sut.DoorbellSpacing.Should().Be(TimeSpan.Zero, "the default spaces doorbells by the round trip alone");
        var first = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondSent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>()).Returns(_ => NotifyPublish(() =>
            {
            if (Interlocked.Increment(ref calls) == 1)
            {
                return first.Task;
            }

            secondSent.TrySetResult();
            return Task.FromResult(1L);
        }));
        var token = testContextAccessor.Current.CancellationToken;

        for (var i = 0; i < 3; i++)
        {
            (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();
        }

        Volatile.Read(ref calls).Should().Be(1, "the rings during a doorbell fold into one more");
        first.SetResult(1);
        await secondSent.Task.WaitAsync(token);
        Volatile.Read(ref calls).Should().Be(2, "the folded ring is one doorbell, sent once the first is answered");
    }

    [Fact]
    public async Task A_burst_of_events_rings_the_doorbell_once_and_then_once_more_for_the_rest()
    {
        _redisStreamsTopicOptions.NotifyEnabled = true;
        _redisStreamsTopicOptions.NotifySubscriberTimeout = TimeSpan.FromSeconds(60);
        _redisStreamsTopicOptions.NotifySubscriberDueTime = TimeSpan.FromSeconds(60);
        _sut = null;
        _database.StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .Returns("1-0");
        var gate = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs(_ => NotifyPublish(() => gate.Task));

        for (var i = 0; i < 20; i++)
        {
            (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), testContextAccessor.Current.CancellationToken)).Should().BeTrue();
        }

        await _database.ReceivedWithAnyArgs(1).PublishAsync(default, default, default);
        gate.SetResult(1);
        await DoorbellCallsSettledAsync(Doorbells, 2, testContextAccessor.Current.CancellationToken);

        _clock.Advance(TimeSpan.FromMilliseconds(100));
        await _database.ReceivedWithAnyArgs(2).PublishAsync(default, default, default);
    }

    [Fact]
    public async Task Rings_within_the_minimum_interval_fold_into_one_doorbell_sent_once_it_has_passed()
    {
        _redisStreamsTopicOptions.NotifyEnabled = true;
        _redisStreamsTopicOptions.NotifySubscriberTimeout = TimeSpan.FromSeconds(60);
        _redisStreamsTopicOptions.NotifySubscriberDueTime = TimeSpan.FromSeconds(60);
        _sut = null;
        _database.StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .Returns("1-0");
        var sent = new List<long>();
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs(_ => NotifyPublish(() =>
            {
                lock (sent)
                {
                    sent.Add(_clock.GetTimestamp());
                }

                return Task.FromResult(1L);
            }));
        Sut.DoorbellSpacing = TimeSpan.FromSeconds(2);
        _clock.Advance(Sut.DoorbellSpacing);
        var token = testContextAccessor.Current.CancellationToken;

        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();
        for (var i = 0; i < 10; i++)
        {
            (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();
        }

        await DoorbellCallsSettledAsync(() => sent.Count, 1, token, settle: false);
        lock (sent)
        {
            sent.Should().HaveCount(1, "the first ring goes out at once and the rest wait out the interval");
        }

        await DoorbellCallsSettledAsync(() => sent.Count, 2, token, settle: false);
        _clock.Advance(TimeSpan.FromMilliseconds(2_500));
        lock (sent)
        {
            sent.Should().HaveCount(2, "the waiting rings fold into one doorbell");
            _clock.GetElapsedTime(sent[0], sent[1]).Should().BeGreaterThanOrEqualTo(TimeSpan.FromMilliseconds(1_500));
        }

    }

    [Fact]
    public async Task A_doorbell_stalled_on_redis_holds_the_rings_behind_it_only_for_its_timeout()
    {
        _redisStreamsTopicOptions.NotifyEnabled = true;
        _redisStreamsTopicOptions.NotifySubscriberTimeout = TimeSpan.FromSeconds(60);
        _redisStreamsTopicOptions.NotifySubscriberDueTime = TimeSpan.FromSeconds(60);
        _sut = null;
        _database.StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .Returns("1-0");
        var stalled = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        // Only the first doorbell stalls: a second that stalled too would have its folded ring retried after its own timeout.
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs(_ => NotifyPublish(() => Interlocked.Increment(ref calls) == 1 ? stalled.Task : Task.FromResult(1L)));
        Sut.DoorbellTimeout = TimeSpan.FromMilliseconds(200);

        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), testContextAccessor.Current.CancellationToken)).Should().BeTrue();
        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        _clock.Advance(Sut.DoorbellTimeout);
        await DoorbellCallsSettledAsync(Doorbells, 2, testContextAccessor.Current.CancellationToken);

        await _database.ReceivedWithAnyArgs(2).PublishAsync(default, default, default);
        stalled.SetResult(1);
    }

    [Fact]
    public async Task Publish_returns_true_when_doorbell_publish_throws_synchronously()
    {
        _redisStreamsTopicOptions.NotifyEnabled = true;
        _redisStreamsTopicOptions.NotifySubscriberTimeout = TimeSpan.FromSeconds(60);
        _redisStreamsTopicOptions.NotifySubscriberDueTime = TimeSpan.FromSeconds(60);
        _sut = null;

        _database.StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .Returns("1-0");
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs<Task<long>>(_ => NotifyPublish(() => throw new RedisException("doorbell down")));

        var ev = _fixture.Create<ICacheEvent>();
        var ok = await Sut.PublishAsync(ev, testContextAccessor.Current.CancellationToken);

        ok.Should().BeTrue();
    }

    [Fact]
    public async Task A_doorbell_that_times_out_at_once_does_not_stop_the_next_ring()
    {
        _redisStreamsTopicOptions.NotifyEnabled = true;
        _redisStreamsTopicOptions.NotifySubscriberTimeout = TimeSpan.FromSeconds(60);
        _redisStreamsTopicOptions.NotifySubscriberDueTime = TimeSpan.FromSeconds(60);
        _sut = null;
        _database.StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .Returns("1-0");
        var calls = 0;
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs(_ => NotifyPublish(() => Interlocked.Increment(ref calls) == 1 ? throw new TimeoutException("timed out") : Task.FromResult(1L)));

        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), testContextAccessor.Current.CancellationToken)).Should().BeTrue();
        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        await DoorbellCallsSettledAsync(() => Volatile.Read(ref calls), 2, testContextAccessor.Current.CancellationToken);

        Volatile.Read(ref calls).Should().BeGreaterThanOrEqualTo(2);
    }

    [Theory]
    [InlineData(1, 3)]
    [InlineData(int.MaxValue, 4)]
    public async Task Rings_folded_into_a_doorbell_that_fails_are_retried_a_bounded_number_of_times(int failuresBeforeSuccess, int expectedCalls)
    {
        ArrangeDoorbell();
        var calls = 0;
        var first = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs(_ => NotifyPublish(() =>
            {
                var n = Interlocked.Increment(ref calls);
                if (n == 1)
                {
                    return first.Task;
                }

                return n - 1 <= failuresBeforeSuccess
                    ? Task.FromException<long>(new RedisException("down"))
                    : Task.FromResult(1L);
            }));
        _redisStreamsTopicOptions.NotifyMinInterval = TimeSpan.FromMilliseconds(200);
        var token = testContextAccessor.Current.CancellationToken;

        // The first doorbell stays in flight until both later rings have folded into the next one.
        await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token);
        await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token);
        await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token);
        first.SetResult(1L);

        await DoorbellCallsSettledAsync(() => Volatile.Read(ref calls), expectedCalls, token);

        Volatile.Read(ref calls).Should().Be(expectedCalls, "the doorbell for the folded ring is retried until it goes out, at most twice");
    }

    [Fact]
    public async Task A_failed_doorbell_with_no_folded_ring_is_not_retried()
    {
        ArrangeDoorbell();
        var calls = 0;
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs(_ => NotifyPublish(() => Interlocked.Increment(ref calls) > 0 ? Task.FromException<long>(new RedisException("down")) : Task.FromResult(1L)));
        _redisStreamsTopicOptions.NotifyMinInterval = TimeSpan.FromMilliseconds(200);
        var token = testContextAccessor.Current.CancellationToken;

        await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token);
        _clock.Advance(TimeSpan.FromMilliseconds(700));

        Volatile.Read(ref calls).Should().Be(1);
    }

    [Fact]
    public async Task A_ring_that_lands_during_a_doorbell_is_retried_when_its_follow_up_fails()
    {
        ArrangeDoorbell();
        var calls = 0;
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs(_ => NotifyPublish(() =>
            {
                var n = Interlocked.Increment(ref calls);
                if (n == 1)
                {
                    Sut.PublishAsync(_fixture.Create<ICacheEvent>(), CancellationToken.None).AsTask().GetAwaiter().GetResult();
                }

                return n == 2 ? Task.FromException<long>(new RedisException("down")) : Task.FromResult(1L);
            }));
        _redisStreamsTopicOptions.NotifyMinInterval = TimeSpan.FromMilliseconds(100);

        await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), testContextAccessor.Current.CancellationToken);
        await DoorbellCallsSettledAsync(() => Volatile.Read(ref calls), 3, testContextAccessor.Current.CancellationToken);

        Volatile.Read(ref calls).Should().Be(3, "the follow-up doorbell owes the ring that landed during the first one");
    }

    [Fact]
    public async Task A_ring_that_lands_after_the_retries_are_spent_gets_its_own_retries()
    {
        ArrangeDoorbell();
        var calls = 0;
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs(_ => NotifyPublish(() =>
            {
                var n = Interlocked.Increment(ref calls);
                if (n is 1 or 4)
                {
                    Sut.PublishAsync(_fixture.Create<ICacheEvent>(), CancellationToken.None).AsTask().GetAwaiter().GetResult();
                }

                return n == 1 ? Task.FromResult(1L) : Task.FromException<long>(new RedisException("down"));
            }));
        _redisStreamsTopicOptions.NotifyMinInterval = TimeSpan.FromMilliseconds(100);

        await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), testContextAccessor.Current.CancellationToken);
        await DoorbellCallsSettledAsync(() => Volatile.Read(ref calls), 7, testContextAccessor.Current.CancellationToken);

        Volatile.Read(ref calls).Should().Be(7, "the second ring is retried twice after its own failure, then the run ends");
    }

    [Fact]
    public async Task A_topic_disposed_while_a_ring_waits_stops_the_doorbell_without_a_failure()
    {
        var logger = _fixture.Freeze<ILogger<RedisStreamsTopic<ICacheEvent>>>();
        logger.IsEnabled(Arg.Any<LogLevel>()).Returns(true);
        ArrangeDoorbell();
        var calls = 0;
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs(_ => NotifyPublish(() =>
            {
                Interlocked.Increment(ref calls);
                // A ring that arrives during the send, and the topic going away before the doorbell loops to answer it.
                Sut.PublishAsync(_fixture.Create<ICacheEvent>(), CancellationToken.None).AsTask().GetAwaiter().GetResult();
                Sut.Dispose();
                return Task.FromResult(1L);
            }));
        Sut.DoorbellSpacing = TimeSpan.FromSeconds(10);
        _clock.Advance(Sut.DoorbellSpacing);

        await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), testContextAccessor.Current.CancellationToken);
        _clock.Advance(TimeSpan.FromMilliseconds(200));

        Volatile.Read(ref calls).Should().Be(1);
        logger.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(ILogger.Log) && c.GetArguments()[0] is LogLevel.Warning && c.GetArguments()[2]?.ToString()!.Contains("doorbell", StringComparison.Ordinal) == true)
            .Should().Be(0, "stopping is not a doorbell failure");
    }

    [Fact]
    public async Task A_stream_removed_while_in_use_invalidates_the_subject()
    {
        _database.StreamReadGroupAsync((RedisKey)"stream", "group", "consumer", ">", 1)
            .ReturnsForAnyArgs(StreamReads.NewOnly(
                Task.FromResult(Array.Empty<StreamEntry>()),
                Task.FromException<StreamEntry[]>(new RedisException("NOGROUP No such key or consumer group")),
                Task.FromResult(Array.Empty<StreamEntry>())));
        _redisStreamsTopicOptions.PollInterval = TimeSpan.FromMilliseconds(20);
        _redisStreamsTopicOptions.NotifyEnabled = false;
        _ = Sut;

        await PollAsync();
        await _invalidated.Task.WaitAsync(testContextAccessor.Current.CancellationToken);

        _subject.Received(1).Invalidate(MissedEventsReason.Lost);
    }

    [Fact]
    public async Task An_entry_stored_between_the_loss_of_the_group_and_a_group_made_past_a_peer_s_event_does_not_stay()
    {
        var lose = false;
        var (reads, lost, creates) = (0, 0, 0);
        _database.StreamReadGroupAsync((RedisKey)"stream", "group", "consumer", ">", 1)
            .ReturnsForAnyArgs(StreamReads.NewOnly(_ =>
            {
                Interlocked.Increment(ref reads);
                return Volatile.Read(ref lose) && Interlocked.Increment(ref lost) <= 2
                    ? Task.FromException<StreamEntry[]>(new RedisException("NOGROUP No such key or consumer group"))
                    : Task.FromResult(Array.Empty<StreamEntry>());
            }));
        _database.StreamCreateConsumerGroupAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<RedisValue?>(), Arg.Any<bool>(), Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs(_ => Interlocked.Increment(ref creates) == 1
                ? Task.FromException<bool>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down"))
                : Task.FromResult(true));
        _redisStreamsTopicOptions.PollInterval = TimeSpan.FromMilliseconds(20);
        _redisStreamsTopicOptions.NotifyEnabled = false;
        var subject = new KeyedSubject<ICacheEvent>(Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        _fixture.Inject<Func<IEventSubject<ICacheEvent>>>(() => subject);
        var token = testContextAccessor.Current.CancellationToken;
        _ = Sut;
        await ReadsAfterAsync(() => Volatile.Read(ref reads));
        var options = new InMemoryRedisCacheOptions();
        var telemetry = Substitute.For<ICachingTelemetryProvider>();
        var logging = Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance;
        using var local = new MemoryCacheFactory(_clock, logging).Get(options);
        var topics = Substitute.For<ITopicProvider>();
        topics.Create(Arg.Any<TopicKey>()).Returns(Sut);
        var setter = new LocalMemorySetter(
            "cache",
            new ChangeTokenFactory<byte[]>(Options.Create(_cacheOptions), new SystemJsonByteSerializerProxy(), logging, telemetry),
            topics,
            local,
            logging.CreateLogger("cache"),
            _clock,
            options,
            options,
            telemetry)
        {
            DropsOnRefreshEvent = true,
            OwnMemoryCache = true,
        };
        Store("warm");
        // Joined after the cache's observer, so told after it.
        var watcher = new UnplacedObserver();
        using var watching = ((IDetachableTopic<ICacheEvent>)Sut).SubscribeAfterKeys(watcher);
        await ReadsAfterAsync(() => Volatile.Read(ref reads));

        Volatile.Write(ref lose, true);
        await PollAsync();
        await watcher.Told.WaitAsync(token);
        local.TryGetValue("warm", out _).Should().BeFalse("the loss of the group is told once");
        Store("k");
        while (Volatile.Read(ref creates) < 2)
        {
            await PollAsync();
        }

        await ReadsAfterAsync(() => Volatile.Read(ref reads));

        local.TryGetValue("k", out _).Should().BeFalse("the group was made past what a peer may have added since");

        void Store(string key)
        {
            var expiration = _clock.GetUtcNow().AddHours(1);
            var stored = new CacheEntryOptions { CacheKey = key, TopicKey = new TopicKey("t"), Expiration = expiration };
            setter.Set(stored, new CacheEntryFactory().Create("v", expiration), typeof(string), null).Should().BeTrue();
        }
    }

    [Fact]
    public async Task Every_half_MaxLength_own_publishes_wake_a_read()
    {
        // The first read, before the topic is in use, is plain; the ones a wake brings run the check-and-read script.
        var reads = 0;
        _database.StreamReadGroupAsync((RedisKey)"stream", "group", "consumer", ">", 1)
            .ReturnsForAnyArgs(StreamReads.NewOnly(_ =>
            {
                Interlocked.Increment(ref reads);
                return Task.FromResult(Array.Empty<StreamEntry>());
            }));
        _database.Configure().ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs(_ =>
            {
                Interlocked.Increment(ref reads);
                return Task.FromResult(RedisResult.Create(
                [
                    RedisResult.Create(["length", 0, "last-generated-id", "0-0", "entries-added", 0]),
                    RedisResult.Create(Array.Empty<RedisResult>()),
                    RedisResult.Create(RedisValue.Null),
                ]));
            });
        _database.StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .Returns("1-0");
        _redisStreamsTopicOptions.PollInterval = TimeSpan.FromSeconds(30);
        _redisStreamsTopicOptions.MaxLength = 4;
        _redisStreamsTopicOptions.NotifyEnabled = false;
        var token = testContextAccessor.Current.CancellationToken;
        _ = Sut;
        (await ReadsAsync(1, token)).Should().BeTrue();

        await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token);
        _clock.Advance(TimeSpan.FromMilliseconds(300));
        Volatile.Read(ref reads).Should().Be(1, "one own entry is nowhere near the trim");
        await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token);

        (await ReadsAsync(2, token)).Should().BeTrue("own entries are read at the poll alone, so every MaxLength / 2 of them wakes a read before the trim can reach them");

        async Task<bool> ReadsAsync(int expected, CancellationToken ct)
        {
            await _clock.WhenTimerAsync(() => Volatile.Read(ref reads) >= expected).WaitAsync(ct);
            return Volatile.Read(ref reads) == expected;
        }
    }

    [Fact]
    public async Task A_stream_removed_after_a_subscribe_but_before_the_first_read_invalidates_the_subject()
    {
        var reads = 0;
        var joined = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var successfulRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var thirdRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _database.StreamReadGroupAsync((RedisKey)"stream", "group", "consumer", ">", 1)
            .ReturnsForAnyArgs(_ => ReadAsync());
        _database.StreamCreateConsumerGroupAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<RedisValue?>())
            .ThrowsAsyncForAnyArgs(new RedisServerException(RedisErrorKind.None, CommandFlags.None, TestErrors.ConsumerGroupNameExists));
        _redisStreamsTopicOptions.PollInterval = TimeSpan.FromMilliseconds(20);
        _redisStreamsTopicOptions.NotifyEnabled = false;

        using var subscription = Sut.Subscribe(_observer);
        joined.SetResult();
        await successfulRead.Task.WaitAsync(testContextAccessor.Current.CancellationToken);
        await _clock.WhenTimerAsync(() => _clock.HasTimerDueBetween(_redisStreamsTopicOptions.PollInterval * 0.8, _redisStreamsTopicOptions.PollInterval));
        _clock.Advance(_redisStreamsTopicOptions.PollInterval);
        await thirdRead.Task.WaitAsync(testContextAccessor.Current.CancellationToken);

        _subject.Received(1).Invalidate(MissedEventsReason.Lost);

        // The reader starts with the topic. Its first read finds no group yet and is held until the subscriber has joined,
        // so the second is issued after the subscribe and finds the stream removed.
        async Task<StreamEntry[]> ReadAsync()
        {
            var read = Interlocked.Increment(ref reads);
            if (read == 1)
            {
                await joined.Task;
            }

            if (read <= 2)
            {
                throw new RedisException("NOGROUP No such key or consumer group");
            }

            successfulRead.TrySetResult();
            if (read >= 4)
            {
                thirdRead.TrySetResult();
            }

            return [];
        }
    }

    [Fact]
    public async Task A_loss_reaches_an_attached_observer_as_it_reaches_a_subscribed_one_and_not_a_detached_one()
    {
        var lose = false;
        var lost = 0;
        var reads = 0;
        // As in the test below: only reads of new entries count, and the loss is decided before the count.
        _database.StreamReadGroupAsync((RedisKey)"stream", "group", "consumer", ">", 1)
            .ReturnsForAnyArgs(call =>
            {
                if (call.ArgAt<RedisValue?>(3) != StreamConstants.UndeliveredMessages)
                {
                    return Task.FromResult(Array.Empty<StreamEntry>());
                }

                var failing = Volatile.Read(ref lose);
                Interlocked.Increment(ref reads);
                return failing && Interlocked.Increment(ref lost) == 1
                    ? Task.FromException<StreamEntry[]>(new RedisException("NOGROUP No such key or consumer group"))
                    : Task.FromResult(Array.Empty<StreamEntry>());
            });
        _redisStreamsTopicOptions.PollInterval = TimeSpan.FromMilliseconds(20);
        _redisStreamsTopicOptions.NotifyEnabled = false;
        var subject = new KeyedSubject<ICacheEvent>(Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
        _fixture.Inject<Func<IEventSubject<ICacheEvent>>>(() => subject);
        using var joining = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var token = testContextAccessor.Current.CancellationToken;
        IDetachableTopic<ICacheEvent> detachable = Sut;
        var subscribed = new AttachedObserver("subscribed");
        var attached = new AttachedObserver("attached");
        var left = new AttachedObserver("left");
        // The subject reads the key as it adds the observer, so this one is held in the middle of its join.
        var late = new AttachedObserver("late", () =>
        {
            joining.Set();
            release.Wait(token);
        });
        using var subscription = Sut.Subscribe(subscribed);
        detachable.TryAttach(attached).Should().BeTrue();
        detachable.TryAttach(left).Should().BeTrue();
        detachable.Detach(left);

        var attaching = Task.Run(() => detachable.TryAttach(late), token);
        joining.Wait(token);
        // A read issued before the observers joined may answer after them. The loss comes to a read issued after.
        await ReadsAfterAsync(() => Volatile.Read(ref reads));
        Volatile.Write(ref lose, true);
        await PollAsync();
        await Task.WhenAll(subscribed.Told, attached.Told).WaitAsync(token);

        release.Set();
        (await attaching).Should().BeTrue();

        using var scope = new AwesomeAssertions.Execution.AssertionScope();
        subscribed.Losses.Should().Be(1);
        attached.Losses.Should().Be(1, "the loss reaches an attached observer as it reaches a subscribed one");
        late.Losses.Should().Be(1, "a loss reported while it joined expired the others before it, so it is told itself");
        left.Losses.Should().Be(0, "a detached observer left the topic");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_observer_joining_while_a_loss_is_reported_is_told_itself(bool throws)
    {
        var lose = false;
        var lost = 0;
        var reads = 0;
        // Only reads of new entries count: the drain of pending entries at start does not make the group known, so a loss on
        // the read after it is no loss of this subscriber's. The loss is decided before the count, so a read the test sees counted answers.
        _database.StreamReadGroupAsync((RedisKey)"stream", "group", "consumer", ">", 1)
            .ReturnsForAnyArgs(call =>
            {
                if (call.ArgAt<RedisValue?>(3) != StreamConstants.UndeliveredMessages)
                {
                    return Task.FromResult(Array.Empty<StreamEntry>());
                }

                var failing = Volatile.Read(ref lose);
                Interlocked.Increment(ref reads);
                return failing && Interlocked.Increment(ref lost) == 1
                    ? Task.FromException<StreamEntry[]>(new RedisException("NOGROUP No such key or consumer group"))
                    : Task.FromResult(Array.Empty<StreamEntry>());
            });
        _redisStreamsTopicOptions.PollInterval = TimeSpan.FromMilliseconds(20);
        _redisStreamsTopicOptions.NotifyEnabled = false;
        using var joining = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        _subject.Subscribe(Arg.Any<IObserver<ICacheEvent>>()).Returns(_ =>
        {
            joining.Set();
            release.Wait(testContextAccessor.Current.CancellationToken);
            return Substitute.For<IDisposable>();
        });
        var entry = Substitute.For<IObserver<ICacheEvent>, IMissedEventsObserver>();
        if (throws)
        {
            ((IMissedEventsObserver)entry).When(e => e.OnEventsMissed(Arg.Any<MissedEventsReason>())).Do(_ => throw new InvalidOperationException("boom"));
        }

        _ = Sut;

        var subscribing = Task.Run(() => Sut.Subscribe(entry), testContextAccessor.Current.CancellationToken);
        joining.Wait(testContextAccessor.Current.CancellationToken);
        // A read issued before the subscriber joined may answer after it; the loss comes to a read issued after.
        await ReadsAfterAsync(() => Volatile.Read(ref reads));
        Volatile.Write(ref lose, true);
        await PollAsync();
        await _invalidated.Task.WaitAsync(testContextAccessor.Current.CancellationToken);

        release.Set();
        (await subscribing).Dispose();

        ((IMissedEventsObserver)entry).Received(1).OnEventsMissed(MissedEventsReason.Lost);
    }

    public ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);
        _sut?.Dispose();
        _cancellationTokenSource?.Dispose();
        return ValueTask.CompletedTask;
    }

    public ValueTask InitializeAsync()
    {
        _fixture.Inject<TimeProvider>(_clock);
        _fixture.Customize<RedisStreamsTopic<ICacheEvent>>(c => c.FromFactory(new AutoFixture.Kernel.MethodInvoker(new AutoFixture.Kernel.GreedyConstructorQuery())));
        _database = _fixture.Freeze<IDatabase>();
        _database.PublishAsync(Arg.Any<RedisChannel>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .Returns(_ => NotifyPublish(() => Task.FromResult(1L)));

        // Reads go apart from the gap check, so these tests drive them through StreamReadGroupAsync.
        _database.Configure().ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs(Task.FromException<RedisResult>(new RedisCommandException("scripts are disabled")));
        _database.Configure().StreamInfo(Arg.Any<RedisKey>()).ReturnsForAnyArgs(default(StreamInfo));
        _database.Configure().StreamInfoAsync(Arg.Any<RedisKey>()).ReturnsForAnyArgs(Task.FromResult(default(StreamInfo)));
        _database.Configure().StreamGroupInfoAsync(Arg.Any<RedisKey>()).ReturnsForAnyArgs(Task.FromResult(Array.Empty<StreamGroupInfo>()));
        // No primary known: the doorbell waits for the XADD reply, as before the topology is read; the tests of the other path set one.
        _redis = _fixture.Freeze<IRedisConnector>();
        _redis.Database.Returns(_database);
        _redis.GetPrimaries().Returns([]);
        _subject = _fixture.Freeze<IEventSubject<ICacheEvent>>();
        _subject.When(x => x.Invalidate(Arg.Any<MissedEventsReason>())).Do(_ => _invalidated.TrySetResult());
        _observer = _fixture.Freeze<IObserver<ICacheEvent>>();
        _connectionState = _fixture.Freeze<IConnectionState>();
        _connectionState.IsConnected.Returns(info => _isConnected);
        _fixture.Inject<Func<IEventSubject<ICacheEvent>>>(() => _subject);
        _resiliencePipelineProvider = _fixture.Freeze<IResiliencePipelineProvider>();
        var noOpExecutor = new EmptyResiliencePipeline();
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Read).Returns(noOpExecutor);
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Write).Returns(noOpExecutor);
        _cancellationTokenSource = new CancellationTokenSource();
        _fixture.Inject(_cancellationTokenSource.Token);
        _redisStreamsTopicOptions = _fixture.Create<RedisStreamsTopicOptions>();
        _redisStreamsTopicOptions.NotifiedPollInterval = null;
        _redisStreamsTopicOptions.MinReadInterval = null;
        _redisStreamsTopicOptions.PollInterval = TimeSpan.FromHours(1);
        _redisStreamsTopicOptions.NotifyMinInterval = null;
        _fixture.Inject(_redisStreamsTopicOptions);
        _redisCacheOptions = _fixture.Create<RedisCacheOptions>();
        _fixture.Inject(_redisCacheOptions);
        _cacheOptions = _fixture.Create<CacheOptions>();
        _fixture.Inject(_cacheOptions);
        return ValueTask.CompletedTask;
    }

    /// <summary>The doorbell on the stream's own channel, which a script may publish to.</summary>
    [Fact]
    public async Task With_the_default_channel_the_entry_carries_its_doorbell_in_one_scripted_command()
    {
        ArrangeRingInAdd();
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(Scripted("1-0"));

        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), testContextAccessor.Current.CancellationToken)).Should().BeTrue();
        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        await _database.Received(2).ScriptEvaluateAsync(
            Arg.Is<string>(script => script.Contains("PUBLISH")),
            Arg.Any<RedisKey[]>(),
            Arg.Is<RedisValue[]>(values => values[2] == (RedisValue)(_cacheOptions.SourceUri ?? CacheOptions.MachineUri).ToString().ToLowerInvariant()),
            CommandFlags.DemandMaster);
        await _database.DidNotReceiveWithAnyArgs().PublishAsync(default, default, default);
        _database.ReceivedCalls().Count(call => call.GetMethodInfo().Name == nameof(IDatabase.StreamAddAsync)).Should().Be(0);
    }

    [Fact]
    public async Task An_entry_added_while_a_scripted_doorbell_is_in_flight_folds_into_one_doorbell_after_it()
    {
        ArrangeRingInAdd();
        var scripted = new TaskCompletionSource<RedisResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>()).Returns(scripted.Task);
        _database.StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .Returns("2-0");
        var token = testContextAccessor.Current.CancellationToken;

        var first = Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token);
        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();
        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();
        await _database.DidNotReceiveWithAnyArgs().PublishAsync(default, default, default);

        scripted.SetResult(Scripted("1-0"));
        (await first).Should().BeTrue();

        await DoorbellCallsSettledAsync(Doorbells, 1, token);
        Doorbells().Should().Be(1, "the two folded rings get one doorbell after the scripted one");
        await _database.Received(1).ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_refused_script_falls_back_to_the_xadd_and_a_doorbell_of_its_own_for_good()
    {
        ArrangeRingInAdd();
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'eval' command"));
        var token = testContextAccessor.Current.CancellationToken;

        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();
        await DoorbellCallsSettledAsync(Doorbells, 1, token);
        Doorbells().Should().Be(1);
        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();
        await DoorbellCallsSettledAsync(Doorbells, 2, token);
        Doorbells().Should().Be(2);

        await _database.Received(1).ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_script_that_adds_but_cannot_publish_keeps_its_one_entry_and_rings_with_a_doorbell_of_its_own()
    {
        // The XADD in the script stays when its PUBLISH is refused (scripts do not roll back), so the entry must not be added again.
        ArrangeRingInAdd();
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(Scripted("1-0", rung: false, error: "NOPERM No permissions to access a channel"));
        var token = testContextAccessor.Current.CancellationToken;

        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();
        await DoorbellCallsSettledAsync(Doorbells, 1, token);

        Doorbells().Should().Be(1);
        _database.ReceivedCalls().Count(call => call.GetMethodInfo().Name == nameof(IDatabase.StreamAddAsync)).Should().Be(0);
        Sut.RingInAdd.Should().BeFalse("a script that may not publish rings with a command of its own from now on");
    }

    [Fact]
    public async Task A_script_the_client_refuses_falls_back_to_the_xadd_and_a_doorbell_of_its_own()
    {
        // A command map that disables EVAL fails it in the client, before anything is sent.
        ArrangeRingInAdd();
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisCommandException("This operation has been disabled in the command-map and cannot be used: EVAL"));
        var token = testContextAccessor.Current.CancellationToken;

        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();
        await DoorbellCallsSettledAsync(Doorbells, 1, token);

        Doorbells().Should().Be(1);
        _database.ReceivedCalls().Count(call => call.GetMethodInfo().Name == nameof(IDatabase.StreamAddAsync)).Should().Be(1);
        Sut.RingInAdd.Should().BeFalse();
    }

    [Theory]
    [InlineData("BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.")]
    [InlineData("LOADING Redis is loading the dataset in memory")]
    [InlineData("ERR Error running script (call to f_1a2b): @user_script:3: @user_script: 3: -READONLY You can't write against a read only replica.")]
    public async Task A_script_that_fails_for_a_passing_reason_keeps_scripts_on_and_sends_no_doorbell(string error)
    {
        ArrangeRingInAdd();
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisServerException(RedisErrorKind.None, CommandFlags.None, error));
        var token = testContextAccessor.Current.CancellationToken;

        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeFalse();
        await DoorbellCallsSettledAsync(Doorbells, 0, token);

        Doorbells().Should().Be(0, "no entry was added, so there is nothing to ring for");
        Sut.RingInAdd.Should().BeTrue();
    }

    [Fact]
    public async Task Rings_folded_behind_a_scripted_doorbell_keep_their_retries_when_the_doorbell_after_it_fails()
    {
        ArrangeRingInAdd();
        var scripted = new TaskCompletionSource<RedisResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>()).Returns(scripted.Task);
        var calls = 0;
        _database.PublishAsync(default, default, default)
            .ReturnsForAnyArgs(_ => NotifyPublish(() => Interlocked.Increment(ref calls) == 1 ? Task.FromException<long>(new RedisException("down")) : Task.FromResult(1L)));
        var token = testContextAccessor.Current.CancellationToken;

        var first = Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token);
        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();
        scripted.SetResult(Scripted("1-0"));
        (await first).Should().BeTrue();

        await DoorbellCallsSettledAsync(() => Volatile.Read(ref calls), 2, token);
        Volatile.Read(ref calls).Should().Be(2, "the doorbell for the folded ring is retried once it fails");
    }

    [Fact]
    public async Task A_connection_that_prefixes_channels_rings_with_a_doorbell_of_its_own()
    {
        // The script's channel is an argument, which the channel prefix does not reach; the PUBLISH gets it, as the subscription does.
        ArrangeRingInAdd();
        _database.Multiplexer.Configuration.Returns("localhost:6379,channelPrefix=app:");
        var token = testContextAccessor.Current.CancellationToken;

        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();
        await DoorbellCallsSettledAsync(Doorbells, 1, token);

        await _database.DidNotReceiveWithAnyArgs().ScriptEvaluateAsync(default(string)!, default, default, default);
        _database.ReceivedCalls().Count(call => call.GetMethodInfo().Name == nameof(IDatabase.StreamAddAsync)).Should().Be(1);
        Doorbells().Should().Be(1);
    }

    [Fact]
    public async Task A_reconnect_to_a_multiplexer_without_a_channel_prefix_rings_in_the_add_again()
    {
        ArrangeRingInAdd();
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(Scripted("1-0"));
        _database.Multiplexer.Configuration.Returns("localhost:6379,channelPrefix=app:");
        var token = testContextAccessor.Current.CancellationToken;
        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();
        await DoorbellCallsSettledAsync(Doorbells, 1, token);
        Sut.RingInAdd.Should().BeFalse("the channel prefix turned the script off");

        _database.Multiplexer.Configuration.Returns("localhost:6379");
        _redis.OnReconnected += Raise.Event<EventHandler>(_redis, EventArgs.Empty);
        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();

        await _database.Received(1).ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_connection_that_prefixes_keys_rings_in_the_add_on_an_unprefixed_channel()
    {
        // The stream key gets the prefix; the channel argument does not, and neither does the subscription.
        ArrangeRingInAdd();
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(Scripted("1-0"));
        _database.Multiplexer.Configuration.Returns("localhost:6379");
        _redis.Database.Returns(_database.WithKeyPrefix("pfx:"));
        var token = testContextAccessor.Current.CancellationToken;

        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();

        var script = _database.ReceivedCalls().Single(call => call.GetMethodInfo().Name == nameof(IDatabase.ScriptEvaluateAsync)).GetArguments();
        ((RedisKey[])script[1]!)[0].ToString().Should().StartWith("pfx:", "the stream key is the connector's to prefix");
        ((RedisValue[])script[2]!)[1].ToString().Should().NotStartWith("pfx:", "the subscription carries no key prefix");
        Doorbells().Should().Be(0, "the script rang");
    }

    [Fact]
    public async Task A_connection_that_prefixes_keys_sends_its_own_doorbell_on_an_unprefixed_channel()
    {
        _redis.Database.Returns(_database.WithKeyPrefix("pfx:"));
        Sut.RingInAdd = false;
        var token = testContextAccessor.Current.CancellationToken;

        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();
        await DoorbellCallsSettledAsync(Doorbells, 1, token);

        var channel = (RedisChannel)_database.ReceivedCalls().Single(call => call.GetMethodInfo().Name == nameof(IDatabase.PublishAsync)).GetArguments()[0]!;
        channel.ToString().Should().NotStartWith("pfx:", "the subscription carries no key prefix, so a doorbell with one rings a channel nobody listens on");
    }

    [Fact]
    public async Task A_sharded_channel_keeps_the_xadd_and_a_doorbell_of_its_own()
    {
        ArrangeRingInAdd();
        _redisStreamsTopicOptions.NotifyShardedPubSub = true;
        _sut = null;
        var token = testContextAccessor.Current.CancellationToken;

        (await Sut.PublishAsync(_fixture.Create<ICacheEvent>(), token)).Should().BeTrue();
        await DoorbellCallsSettledAsync(Doorbells, 1, token);

        await _database.DidNotReceiveWithAnyArgs().ScriptEvaluateAsync(default(string)!, default, default, default);
        Doorbells().Should().Be(1);
    }

    private static RedisResult Scripted(string id, bool rung = true, string? error = null)
    {
        var rungFlag = RedisResult.Create((RedisValue)(rung ? 1 : 0));
        return RedisResult.Create(error is null
            ? [RedisResult.Create((RedisValue)id), rungFlag]
            : [RedisResult.Create((RedisValue)id), rungFlag, RedisResult.Create((RedisValue)error)]);
    }

    private Task<long> NotifyPublish(Func<Task<long>> publish)
    {
        try
        {
            return publish();
        }
        finally
        {
            _published.Writer.TryWrite(true);
        }
    }

    private async Task DoorbellCallsSettledAsync(Func<int> calls, int expected, CancellationToken token, bool settle = true)
    {
        for (; _doorbellsObserved < expected; _doorbellsObserved++)
        {
            if (calls() <= _doorbellsObserved && Sut.DoorbellSpacing > TimeSpan.Zero)
            {
                await _clock.WhenTimerAsync(() => _clock.HasTimerDueIn(Sut.DoorbellSpacing));
                _clock.Advance(Sut.DoorbellSpacing);
            }
            await _published.Reader.ReadAsync(token);
        }
        if (settle)
        {
            _clock.Advance(TimeSpan.FromMilliseconds(700));
        }
    }

    private int Doorbells() => _database.ReceivedCalls().Count(call => call.GetMethodInfo().Name == nameof(IDatabase.PublishAsync));

    /// <summary>Answers the XADD with an id and captures the fields it was given.</summary>
    private StrongBox<NameValueEntry[]?> ArrangeAddCapture()
    {
        var fields = new StrongBox<NameValueEntry[]?>();
        _database.StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Do<NameValueEntry[]>(f => fields.Value = f),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .Returns(Task.FromResult<RedisValue>("1-0"));
        return fields;
    }

    /// <summary>Waits for a read issued from now on: one issued before whatever the test does next may answer after it.</summary>
    private async Task ReadsAfterAsync(Func<int> reads)
    {
        var seen = reads();
        await PollAsync();
        await _clock.WhenTimerAsync(() => reads() > seen);
    }

    private async Task PollAsync()
    {
        await _clock.WhenTimerAsync(() => _clock.HasTimers);
        var timers = _clock.TimersCreated;
        _clock.Advance(StreamConstants.MaxErrorBackoff);
        await _clock.WaitForTimersAsync(timers + 1);
    }

    private void ArrangeRingInAdd()
    {
        ArrangeDoorbell();
        _redisStreamsTopicOptions.NotifyChannelStrategy = null;
        _redisStreamsTopicOptions.NotifyShardedPubSub = false;
        Primaries(ServerType.Cluster);
    }

    // The servers are made before GetPrimaries is called: configuring them in its Returns argument would steal the last call.
    private void Primaries(params ServerType[] types)
    {
        var servers = Array.ConvertAll(types, static type =>
        {
            var server = Substitute.For<IServer>();
            server.ServerType.Returns(type);
            return server;
        });
        _redis.GetPrimaries().Returns(servers);
    }

    /// <summary>The next XADD answers only when the returned source is completed.</summary>
    private TaskCompletionSource<RedisValue> ArrangeGatedAdd()
    {
        var added = new TaskCompletionSource<RedisValue>(TaskCreationOptions.RunContinuationsAsynchronously);
        _database.StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .Returns(added.Task);
        return added;
    }

    private void ArrangeDoorbell()
    {
        _redisStreamsTopicOptions.NotifyEnabled = true;
        // The fixture fills the options at random; the default spacing is the one under test unless a test sets its own.
        _redisStreamsTopicOptions.NotifyMinInterval = null;
        _redisStreamsTopicOptions.NotifySubscriberTimeout = TimeSpan.FromSeconds(60);
        _redisStreamsTopicOptions.NotifySubscriberDueTime = TimeSpan.FromSeconds(60);
        _sut = null;
        _database.StreamAddAsync(
                key: Arg.Any<RedisKey>(),
                streamPairs: Arg.Any<NameValueEntry[]>(),
                messageId: Arg.Any<RedisValue?>(),
                maxLength: Arg.Any<long?>(),
                useApproximateMaxLength: Arg.Any<bool>(),
                limit: Arg.Any<long?>(),
                trimMode: Arg.Any<StreamTrimMode>(),
                flags: Arg.Any<CommandFlags>())
            .Returns("1-0");
    }

    /// <summary>An observer with no place on the topic. <paramref name="compared"/> runs when the subject compares it with another observer, which it does as that one joins.</summary>
    private sealed class UnplacedObserver(Action<object?>? compared = null) : IObserver<ICacheEvent>, IMissedEventsObserver
    {
        private readonly TaskCompletionSource _told = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _losses;

        public int Events { get; private set; }

        public int Losses => Volatile.Read(ref _losses);

        /// <summary>Completes when the observer is told of missed events.</summary>
        public Task Told => _told.Task;

        public override bool Equals(object? obj)
        {
            compared?.Invoke(obj);
            return ReferenceEquals(this, obj);
        }

        public override int GetHashCode() => System.Runtime.CompilerServices.RuntimeHelpers.GetHashCode(this);

        public void OnEventsMissed(MissedEventsReason reason)
        {
            if (reason == MissedEventsReason.Lost)
            {
                Interlocked.Increment(ref _losses);
            }

            _told.TrySetResult();
        }

        public void OnNext(ICacheEvent value) => Events++;

        public void OnError(Exception error)
        {
        }

        public void OnCompleted()
        {
        }
    }

    private sealed class AttachedObserver(string key, Action? joining = null) : ITopicObserver<ICacheEvent>, IMissedEventsObserver
    {
        private readonly TaskCompletionSource _told = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private Action? _joining = joining;
        private int _losses;

        public string Key
        {
            get
            {
                Interlocked.Exchange(ref _joining, null)?.Invoke();
                return key;
            }
        }

        public int Events { get; private set; }

        public int Losses => Volatile.Read(ref _losses);

        /// <summary>Completes when the observer is told of missed events.</summary>
        public Task Told => _told.Task;

        public void OnEventsMissed(MissedEventsReason reason)
        {
            if (reason == MissedEventsReason.Lost)
            {
                Interlocked.Increment(ref _losses);
            }

            _told.TrySetResult();
        }

        public void OnNext(ICacheEvent value) => Events++;

        public void OnError(Exception error)
        {
        }

        public void OnCompleted()
        {
        }
    }
}
