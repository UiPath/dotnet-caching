using System.Collections.Concurrent;
using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests.Broadcast;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class RedisStreamSubjectWriterIntegrationTests(RedisContainerFixture fixture)
{
    [Fact]
    public async Task Entries_of_a_read_whose_answer_was_lost_are_dispatched_and_acknowledged()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        RedisKey stream = $"it:pending:{Guid.NewGuid():N}";
        RedisValue group = "group";
        RedisValue consumer = "consumer";
        RedisValue field = "event";
        using var connector = NewConnector();
        await connector.ConnectAsync(TestContext.Current.CancellationToken);
        var db = connector.Database;
        using var stop = new CancellationTokenSource();

        try
        {
            await db.StreamCreateConsumerGroupAsync(stream, group, StreamPosition.NewMessages, createStream: true);
            await db.StreamAddAsync(stream, field, "first");
            await db.StreamAddAsync(stream, field, "second");
            var deleted = await db.StreamAddAsync(stream, field, "deleted");
            // A read whose answer never reached the client: Redis moved the group on and made the entries pending.
            (await db.StreamReadGroupAsync(stream, group, consumer, StreamConstants.UndeliveredMessages, 10)).Should().HaveCount(3);
            await db.StreamDeleteAsync(stream, [deleted]);

            var formatter = Substitute.For<IEventFormatterProxy<ICacheEvent>>();
            formatter.Decode(Arg.Any<ReadOnlyMemory<byte>>())
                .Returns(call => call.Arg<ReadOnlyMemory<byte>>().IsEmpty ? null : new TestCacheEvent { Valid = true, Source = new Uri("urn:other-source") });
            var connectionState = Substitute.For<IConnectionState>();
            connectionState.IsConnected.Returns(true);
            var channel = Channel.CreateUnbounded<ICacheEvent>();
            var pollInterval = TimeSpan.FromMilliseconds(50);
            var context = new RedisStreamContext(stream, field, consumer, group, new Uri("urn:this-source"), 10, pollInterval, false, false);

            var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
            using var waiter = new ObservedFetchWaiter(pollInterval, clock);
            using var sut = new RedisStreamSubjectWriter<ICacheEvent>(
                context,
                connectionState,
                connector,
                channel.Writer,
                formatter,
                NullLogger.Instance,
                NullTelemetryProvider.Instance,
                NullRedisProfiler.Instance,
                waiter,
                () => { },
                stop.Token,
                clock: clock);

            for (var i = 0; i < 2; i++)
            {
                await channel.Reader.ReadAsync(TestContext.Current.CancellationToken).AsTask().WaitAsync(TestContext.Current.CancellationToken);
            }

            await waiter.WaitForIdleAsync();

            (await db.StreamPendingAsync(stream, group)).PendingMessageCount.Should().Be(0, "the deleted entry is acknowledged too");
        }
        finally
        {
            await stop.CancelAsync();
            await db.KeyDeleteAsync(stream);
        }
    }

    [Fact]
    public async Task Reads_of_a_subscribed_writer_run_the_script_only_on_Redis_7_and_later()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);
        Assert.SkipUnless(fixture.ReportsCommandStats, "Counts EVAL calls from INFO commandstats, which this server does not report at once per node.");
        Assert.SkipUnless(fixture.ReportsCommandStats, "Counts EVAL calls from INFO commandstats, which this server does not report.");

        RedisKey stream = $"it:script:{Guid.NewGuid():N}";
        RedisValue group = "group";
        RedisValue field = "event";
        using var connector = NewConnector();
        await connector.ConnectAsync(TestContext.Current.CancellationToken);
        var db = connector.Database;
        await using var admin = await ConnectionMultiplexer.ConnectAsync($"{fixture.ConnectionString},allowAdmin=true");
        using var stop = new CancellationTokenSource();

        try
        {
            await db.StreamCreateConsumerGroupAsync(stream, group, StreamPosition.NewMessages, createStream: true);
            var formatter = Substitute.For<IEventFormatterProxy<ICacheEvent>>();
            formatter.Decode(Arg.Any<ReadOnlyMemory<byte>>())
                .Returns(call => call.Arg<ReadOnlyMemory<byte>>().IsEmpty ? null : new TestCacheEvent { Valid = true, Source = new Uri("urn:other-source") });
            var connectionState = Substitute.For<IConnectionState>();
            connectionState.IsConnected.Returns(true);
            var channel = Channel.CreateUnbounded<ICacheEvent>();
            var pollInterval = TimeSpan.FromMilliseconds(50);
            var context = new RedisStreamContext(stream, field, "consumer", group, new Uri("urn:this-source"), 10, pollInterval, false, false);

            var before = await EvalCallsAsync(admin);
            var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
            using var waiter = new ObservedFetchWaiter(pollInterval, clock);
            using var sut = new RedisStreamSubjectWriter<ICacheEvent>(
                context,
                connectionState,
                connector,
                channel.Writer,
                formatter,
                NullLogger.Instance,
                NullTelemetryProvider.Instance,
                NullRedisProfiler.Instance,
                waiter,
                () => { },
                stop.Token,
                clock: clock);
            sut.MarkSubscribed();

            for (var i = 0; i < 5; i++)
            {
                await waiter.WaitForIdleAsync();
                await db.StreamAddAsync(stream, field, $"entry-{i}");
                waiter.Signal();
                await channel.Reader.ReadAsync(TestContext.Current.CancellationToken).AsTask().WaitAsync(TestContext.Current.CancellationToken);
            }

            var scripts = await EvalCallsAsync(admin) - before;
            if (fixture.ServerVersion.Major < 7)
            {
                scripts.Should().Be(0, "the script's gap check has no data before Redis 7.0");
            }
            else
            {
                scripts.Should().BeGreaterThan(0);
            }
        }
        finally
        {
            await stop.CancelAsync();
            await db.KeyDeleteAsync(stream);
        }
    }

    [Fact]
    public async Task An_entry_the_topic_publishes_reads_back_with_the_payload_by_name_and_the_source_beside_it()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        using var connector = NewConnector();
        await connector.ConnectAsync(TestContext.Current.CancellationToken);
        var db = connector.Database;
        var cacheOptions = new CacheOptions { Enabled = true, KeyNamespace = $"it{Guid.NewGuid():N}"[..10], SourceUri = new Uri("urn:node") };
        var options = new RedisStreamsTopicOptions { Enabled = true };
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var stream = new PrefixStrategy(RedisKeyspaces.Streams, cacheOptions).GetRedisKey("orders");
        var connectionState = Substitute.For<IConnectionState>();
        connectionState.IsConnected.Returns(true);
        var formatter = new TestCacheEventFormatterProxy();
        using var stop = new CancellationTokenSource();

        try
        {
            using var topic = new RedisStreamsTopic<ICacheEvent>(
                "orders",
                connectionState,
                connector,
                () => new KeyedSubject<ICacheEvent>(NullLogger.Instance),
                formatter,
                new EmptyResiliencePipelineProvider(),
                options,
                cacheOptions,
                NullLogger<RedisStreamsTopic<ICacheEvent>>.Instance,
                NullTelemetryProvider.Instance,
                NullRedisProfiler.Instance,
                clock,
                stop.Token);
            var ev = new TestCacheEvent { Id = "e1", Type = "set", Source = new Uri("urn:node"), Data = new CacheEventData("order:1") };
            (await topic.PublishAsync(ev, TestContext.Current.CancellationToken)).Should().BeTrue();

            var entries = await db.StreamRangeAsync(stream);
            entries.Should().ContainSingle();
            var entry = entries[0];
            entry.Values.Select(v => v.Name.ToString()).Should().Equal([options.FieldName, "src"], "the payload first, under its configured name, then the source");
            entry["src"].ToString().Should().Be("urn:node");
            // What a 3.0 reader does with the entry: the payload by its field name, decoded; the client parses the field it does not know like any other.
            var decoded = formatter.Decode((ReadOnlyMemory<byte>)entry[options.FieldName]);
            decoded.Should().NotBeNull();
            decoded!.Id.Should().Be("e1");
            decoded.Key.Should().Be("order:1");
        }
        finally
        {
            await stop.CancelAsync();
            await db.KeyDeleteAsync(stream);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Own_entries_are_acknowledged_without_a_decode_and_the_others_dispatched(bool scripts)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);
        Assert.SkipWhen(scripts && fixture.ServerVersion.Major < 7, "The script read needs Redis 7.0.");

        RedisKey stream = $"it:own:{Guid.NewGuid():N}";
        RedisValue group = "group";
        RedisValue field = "event";
        using var connector = NewConnector();
        await connector.ConnectAsync(TestContext.Current.CancellationToken);
        var db = connector.Database;
        IRedisConnector redis = connector;
        if (!scripts)
        {
            // Reported below 7.0, the reader sends the check and the read apart instead of the script.
            var below7 = Substitute.For<IRedisConnector>();
            below7.Database.Returns(db);
            below7.Version.Returns(Version.Parse("6.2.0"));
            below7.IsConnected.Returns(true);
            redis = below7;
        }

        using var stop = new CancellationTokenSource();

        try
        {
            await db.StreamCreateConsumerGroupAsync(stream, group, StreamPosition.NewMessages, createStream: true);
            var decoded = new ConcurrentQueue<string>();
            var formatter = Substitute.For<IEventFormatterProxy<ICacheEvent>>();
            formatter.Decode(Arg.Any<ReadOnlyMemory<byte>>()).Returns(call =>
            {
                var text = Encoding.UTF8.GetString(call.Arg<ReadOnlyMemory<byte>>().Span);
                decoded.Enqueue(text);
                return new TestCacheEvent { Id = text, Valid = true, Source = new Uri(text == "own-old" ? "urn:this-source" : "urn:other-source") };
            });
            var connectionState = Substitute.For<IConnectionState>();
            connectionState.IsConnected.Returns(true);
            var channel = Channel.CreateUnbounded<ICacheEvent>();
            var pollInterval = TimeSpan.FromMilliseconds(50);
            var context = new RedisStreamContext(stream, field, "consumer", group, new Uri("urn:this-source"), 10, pollInterval, false, false);
            var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
            using var waiter = new ObservedFetchWaiter(pollInterval, clock);
            using var sut = new RedisStreamSubjectWriter<ICacheEvent>(
                context,
                connectionState,
                redis,
                channel.Writer,
                formatter,
                NullLogger.Instance,
                NullTelemetryProvider.Instance,
                NullRedisProfiler.Instance,
                waiter,
                () => { },
                stop.Token,
                clock: clock);
            sut.MarkSubscribed();

            await waiter.WaitForIdleAsync();
            await db.StreamAddAsync(stream, [new NameValueEntry(field, "own-new"), new NameValueEntry("src", "urn:this-source")]);
            await db.StreamAddAsync(stream, [new NameValueEntry(field, "theirs-new"), new NameValueEntry("src", "urn:other-source")]);
            await db.StreamAddAsync(stream, field, "own-old");
            var last = await db.StreamAddAsync(stream, field, "theirs-old");
            waiter.Signal();

            (await NextAsync(channel)).Id.Should().Be("theirs-new");
            (await NextAsync(channel)).Id.Should().Be("theirs-old");
            await waiter.WaitForIdleAsync();

            (await db.StreamPendingAsync(stream, group)).PendingMessageCount.Should().Be(0, "the own entries are acknowledged too");
            (await LastDeliveredAsync(db, stream, group)).Should().Be(last);
            decoded.Should().BeEquivalentTo(["theirs-new", "own-old", "theirs-old"], "an entry that names this node is dropped unread; one without the field is decoded to tell");
            channel.Reader.TryRead(out _).Should().BeFalse();
        }
        finally
        {
            await stop.CancelAsync();
            await db.KeyDeleteAsync(stream);
        }
    }

    [Fact]
    public async Task A_group_whose_create_reply_was_lost_on_a_missing_stream_reads_its_first_entry_without_a_loss()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.StreamsUsable, RedisContainerFixture.StreamsSkipReason);

        RedisKey stream = $"it:lost-create:{Guid.NewGuid():N}";
        RedisValue group = "group";
        RedisValue field = "event";
        using var connector = NewConnector();
        await connector.ConnectAsync(TestContext.Current.CancellationToken);
        var db = connector.Database;
        var lost = 0;
        var lostReply = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<T> LoseFirstReplyAsync<T>(Task<T> sent)
        {
            // A refusal, such as ENTRIESREAD before Redis 7.0, reaches the writer as it is; the first create the server runs loses its reply.
            var reply = await sent;
            if (Interlocked.Exchange(ref lost, 1) == 0)
            {
                lostReply.TrySetResult();
                throw new RedisTimeoutException(CommandFlags.None, "Timeout performing XGROUP", CommandStatus.Sent);
            }

            return reply;
        }

        var lossy = new InterceptingConnector(connector, after: (method, args, result) => method.Name switch
        {
            nameof(IDatabase.ExecuteAsync) when args[0] is "XGROUP" => LoseFirstReplyAsync((Task<RedisResult>)result!),
            nameof(IDatabase.StreamCreateConsumerGroupAsync) => LoseFirstReplyAsync((Task<bool>)result!),
            _ => result,
        });
        using var stop = new CancellationTokenSource();

        try
        {
            var formatter = Substitute.For<IEventFormatterProxy<ICacheEvent>>();
            formatter.Decode(Arg.Any<ReadOnlyMemory<byte>>())
                .Returns(call => call.Arg<ReadOnlyMemory<byte>>().IsEmpty ? null : new TestCacheEvent { Id = Encoding.UTF8.GetString(call.Arg<ReadOnlyMemory<byte>>().Span), Valid = true, Source = new Uri("urn:other-source") });
            var connectionState = Substitute.For<IConnectionState>();
            connectionState.IsConnected.Returns(true);
            var channel = Channel.CreateUnbounded<ICacheEvent>();
            var pollInterval = TimeSpan.FromMilliseconds(50);
            var context = new RedisStreamContext(stream, field, "consumer", group, new Uri("urn:this-source"), 10, pollInterval, false, false);
            var missed = 0;
            var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
            using var waiter = new ObservedFetchWaiter(pollInterval, clock);
            using var sut = new RedisStreamSubjectWriter<ICacheEvent>(
                context,
                connectionState,
                lossy,
                channel.Writer,
                formatter,
                NullLogger.Instance,
                NullTelemetryProvider.Instance,
                NullRedisProfiler.Instance,
                waiter,
                () => Interlocked.Increment(ref missed),
                stop.Token,
                clock: clock);
            sut.MarkSubscribed();

            // The first read finds no group and makes it on the missing stream; the server runs the create and its reply is lost.
            await lostReply.Task.WaitAsync(TestContext.Current.CancellationToken);
            // Rung, not awaited idle: the poll runs on a clock that never moves, so a wait already begun would never end on its own.
            await waiter.ReadAsync();
            await db.StreamAddAsync(stream, field, "first");
            waiter.Signal();

            (await NextAsync(channel)).Id.Should().Be("first", "the read finds the group the lost create made");
            await waiter.ReadAsync();

            Volatile.Read(ref missed).Should().Be(0, "the group is the one this node made on the empty stream, whose first entry Redis 6 cannot tell from a trim");
            (await db.StreamGroupInfoAsync(stream)).Should().ContainSingle().Which.Name.Should().Be((string?)group);
            (await db.StreamPendingAsync(stream, group)).PendingMessageCount.Should().Be(0);
        }
        finally
        {
            await stop.CancelAsync();
            await db.KeyDeleteAsync(stream);
        }
    }

    private static Task<ICacheEvent> NextAsync(Channel<ICacheEvent> channel) =>
        channel.Reader.ReadAsync(TestContext.Current.CancellationToken).AsTask().WaitAsync(TestContext.Current.CancellationToken);

    private static async Task<RedisValue> LastDeliveredAsync(IDatabase db, RedisKey stream, RedisValue group) =>
        Array.Find(await db.StreamGroupInfoAsync(stream), g => g.Name == group).LastDeliveredId;

    private static async Task<long> EvalCallsAsync(ConnectionMultiplexer admin)
    {
        return await RedisTestKeys.CommandCallsAsync(admin, "cmdstat_eval");
    }

    private RedisConnector NewConnector()
    {
        var options = Options.Create(new RedisConnectionOptions { ConnectionString = fixture.ConnectionString, EnableHangDetection = false });
        var optionsProvider = new RedisConfigurationOptionsProvider(NullLoggerFactory.Instance, options);
        var factory = new ConnectionMultiplexerFactory(options, NullRedisProfiler.Instance);
        return new RedisConnector(NullTelemetryProvider.Instance, optionsProvider, factory, options);
    }
}
