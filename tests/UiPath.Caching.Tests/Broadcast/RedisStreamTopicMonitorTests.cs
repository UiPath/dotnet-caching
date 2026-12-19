using System.Net;
using System.Reflection;
using Microsoft.Extensions.Logging;
using NSubstitute.ExceptionExtensions;
using StackExchange.Redis;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Broadcast;
public class RedisStreamHealthMaintainerTests(ITestContextAccessor testContextAccessor) : IAsyncLifetime
{
    private const string StreamOne = "stream1";
    private const string StreamTwo = "stream2";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);
    private static readonly ManualTimeProvider Clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private readonly bool _successStreamDeleteConsumerGroup = true;
    private IRedisConnector _redisConnector = default!;
    private IDatabase _database = default!;
    private RecordingTelemetryProvider _telemetryProvider = default!;
    private RedisStreamsTopicOptions _streamOptions = default!;
    private RedisCacheOptions _redisCacheOptions = default!;
    private CacheOptions _cacheOptions = default!;
    private ILogger<RedisStreamHealthMaintainer> _logger = default!;
    private string _lastGeneratedId = default!;
    private StreamGroupInfo[] _streamGroupInfos = [];
    private StreamConsumerInfo[] _streamConsumerInfos = [];
    private bool _ownLock = true;
    private RedisValue _quarantineValue = RedisValue.Null;

    private RedisValue[] _streams = ["stream1", "stream2"];
    private IServer _primary = default!;
    private GaugeProbe? _gauges;
    private ITransaction _transaction = default!;
    private bool _transactionSuccess = true;

    private RedisStreamHealthMaintainer Sut { get => field ??= new RedisStreamHealthMaintainer(
        _redisConnector,
        (ICachingTelemetryProvider?)_gauges ?? _telemetryProvider,
        Options.Create(_streamOptions),
        Options.Create(_redisCacheOptions),
        Options.Create(_cacheOptions),
        _logger,
        Clock); set;
    }

    [Fact]
    public async Task Works_as_expected_when_locked()
    {
        _ownLock = false;
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        await _primary.DidNotReceive().ExecuteAsync(Arg.Any<int?>(), Arg.Any<string>(), Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>());
        _telemetryProvider.Metrics.Should().BeEmpty();
    }

    [Fact]
    public async Task A_server_that_refuses_Streams_is_left_alone()
    {
        Sut.Initialize();
        BroadcastCapability.For(_redisConnector).Refused(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR unknown command 'XGROUP'"));

        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.DidNotReceive().LockTakeAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan>(), Arg.Any<CommandFlags>());
        await _primary.DidNotReceive().ExecuteAsync(Arg.Any<int?>(), Arg.Any<string>(), Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Works_as_expected_when_no_lock()
    {
        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        await _primary.Received().ExecuteAsync(Arg.Any<int?>(), Arg.Any<string>(), Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>());
        _telemetryProvider.Metrics.Should().NotBeEmpty();
    }

    [Fact]
    public async Task StreamsWithNoConsumerGroups_and_new_message_are_not_deleted()
    {
        Sut.Initialize();
        _lastGeneratedId = $"{Clock.GetUtcNow().ToUnixTimeMilliseconds()}-0";
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        await _database.DidNotReceive().KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().StreamGroupInfoAsync(Arg.Any<RedisKey>(), CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task StreamsWithNoConsumerGroups_and_old_message_are_deleted()
    {
        Sut.Initialize();
        _lastGeneratedId = $"{Clock.GetUtcNow().Subtract(_streamOptions.MaintainerQuarantineInterval).Subtract(TimeSpan.FromMinutes(1)).ToUnixTimeMilliseconds()}-0";
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        await _database.Received().KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().StreamGroupInfoAsync(Arg.Any<RedisKey>(), CommandFlags.DemandMaster);
    }

    [Theory]
    [InlineData(false, "stream1", "tst:h:caching:meta:stream$stream1$")]
    [InlineData(true, "stream1", "tst:h:{caching:meta:stream$stream1$}")]
    [InlineData(false, "tst:st:{topicA}", "tst:h:caching:meta:stream$tst:st:%7BtopicA%7D$")]
    [InlineData(true, "tst:st:{topicA}", "tst:h:{caching:meta:stream$tst:st:%7BtopicA%7D$}")]
    [InlineData(true, "tst:st:{}topicA", "tst:h:{caching:meta:stream$tst:st:%7B%7DtopicA$}")]
    [InlineData(true, "tst:st:100%", "tst:h:{caching:meta:stream$tst:st:100%25$}")]
    public void Quarantine_key_is_rendered_as_one_whole_key(bool shardKeyEnabled, string stream, string expected)
    {
        // Composing a rendered prefix instead put every quarantine hash under one tag, and so on one slot.
        ShardKeyEnabled(shardKeyEnabled);

        Sut.Initialize();

        Sut.QuarantineKey(stream).ToString().Should().Be(expected);
    }

    [Theory]
    [InlineData("stream1", "stream2")]
    [InlineData("tst:st:{topicA}", "tst:st:{topicB}")]
    [InlineData("tst:st:%7BtopicA%7D", "tst:st:{topicA}")]
    [InlineData("tst:st:a%b", "tst:st:a%25b")]
    [InlineData("stream1", "stream1 ")]
    [InlineData("stream1", " stream1")]
    public void Quarantine_key_is_distinct_for_distinct_streams(string first, string second)
    {
        // CacheKey trims its name even under sensitive casing, so the composed key must not end in the
        // stream key itself or two streams differing only by surrounding whitespace would share one hash.
        Sut.Initialize();

        Sut.QuarantineKey(first).Should().NotBe(Sut.QuarantineKey(second));
    }

    [Fact]
    public async Task An_empty_stream_and_its_quarantine_hash_are_deleted_one_key_at_a_time()
    {
        // A multi-key delete would need both keys on one Redis Cluster slot, which the configured
        // IRedisKeyStrategy and any connection key prefix are free to prevent.
        _streams = ["stream1"];
        _lastGeneratedId = $"{Clock.GetUtcNow().Subtract(_streamOptions.MaintainerQuarantineInterval).Subtract(TimeSpan.FromMinutes(1)).ToUnixTimeMilliseconds()}-0";
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.DidNotReceive().KeyDeleteAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>());
        Received.InOrder(() =>
        {
            // The quarantine hash first: deleting the stream is what makes the pair undiscoverable by the
            // next SCAN, so a failure after that would strand the hash.
            _database.KeyDeleteAsync(Arg.Is<RedisKey>(k => k == Sut.QuarantineKey("stream1")), CommandFlags.DemandMaster);
            _database.KeyDeleteAsync(Arg.Is<RedisKey>(k => k == "stream1"), CommandFlags.DemandMaster);
        });
    }

    [Fact]
    public void Quarantine_key_survives_a_separator_that_is_itself_a_brace()
    {
        // Separator only has to be non-whitespace, so it can be '{' -- which puts braces in the marker, not
        // just in the stream key, and would reach EnsureTag from there.
        _cacheOptions.Separator = '{';
        ShardKeyEnabled(true);

        // Initialize composes the lock key the same way, so it has to survive the separator too.
        var initialize = () => Sut.Initialize();
        initialize.Should().NotThrow();

        var act = () => Sut.QuarantineKey("stream1");
        act.Should().NotThrow();
        Sut.QuarantineKey("stream1").Should().NotBe(Sut.QuarantineKey("stream2"));
    }

    [Fact]
    public async Task A_stream_key_whose_braces_form_no_tag_does_not_abort_the_pass()
    {
        // Under ShardKeyEnabled the composed name goes through EnsureTag, which refuses braces that form no
        // tag; escaping them keeps every stream maintainable instead of losing the whole pass to one of them.
        ShardKeyEnabled(true);
        _streams = ["tst:st:{}bad", "stream1"];
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.Received().KeyExistsAsync(Arg.Is<RedisKey>(k => k == "tst:st:{}bad"), CommandFlags.DemandMaster);
        await _database.Received().KeyExistsAsync(Arg.Is<RedisKey>(k => k == "stream1"), CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task Quarantine_Unknown_consumer_group()
    {
        var g1 = GenerateGroupInfo(Clock.GetUtcNow().Subtract(TimeSpan.FromMilliseconds(10)), 0);
        _streamGroupInfos = [g1];
        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        await _database.Received().HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<RedisValue>(), When.Always, CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task No_Quarantine_if_transaction_fails()
    {
        _transactionSuccess = false;
        var g1 = GenerateGroupInfo(Clock.GetUtcNow().Subtract(TimeSpan.FromMilliseconds(10)), 0);
        _streamGroupInfos = [g1];
        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        await _database.DidNotReceive().HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<RedisValue>(), When.Always, CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task Quarantine_timestamp_is_read_from_the_primary()
    {
        // Every write to this hash demands the primary. A replica that has not caught up reports a timestamp the
        // primary already deleted, and the group is then deleted without ever serving its quarantine.
        var g1 = GenerateGroupInfo(Clock.GetUtcNow().Subtract(TimeSpan.FromMilliseconds(10)), 0);
        _streamGroupInfos = [g1];
        _quarantineValue = Clock.GetUtcNow().Subtract(_streamOptions.MaintainerQuarantineInterval).Subtract(TimeSpan.FromMilliseconds(10)).ToString("O");

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.Received().HashGetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), CommandFlags.DemandMaster);
        await _database.DidNotReceive().HashGetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task Consumer_group_delete()
    {
        var g1 = GenerateGroupInfo(Clock.GetUtcNow().Subtract(TimeSpan.FromMilliseconds(10)), 0);
        _streamGroupInfos = [g1];
        _quarantineValue = Clock.GetUtcNow().Subtract(_streamOptions.MaintainerQuarantineInterval).Subtract(TimeSpan.FromMilliseconds(10)).ToString("O");
        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        await _database.Received().StreamDeleteConsumerGroupAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), CommandFlags.DemandMaster);
        await _database.Received().HashDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task Consumer_group_info()
    {
        var g1 = GenerateGroupInfo(Clock.GetUtcNow().Subtract(TimeSpan.FromMilliseconds(10)), 1);
        _streamGroupInfos = [g1];
        var c1 = GenerateConsumerInfo();
        _streamConsumerInfos = [c1];
        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        await _database.DidNotReceive().StreamDeleteConsumerGroupAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), CommandFlags.DemandMaster);
        await _database.Received().HashDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task Trim_stream()
    {
        var g1 = GenerateGroupInfo(Clock.GetUtcNow().Subtract(TimeSpan.FromMilliseconds(10)), 1);
        _streamGroupInfos = [g1];
        var c1 = GenerateConsumerInfo();
        _streamConsumerInfos = [c1];
        _redisConnector.Version.Returns(Version.Parse("7.0.0"));
        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        await _database.DidNotReceive().StreamDeleteConsumerGroupAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), CommandFlags.DemandMaster);
        await _database.Received().HashDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), CommandFlags.DemandMaster);
        await _database.Received().StreamTrimByMinIdAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<bool>(), Arg.Any<long?>(), Arg.Any<StreamTrimMode>(), CommandFlags.DemandMaster);
    }


    [Theory]
    [InlineData("ERR syntax error")]
    [InlineData("ERR unknown command 'XTRIM'")]
    [InlineData("NOPERM this user has no permissions to run the 'xtrim' command")]
    public async Task A_refused_trim_by_min_id_is_not_sent_again(string error)
    {
        PrepareTrim();
        _database.StreamTrimByMinIdAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<bool>(), Arg.Any<long?>(), Arg.Any<StreamTrimMode>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisServerException(RedisErrorKind.None, CommandFlags.None, error));

        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.Received(1).StreamTrimByMinIdAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<bool>(), Arg.Any<long?>(), Arg.Any<StreamTrimMode>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task An_unrelated_error_from_trim_by_min_id_does_not_latch()
    {
        PrepareTrim();
        _database.StreamTrimByMinIdAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<bool>(), Arg.Any<long?>(), Arg.Any<StreamTrimMode>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "LOADING Redis is loading the dataset in memory"));

        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.Received(2).StreamTrimByMinIdAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<bool>(), Arg.Any<long?>(), Arg.Any<StreamTrimMode>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task OnException()
    {
        _database.ClearReceivedCalls();
        _database.StreamInfoAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new Exception());

        Func<Task> act = async () => await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        await act.Should().NotThrowAsync();
    }

    [Fact]
    public async Task OnException_releases_held_lock_even_if_LockRelease_throws()
    {
        // Exercises the catch-inside-catch in CheckStreamsAsync: when stream processing fails AND
        // the subsequent LockReleaseAsync also throws, the maintainer must swallow both.
        _database.StreamInfoAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new Exception("processing failed"));
        _database.LockReleaseAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new Exception("release failed"));

        Sut.Initialize();
        Func<Task> act = async () => await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        await act.Should().NotThrowAsync("the inner LockRelease catch must swallow even when the outer catch is already firing");

        await _database.Received().LockReleaseAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Group_with_consumers_and_stale_LastDeliveredId_is_quarantined_when_not_already()
    {
        // Stale = last-delivered older than MaintainerTrimInterval (default 1h). Consumer count > 0 so it
        // routes into CheckStreamGroupWithConsumersAsync, then the stale branch — and with no quarantine
        // record the group is added to quarantine via HashSet.
        var stale = Clock.GetUtcNow().Subtract(_streamOptions.MaintainerTrimInterval).Subtract(TimeSpan.FromMinutes(5));
        var g1 = GenerateGroupInfo(stale, consumerCount: 1);
        _streamGroupInfos = [g1];
        _quarantineValue = RedisValue.Null;

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.Received().HashSetAsync(
            Arg.Any<RedisKey>(),
            Arg.Is<RedisValue>(v => v == g1.Name),
            Arg.Any<RedisValue>(),
            When.Always,
            CommandFlags.DemandMaster);
        await _database.DidNotReceive().StreamDeleteConsumerGroupAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Group_with_consumers_and_stale_LastDeliveredId_survives_a_quarantine_that_has_not_elapsed()
    {
        // A group recorded a moment ago has not served the wait; deleting on the record's presence collapsed it.
        var stale = Clock.GetUtcNow().Subtract(_streamOptions.MaintainerTrimInterval).Subtract(TimeSpan.FromMinutes(5));
        var g1 = GenerateGroupInfo(stale, consumerCount: 1);
        _streamGroupInfos = [g1];
        _quarantineValue = Clock.GetUtcNow().ToString("O");

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.DidNotReceive().StreamDeleteConsumerGroupAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Group_with_consumers_and_stale_LastDeliveredId_is_deleted_once_the_quarantine_has_elapsed()
    {
        var stale = Clock.GetUtcNow().Subtract(_streamOptions.MaintainerTrimInterval).Subtract(TimeSpan.FromMinutes(5));
        var g1 = GenerateGroupInfo(stale, consumerCount: 1);
        _streamGroupInfos = [g1];
        _quarantineValue = Clock.GetUtcNow().Subtract(_streamOptions.MaintainerQuarantineInterval).Subtract(TimeSpan.FromMinutes(1)).ToString("O");

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.Received().StreamDeleteConsumerGroupAsync(
            Arg.Any<RedisKey>(),
            Arg.Is<RedisValue>(v => v == g1.Name),
            CommandFlags.DemandMaster);
        await _database.Received().HashDeleteAsync(
            Arg.Any<RedisKey>(),
            Arg.Is<RedisValue>(v => v == g1.Name),
            CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task Group_with_consumers_caught_up_on_a_quiet_stream_is_not_quarantined()
    {
        var quiet = Clock.GetUtcNow().Subtract(_streamOptions.MaintainerTrimInterval).Subtract(TimeSpan.FromMinutes(5));
        var g1 = GenerateGroupInfo(quiet, consumerCount: 1);
        _streamGroupInfos = [g1];
        _lastGeneratedId = g1.LastDeliveredId!;
        _quarantineValue = RedisValue.Null;

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.DidNotReceive().HashSetAsync(
            Arg.Any<RedisKey>(),
            Arg.Is<RedisValue>(v => v == g1.Name),
            Arg.Any<RedisValue>(),
            Arg.Any<When>(),
            Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Group_with_consumers_caught_up_on_a_quiet_stream_leaves_quarantine_instead_of_being_deleted()
    {
        var quiet = Clock.GetUtcNow().Subtract(_streamOptions.MaintainerTrimInterval).Subtract(TimeSpan.FromMinutes(5));
        var g1 = GenerateGroupInfo(quiet, consumerCount: 1);
        _streamGroupInfos = [g1];
        _lastGeneratedId = g1.LastDeliveredId!;
        _quarantineValue = Clock.GetUtcNow().Subtract(_streamOptions.MaintainerQuarantineInterval).Subtract(TimeSpan.FromMinutes(1)).ToString("O");

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.DidNotReceive().StreamDeleteConsumerGroupAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
        await _database.Received().HashDeleteAsync(
            Arg.Any<RedisKey>(),
            Arg.Is<RedisValue>(v => v == g1.Name),
            CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task Group_with_consumers_behind_by_an_entry_of_the_same_millisecond_is_still_quarantined()
    {
        var stale = Clock.GetUtcNow().Subtract(_streamOptions.MaintainerTrimInterval).Subtract(TimeSpan.FromMinutes(5));
        var g1 = GenerateGroupInfo(stale, consumerCount: 1);
        _streamGroupInfos = [g1];
        _lastGeneratedId = $"{stale.ToUnixTimeMilliseconds()}-1";
        _quarantineValue = RedisValue.Null;

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.Received().HashSetAsync(
            Arg.Any<RedisKey>(),
            Arg.Is<RedisValue>(v => v == g1.Name),
            Arg.Any<RedisValue>(),
            When.Always,
            CommandFlags.DemandMaster);
    }

    [Theory]
    [InlineData("")]
    [InlineData("not-an-id")]
    public async Task Group_with_consumers_and_stale_LastDeliveredId_is_quarantined_when_the_stream_head_is_unreadable(string lastGeneratedId)
    {
        var stale = Clock.GetUtcNow().Subtract(_streamOptions.MaintainerTrimInterval).Subtract(TimeSpan.FromMinutes(5));
        var g1 = GenerateGroupInfo(stale, consumerCount: 1);
        _streamGroupInfos = [g1];
        _lastGeneratedId = lastGeneratedId;
        _quarantineValue = RedisValue.Null;

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.Received().HashSetAsync(
            Arg.Any<RedisKey>(),
            Arg.Is<RedisValue>(v => v == g1.Name),
            Arg.Any<RedisValue>(),
            When.Always,
            CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task Initialize_uses_MaintainerSearchPattern_when_configured()
    {
        // When MaintainerSearchPattern is set, Initialize must use it verbatim instead of deriving
        // a pattern from the RedisStreamKeyStrategy.
        _streamOptions.MaintainerSearchPattern = "explicit-pattern-*";

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _primary.Received().ExecuteAsync(
            Arg.Any<int?>(),
            "SCAN",
            Arg.Is<ICollection<object>>(args => args != null && args.Contains((object)"explicit-pattern-*")),
            Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Every_primary_is_scanned_so_streams_on_other_shards_are_discovered()
    {
        var firstPrimary = StubPrimaryHolding("shard1-stream");
        var secondPrimary = StubPrimaryHolding("shard2-stream");
        _redisConnector.GetPrimaries().Returns([firstPrimary, secondPrimary]);
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await firstPrimary.Received().ExecuteAsync(Arg.Any<int?>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>());
        await secondPrimary.Received().ExecuteAsync(Arg.Any<int?>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>());
        await _database.Received().StreamInfoAsync(Arg.Is<RedisKey>(key => key == "shard1-stream"), Arg.Any<CommandFlags>());
        await _database.Received().StreamInfoAsync(Arg.Is<RedisKey>(key => key == "shard2-stream"), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().ExecuteAsync("SCAN", Arg.Any<ICollection<object>?>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_primary_that_cannot_be_scanned_does_not_cost_the_other_primaries_their_maintenance()
    {
        var unreachable = StubUnreachablePrimary();
        var healthy = StubPrimaryHolding("shard2-stream");
        _redisConnector.GetPrimaries().Returns([unreachable, healthy]);
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.Received().StreamInfoAsync(Arg.Is<RedisKey>(key => key == "shard2-stream"), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task The_primaries_the_connector_reports_are_scanned_instead_of_its_multiplexer_servers()
    {
        var reported = StubPrimaryHolding("reported-stream");
        var unreported = StubPrimaryHolding("unreported-stream");
        unreported.IsConnected.Returns(true);
        _redisConnector.GetPrimaries().Returns([reported]);
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        multiplexer.GetServers().Returns([reported, unreported]);
        _database.Multiplexer.Returns(multiplexer);

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await reported.Received().ExecuteAsync(Arg.Any<int?>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>());
        await unreported.DidNotReceive().ExecuteAsync(Arg.Any<int?>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Every_primary_is_scanned_in_the_database_of_the_connector()
    {
        _database.Database.Returns(3);

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _primary.Received().ExecuteAsync(3, "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>());
        await _primary.DidNotReceive().ExecuteAsync(Arg.Is<int?>(db => db != 3), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_connector_without_GetPrimaries_scans_the_primaries_of_its_multiplexer()
    {
        var firstPrimary = StubPrimaryHolding("shard1-stream");
        var secondPrimary = StubPrimaryHolding("shard2-stream");
        var replica = StubPrimaryHolding("replica-stream");
        var disconnected = StubPrimaryHolding("disconnected-stream");
        firstPrimary.IsConnected.Returns(true);
        secondPrimary.IsConnected.Returns(true);
        replica.IsConnected.Returns(true);
        replica.IsReplica.Returns(true);
        _redisConnector.GetPrimaries().Returns([]);
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        multiplexer.GetServers().Returns([firstPrimary, replica, disconnected, secondPrimary]);
        _database.Multiplexer.Returns(multiplexer);
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.Received().StreamInfoAsync(Arg.Is<RedisKey>(key => key == "shard1-stream"), Arg.Any<CommandFlags>());
        await _database.Received().StreamInfoAsync(Arg.Is<RedisKey>(key => key == "shard2-stream"), Arg.Any<CommandFlags>());
        await replica.DidNotReceive().ExecuteAsync(Arg.Any<int?>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>());
        await disconnected.DidNotReceive().ExecuteAsync(Arg.Any<int?>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().ExecuteAsync("SCAN", Arg.Any<ICollection<object>?>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task No_primary_on_the_connector_or_its_multiplexer_falls_back_to_the_routed_database()
    {
        _redisConnector.GetPrimaries().Returns([]);
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        multiplexer.GetServers().Returns([]);
        _database.Multiplexer.Returns(multiplexer);

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.Received().ExecuteAsync("SCAN", Arg.Any<ICollection<object>?>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task The_routed_database_is_scanned_for_and_stripped_of_the_connector_prefix()
    {
        ConnectorPrefixIs("app:");
        _streams = ["app:stream1"];
        _redisConnector.GetPrimaries().Returns([]);
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        multiplexer.GetServers().Returns([]);
        _database.Multiplexer.Returns(multiplexer);
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.Received().ExecuteAsync(
            "SCAN",
            Arg.Is<ICollection<object>?>(args => args != null && args.ElementAt(2).ToString()!.StartsWith("app:", StringComparison.Ordinal)),
            Arg.Any<CommandFlags>());
        await _database.Received().StreamInfoAsync(Arg.Is<RedisKey>(key => key == "stream1"), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task An_explicit_MaintainerSearchPattern_is_not_given_the_connector_prefix()
    {
        ConnectorPrefixIs("app:");
        _streamOptions.MaintainerSearchPattern = "explicit-pattern-*";

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _primary.Received().ExecuteAsync(
            Arg.Any<int?>(),
            "SCAN",
            Arg.Is<ICollection<object>>(args => args != null && args.Contains((object)"explicit-pattern-*")),
            Arg.Any<CommandFlags>());
        await _primary.DidNotReceive().ExecuteAsync(
            Arg.Any<int?>(),
            "SCAN",
            Arg.Is<ICollection<object>>(args => args != null && args.Contains((object)"app:explicit-pattern-*")),
            Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task No_multiplexer_behind_the_database_falls_back_to_the_routed_database()
    {
        _redisConnector.GetPrimaries().Returns([]);
        _database.Multiplexer.Returns((IConnectionMultiplexer)null!);

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        await _database.Received().ExecuteAsync("SCAN", Arg.Any<ICollection<object>?>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task TrackStatistics_off_skips_stream_and_group_metrics()
    {
        _streamOptions.TrackStatistics = false;
        var g1 = GenerateGroupInfo(Clock.GetUtcNow().Subtract(TimeSpan.FromMilliseconds(10)), consumerCount: 1);
        _streamGroupInfos = [g1];
        _streamConsumerInfos = [GenerateConsumerInfo()];

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        _telemetryProvider.Metrics.Should().NotContain(m => m.Name == Metrics.StreamLength);
        _telemetryProvider.Metrics.Should().NotContain(m => m.Name == Metrics.StreamGroupPendingMessageCount);
    }

    [Fact]
    public async Task TrackStatistics_on_sends_stream_and_group_metrics()
    {
        var g1 = GenerateGroupInfo(Clock.GetUtcNow().Subtract(TimeSpan.FromMilliseconds(10)), consumerCount: 1);
        _streamGroupInfos = [g1];
        _streamConsumerInfos = [GenerateConsumerInfo()];
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        _telemetryProvider.Metrics.Should().Contain(m => m.Name == Metrics.StreamLength);
        _telemetryProvider.Metrics.Should().Contain(m => m.Name == Metrics.StreamGroupPendingMessageCount);
    }

    [Fact]
    public async Task A_failed_primary_scan_keeps_the_statistics_of_the_streams_already_reported()
    {
        var gauges = ObserveGauges();
        _streams = [StreamOne];
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        gauges.Read(Metrics.StreamLength).Should().NotBeNull();

        _primary.ExecuteAsync(Arg.Any<int?>(), Arg.Any<string>(), Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
            .Returns<Task<RedisResult>>(_ => throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "unreachable", null, CommandStatus.Unknown));
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        gauges.Registered(Metrics.StreamLength).Should().BeTrue();
        gauges.Read(Metrics.StreamLength).Should().NotBeNull();
    }

    [Fact]
    public async Task A_complete_scan_removes_the_statistics_of_a_stream_that_is_gone()
    {
        var gauges = await ReportTwoStreamsAsync();

        _streams = [StreamOne];
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        gauges.Registered(Metrics.StreamLength).Should().BeTrue();
        gauges.Registered(Metrics.StreamLength, stream: StreamTwo).Should().BeFalse();
    }

    [Fact]
    public async Task A_disconnected_primary_keeps_the_statistics_of_streams_the_scan_could_not_see()
    {
        var gauges = await ReportTwoStreamsAsync();
        var disconnected = Substitute.For<IServer>();
        disconnected.IsConnected.Returns(false);
        MultiplexerHolds(_primary, disconnected);

        _streams = [StreamOne];
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        gauges.Registered(Metrics.StreamLength, stream: StreamTwo).Should().BeTrue();
    }

    [Fact]
    public async Task A_deleted_group_loses_its_statistics()
    {
        var gauges = ObserveGauges();
        var group = ArrangeEmptyGroup();
        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        gauges.Read(Metrics.StreamGroupPendingMessageCount, group).Should().NotBeNull();

        _quarantineValue = ElapsedQuarantine();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        gauges.Registered(Metrics.StreamGroupPendingMessageCount, group).Should().BeFalse();
    }

    [Fact]
    public async Task A_group_is_dropped_from_the_statistics_before_its_quarantine_entry_is_deleted()
    {
        var gauges = ObserveGauges();
        var group = ArrangeEmptyGroup();
        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        _quarantineValue = ElapsedQuarantine();
        var deleteStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var deleteRelease = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        _database.HashDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>()).Returns(_ =>
        {
            deleteStarted.TrySetResult();
            return deleteRelease.Task;
        });

        var pass = Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        await deleteStarted.Task.WaitAsync(HangGuard, testContextAccessor.Current.CancellationToken);

        gauges.Registered(Metrics.StreamGroupPendingMessageCount, group).Should().BeFalse();
        deleteRelease.SetResult(true);
        await pass.WaitAsync(HangGuard, testContextAccessor.Current.CancellationToken);
    }

    [Fact]
    public async Task A_pass_that_holds_the_lock_lets_the_hold_renew_what_it_knows_before_it_reads_a_stream()
    {
        _streams = [StreamOne];
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        var hold = new OrderedHold();
        Sut.GroupHold = hold;

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        hold.Order.Should().StartWith("begin").And.ContainSingle(entry => entry == "begin");
    }

    [Fact]
    public async Task A_pass_renews_the_proof_of_its_hold_before_it_takes_its_lease_so_a_slow_probe_cannot_outlast_it()
    {
        _streams = [StreamOne];
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        var hold = new OrderedHold();
        _database.LockTakeAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan>(), Arg.Any<CommandFlags>())
            .Returns(_ =>
            {
                hold.Order.Add("lock");
                return true;
            });
        Sut.GroupHold = hold;

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        hold.Order.Should().Contain("lock");
        hold.Order.IndexOf("begin").Should().BeLessThan(hold.Order.IndexOf("lock"), "the lease starts after the probe, not before it");
    }
    [Fact]
    public async Task A_held_group_reports_no_consumer_aggregates()
    {
        var gauges = ObserveGauges();
        var g1 = GenerateGroupInfo(Clock.GetUtcNow().Subtract(TimeSpan.FromMilliseconds(10)), consumerCount: 1);
        _streamGroupInfos = [g1];
        _streamConsumerInfos = [GenerateConsumerInfo()];
        _streams = [StreamOne];
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        var hold = Substitute.For<IStreamGroupHold>();
        hold.Holds(Arg.Any<string>(), Arg.Any<string>()).Returns(true);
        Sut.GroupHold = hold;

        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        gauges.Read(Metrics.StreamGroupPendingMessageCount, g1.Name).Should().NotBeNull();
        gauges.Read(Metrics.StreamGroupConsumersMaxIdle, g1.Name).Should().BeNull();
        gauges.Read(Metrics.StreamGroupConsumersPending, g1.Name).Should().BeNull();
    }

    [Fact]
    public async Task A_pass_that_fails_after_taking_the_lock_ends_its_readings_before_releasing_it()
    {
        var gauges = ObserveGauges();
        _streams = [StreamOne];
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        double? readingAtRelease = -1;
        _database.LockReleaseAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>()).Returns(_ =>
        {
            readingAtRelease = gauges.Read(Metrics.StreamLength);
            return true;
        });
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns<Task<bool>>(_ => throw new InvalidOperationException("boom"));

        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);

        readingAtRelease.Should().BeNull();
    }

    public ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    public ValueTask InitializeAsync()
    {
        _redisConnector = _fixture.Freeze<IRedisConnector>();
        _database = _fixture.Freeze<IDatabase>();
        _redisConnector.Database.Returns(_database);

        // A real connector reports its primaries; the routed-database fallback has its own test.
        _primary = Substitute.For<IServer>();
        _primary.EndPoint.Returns(new DnsEndPoint("primary", 6379));
        _primary.ExecuteAsync(Arg.Any<int?>(), Arg.Is<string>(command => command == "SCAN"), Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
            .Returns(_ => RedisResult.Create([RedisResult.Create((RedisValue)0), RedisResult.Create(_streams)]));
        _redisConnector.GetPrimaries().Returns(_ => [_primary]);

        _telemetryProvider = new RecordingTelemetryProvider();
        _fixture.Inject<ICachingTelemetryProvider>(_telemetryProvider);
        _streamOptions = new RedisStreamsTopicOptions
        {
            TrackStatistics = true,
            MaintainerEnabled = true,
            MaintainerCheckInterval = TimeSpan.FromMilliseconds(100),
        };
        _redisCacheOptions = new RedisCacheOptions
        {
            Enabled = true,
        };
        _cacheOptions = new CacheOptions
        {
            Enabled = true,
            KeyNamespace = "tst",
        };
        _logger = _fixture.Freeze<ILogger<RedisStreamHealthMaintainer>>();
        _logger.IsEnabled(Arg.Any<LogLevel>()).Returns(true);
        _lastGeneratedId = $"{Clock.GetUtcNow().ToUnixTimeMilliseconds()}-0";

        _database.StreamInfoAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>())
            .Returns(c => GenerateStreamInfo(_streamGroupInfos.Length));

        _database.StreamGroupInfoAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>())
            .Returns(c => _streamGroupInfos);

        _database.LockTakeAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan>(), Arg.Any<CommandFlags>())
            .Returns(c => _ownLock);

        _database.ExecuteAsync(Arg.Is<string>(s => s == "SCAN"), Arg.Any<ICollection<object>?>(), Arg.Any<CommandFlags>())
            .Returns(c =>
            {
                var entry1 = RedisResult.Create((RedisValue)0);
                var entry2 = RedisResult.Create(_streams);
                return RedisResult.Create([entry1, entry2]);
            });

        _database.HashGetAsync(Arg.Is<RedisKey>(k => k.ToString().Contains("stream", StringComparison.OrdinalIgnoreCase)), Arg.Any<RedisValue>(), CommandFlags.DemandMaster)
            .Returns(c => _quarantineValue);

        _database.StreamDeleteConsumerGroupAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .Returns(c => _successStreamDeleteConsumerGroup);

        _database.StreamConsumerInfoAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .Returns(c => _streamConsumerInfos);

        _transaction = _fixture.Freeze<ITransaction>();
        _transaction.ExecuteAsync().Returns(c => _transactionSuccess);
        return ValueTask.CompletedTask;
    }

    private static IServer StubPrimaryHolding(RedisValue streamKey)
    {
        var primary = Substitute.For<IServer>();
        primary.EndPoint.Returns(new DnsEndPoint(streamKey.ToString(), 6379));
        primary.ExecuteAsync(Arg.Any<int?>(), Arg.Is<string>(command => command == "SCAN"), Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
            .Returns(_ => RedisResult.Create([RedisResult.Create((RedisValue)0), RedisResult.Create([streamKey])]));
        return primary;
    }

    private static IServer StubUnreachablePrimary()
    {
        var primary = Substitute.For<IServer>();
        primary.EndPoint.Returns(new DnsEndPoint("unreachable", 6379));
        primary.ExecuteAsync(Arg.Any<int?>(), Arg.Any<string>(), Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
            .Returns<Task<RedisResult>>(_ => throw new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "unreachable", null, CommandStatus.Unknown));
        return primary;
    }

#pragma warning disable CS0618 // Deprecated but still honored, and the key shape it selects is what these tests cover.
    private void PrepareTrim()
    {
        _streamGroupInfos = [GenerateGroupInfo(Clock.GetUtcNow().Subtract(TimeSpan.FromMilliseconds(10)), 1)];
        _streamConsumerInfos = [GenerateConsumerInfo()];
        _redisConnector.Version.Returns(Version.Parse("7.2.4"));
        Sut.Initialize();
    }

    private void ShardKeyEnabled(bool enabled) => _cacheOptions.ShardKeyEnabled = enabled;
#pragma warning restore CS0618

    // The probe the maintainer sends behind a database it cannot read the prefix from.
    private void ConnectorPrefixIs(string prefix) =>
        _database.ExecuteAsync("ECHO", Arg.Any<ICollection<object>?>(), Arg.Any<CommandFlags>())
            .Returns(RedisResult.Create((RedisValue)(prefix + ConnectorKeyPrefix.ProbeMarker)));

    private GaugeProbe ObserveGauges() => _gauges = new GaugeProbe();

    private string ArrangeEmptyGroup()
    {
        var g1 = GenerateGroupInfo(Clock.GetUtcNow().Subtract(TimeSpan.FromMilliseconds(10)), consumerCount: 0);
        _streamGroupInfos = [g1];
        _streams = [StreamOne];
        _quarantineValue = RedisValue.Null;
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        return g1.Name;
    }

    private void MultiplexerHolds(params IServer[] servers)
    {
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        multiplexer.GetServers().Returns(servers);
        _database.Multiplexer.Returns(multiplexer);
    }

    private RedisValue ElapsedQuarantine() => Clock.GetUtcNow().Subtract(_streamOptions.MaintainerQuarantineInterval).Subtract(TimeSpan.FromMilliseconds(10)).ToString("O");

    private async Task<GaugeProbe> ReportTwoStreamsAsync()
    {
        var gauges = ObserveGauges();
        _streams = [StreamOne, StreamTwo];
        _primary.IsConnected.Returns(true);
        MultiplexerHolds(_primary);
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        Sut.Initialize();
        await Sut.CheckStreamsAsync(testContextAccessor.Current.CancellationToken);
        gauges.Registered(Metrics.StreamLength, stream: StreamTwo).Should().BeTrue();
        return gauges;
    }

    private StreamInfo GenerateStreamInfo(int? groupsCount = null)
    {
        // StreamInfo's internal ctor keeps its leading params (length, radixTreeKeys, radixTreeNodes,
        // groups, firstEntry, lastEntry, lastGeneratedId) stable but grows a trailing tail across
        // StackExchange.Redis versions. Fill by the actual ctor's parameter list and set only the
        // fields the maintainer reads, so version bumps that append params don't break this fixture.
        var ctor = typeof(StreamInfo).GetConstructors(BindingFlags.Instance | BindingFlags.NonPublic).Single();
        var parameters = ctor.GetParameters();
        var args = new object?[parameters.Length];
        for (var i = 0; i < parameters.Length; i++)
        {
            args[i] = parameters[i].ParameterType.IsValueType ? Activator.CreateInstance(parameters[i].ParameterType) : null;
        }

        args[0] = _fixture.Create<int>();
        args[1] = _fixture.Create<int>();
        args[2] = _fixture.Create<int>();
        args[3] = groupsCount ?? _fixture.Create<int>();
        args[4] = _fixture.Create<StreamEntry>();
        args[5] = _fixture.Create<StreamEntry>();
        args[6] = (RedisValue)_lastGeneratedId;

        return (StreamInfo)ctor.Invoke(args);
    }

    private StreamGroupInfo GenerateGroupInfo(DateTimeOffset lastGenerated, int? consumerCount = null)
    {
        // string name, int consumerCount, int pendingMessageCount, string? lastDeliveredId, long? entriesRead, long? lag)
        object?[] args = [
               (object?)_fixture.Create<string>(),
           (object?) consumerCount ?? _fixture.Create<int>(),
           (object?)_fixture.Create<int>(),
           (object?)$"{lastGenerated.ToUnixTimeMilliseconds()}-0",
           (object?)_fixture.Create<long?>(),
           (object?)_fixture.Create<long?>(),
        ];
        return (StreamGroupInfo)Activator.CreateInstance(typeof(StreamGroupInfo), BindingFlags.Instance | BindingFlags.NonPublic, null, args, null)!;
    }

    private StreamConsumerInfo GenerateConsumerInfo()
    {
        // string name, int pendingMessageCount, long idleTimeInMilliseconds
        object?[] args = [
               (object?)_fixture.Create<string>(),
           (object?)_fixture.Create<int>(),
           (object?)_fixture.Create<long>(),
        ];
        return (StreamConsumerInfo)Activator.CreateInstance(typeof(StreamConsumerInfo), BindingFlags.Instance | BindingFlags.NonPublic, null, args, null)!;
    }

    private sealed class GaugeProbe : ICachingTelemetryProvider, IObservableTelemetryProvider
    {
        private readonly Dictionary<string, Func<double?>> _readers = [];

        public double? Read(string name, string? group = null, string stream = StreamOne) => _readers.TryGetValue(Key(name, group, stream), out var read) ? read() : null;

        public bool Registered(string name, string? group = null, string stream = StreamOne) => _readers.ContainsKey(Key(name, group, stream));

        public IDisposable RegisterObservableGauge(string name, Func<double?> read, TelemetryTags<string> tags = default)
        {
            var key = Key(name, tags.FirstOrDefault(tag => tag.Key == "group").Value, tags.First(tag => tag.Key == "stream").Value);
            _readers[key] = read;
            return new Removal(() => _readers.Remove(key));
        }

        public IDisposable RegisterObservableCounter(string name, Func<long?> read, TelemetryTags<string> tags = default) => new Removal(static () => { });

        public void TrackMetric(string name, double value, TelemetryTags<string> properties = default)
        {
        }

        public void TrackException(Exception ex, TelemetryTags<string> properties = default, TelemetryTags<double> metrics = default)
        {
        }

        public void TrackEvent(string eventName, TelemetryTags<string> properties = default, TelemetryTags<double> metrics = default)
        {
        }

        public void TrackDependency(string type, string target, string name, string data, DateTimeOffset startTime, TimeSpan duration, string resultCode, bool success, TelemetryTags<string> properties = default, TelemetryTags<double> metrics = default)
        {
        }

        private static string Key(string name, string? group, string stream) => $"{stream}|{name}|{group}";

        private sealed class Removal(Action remove) : IDisposable
        {
            public void Dispose() => remove();
        }
    }

    private sealed class OrderedHold : IStreamGroupHold
    {
        public List<string> Order { get; } = [];

        public bool Holds(string stream, string group) => false;

        public bool HoldsStream(string stream)
        {
            Order.Add("holds");
            return false;
        }

        public ValueTask BeginPassAsync(CancellationToken cancellationToken)
        {
            Order.Add("begin");
            return ValueTask.CompletedTask;
        }
    }}
