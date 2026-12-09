using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Policies;
using UiPath.Caching.Redis;
using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Redis;

/// <summary>A replay writes the stamp of its note and only while the frame gate is open at the send.</summary>
public class WriteReplayGateTests
{
    internal const long Stamp = 1_800_000_000_123;
    private static readonly DateTimeOffset Start = new(2026, 12, 9, 10, 0, 0, TimeSpan.Zero);

    private readonly ManualTimeProvider _clock = new(Start);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_replay_sends_the_stamp_of_its_note_while_the_gate_is_open()
    {
        var gate = new Gate();
        var database = Database();
        var replay = (IReplayTier)Cache(database, gate);

        var answer = await replay.ReplaySetAsync("k", "v", Start.AddMinutes(5), policy: null, Stamp, Ct);

        answer.Should().Be(ReplayAnswer.Written);
        var sent = Sent(database);
        EntryFrame.TryReadWriteStamp(sent, out var stamp).Should().BeTrue();
        stamp.Should().Be(Stamp, "the note's stamp, not the clock of the replay");
        (sent[2] & 0x20).Should().Be(0x20);
    }

    [Fact]
    public async Task A_replay_whose_gate_closed_before_the_send_writes_no_flag_32_and_sends_nothing()
    {
        var gate = new Gate { OpenReads = 1 };
        var database = Database();
        var replay = (IReplayTier)Cache(database, gate);

        var answer = await replay.ReplaySetAsync("k", "v", Start.AddMinutes(5), policy: null, Stamp, Ct);

        answer.Should().Be(ReplayAnswer.Held, "the frame was built with the gate open, and the send found it closed");
        database.ReceivedCalls().Select(c => c.GetMethodInfo().Name).Should().NotContain(nameof(IDatabase.ScriptEvaluateAsync));
    }

    [Fact]
    public async Task A_removal_replay_sends_the_remove_operation_with_a_tombstone_that_carries_the_stamp_and_the_same_bytes_each_try()
    {
        var database = Database();
        var replay = (IReplayTier)Cache(database, new Gate());

        (await replay.ReplayRemoveAsync("k", Stamp, 0x1234, Ct)).Should().Be(ReplayAnswer.Written);
        (await replay.ReplayRemoveAsync("k", Stamp, 0x1234, Ct)).Should().Be(ReplayAnswer.Written);

        var sent = database.ReceivedCalls().Where(c => c.GetMethodInfo().Name == nameof(IDatabase.ScriptEvaluateAsync)).Select(c => (RedisValue[])c.GetArguments()[2]!).ToArray();
        sent.Should().HaveCount(2);
        sent[0][0].ToString().Should().Be("R");
        ((long)sent[0][1]).Should().Be(Stamp);
        ((long)sent[0][3]).Should().Be(30_000, "the tombstone lives for the grace");
        TombstoneValue.TryReadStamp(sent[0][4], out var stamp).Should().BeTrue();
        stamp.Should().Be(Stamp);
        ((byte[])sent[1][4]!).Should().Equal((byte[])sent[0][4]!);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_replay_keeps_reads_of_its_key_on_the_master_for_the_window(bool removal)
    {
        var database = Database();
        var cache = Cache(database, new Gate(), RedisReadFrom.Replica);
        var replay = (IReplayTier)cache;

        _ = removal
            ? await replay.ReplayRemoveAsync("k", Stamp, 0x1234, Ct)
            : await replay.ReplaySetAsync("k", "v", Start.AddMinutes(5), policy: null, Stamp, Ct);

        var keys = (RedisKey[])database.ReceivedCalls().Single(c => c.GetMethodInfo().Name == nameof(IDatabase.ScriptEvaluateAsync)).GetArguments()[1]!;
        cache.RecentTouches!.IsGuarded(keys[0]).Should().BeTrue("a replica may not have the write yet");
    }

    [Theory]
    [InlineData("", 25)]
    [InlineData("localhost:6379,asyncTimeout=2000", 28)]
    public void The_horizon_is_the_grace_less_the_command_timeout_of_the_connection(string configuration, int seconds)
    {
        var database = Database();
        database.Multiplexer.Configuration.Returns(configuration);
        var replay = (IReplayTier)Cache(database, new Gate());

        replay.Horizon.Should().Be(TimeSpan.FromSeconds(seconds));
    }

    private static byte[] Sent(IDatabase database)
    {
        var call = database.ReceivedCalls().Single(c => c.GetMethodInfo().Name == nameof(IDatabase.ScriptEvaluateAsync));
        return (byte[])((RedisValue[])call.GetArguments()[2]!)[4]!;
    }

    private static IDatabase Database()
    {
        var database = Substitute.For<IDatabase>();
        database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>()).Returns(Task.FromResult(RedisResult.Create(1L)));
        return database;
    }

    private RedisCache Cache(IDatabase database, IEntryFrameWrites gate, RedisReadFrom readFrom = RedisReadFrom.Master)
    {
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(database);
        connector.IsConnected.Returns(true);
        connector.Version.Returns(new Version(7, 4));
        var pipelines = Substitute.For<IResiliencePipelineProvider>();
        pipelines.Get(Arg.Any<string>()).Returns(EmptyResiliencePipeline.Instance);
        return new RedisCache(
            connector,
            new SystemJsonByteSerializerProxy(),
            pipelines,
            NullTelemetryProvider.Instance,
            new RedisCacheOptions { EntryMetadataEnabled = true, RemoveTombstone = TimeSpan.FromSeconds(30), WriteStamp = true, ReadScriptsEnabled = true, ReadFrom = readFrom },
            new CacheOptions { KeyNamespace = "test" },
            new DefaultCachePolicyFactory(null, null),
            _clock,
            NullLogger<RedisCache>.Instance)
        {
            FrameWrites = gate,
        };
    }

    private sealed class Gate : IEntryFrameWrites
    {
        private int _reads;

        /// <summary>How many reads of <see cref="Allowed"/> answer true before it closes; unlimited when zero.</summary>
        public int OpenReads { get; set; }

        public bool Configured => true;

        public bool Allowed => OpenReads == 0 || Interlocked.Increment(ref _reads) <= OpenReads;

        public long WriteStampNow() => WriteReplayGateTests.Stamp;
    }
}
