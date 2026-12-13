using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Redis;

/// <summary>What a write sends at each attempt of its pipeline: the TTL left to the call's deadline, the window of its frame, and nothing once that TTL is under 1 ms.</summary>
public class RedisWriteSendTests
{
    private const long Stamp = 1_800_000_000_123;
    private static readonly DateTimeOffset Start = new(2026, 12, 9, 10, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Life = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(10);
    private static readonly CachePolicy Windowed = new() { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = Window };

    private readonly ManualTimeProvider _clock = new(Start);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(0, 15)]
    [InlineData(2, 13)]
    public async Task A_replayed_windowed_set_sends_the_life_left_at_its_send_plus_the_window(int lateMinutes, int ttlMinutes)
    {
        var database = Database();
        var pipeline = new LatePipeline(_clock, TimeSpan.FromMinutes(lateMinutes), null);
        var replay = (IReplayTier)Cache(database, new Gate(), pipeline, stamps: true);

        var answer = await replay.ReplaySetAsync("k", "v", Start + Life, Windowed, Stamp, Ct);

        answer.Should().Be(ReplayAnswer.Written);
        var arguments = (RedisValue[])database.ReceivedCalls().Single(c => c.GetMethodInfo().Name == nameof(IDatabase.ScriptEvaluateAsync)).GetArguments()[2]!;
        ((long)arguments[3]).Should().Be((long)TimeSpan.FromMinutes(ttlMinutes).TotalMilliseconds, "the key lives for the life left at the send plus the stale window of its frame");
    }

    [Fact]
    public async Task A_plain_batch_with_a_value_that_cannot_be_serialized_never_runs_the_pipeline()
    {
        var pipeline = new LatePipeline(_clock, TimeSpan.Zero, null);
        var cache = Cache(Database(), new Gate(), pipeline, stamps: false, frames: false);

        await cache.SetAsync<Throws>([new("a", new Throws()), new("b", new Throws())], Life, policy: null, Ct);

        pipeline.Callbacks.Should().Be(0, "a value that cannot be serialized is no Redis failure");
    }

    [Fact]
    public async Task A_plain_batch_retried_once_sends_a_new_transaction_with_the_life_left_at_the_retry()
    {
        var database = Database();
        var transactions = new List<ITransaction>();
        database.CreateTransaction(Arg.Any<object?>()).Returns(_ =>
        {
            var transaction = Substitute.For<ITransaction>();
            transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(transactions.Count == 0 ? Task.FromException<bool>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "first attempt", null, CommandStatus.Sent)) : Task.FromResult(true));
            transactions.Add(transaction);
            return transaction;
        });
        var cache = Cache(database, new Gate(), new RetryOncePipeline(_clock, TimeSpan.FromMinutes(2)), stamps: false, frames: false);
        var counted = new Counted();

        var stored = await cache.SetAsync<Counted>([new("a", counted)], Life, policy: null, Ct);

        stored.Should().BeTrue();
        counted.Reads.Should().Be(1, "the value is serialized once, before the pipeline");
        transactions.Should().HaveCount(2, "a transaction runs once, so the retry builds its own");
        SentTtls(transactions[0]).Should().Equal(Life);
        SentTtls(transactions[1]).Should().Equal(Life - TimeSpan.FromMinutes(2));
    }

    [Fact]
    public async Task A_windowed_set_sent_after_its_life_with_the_gate_closed_sends_nothing()
    {
        var database = Database();
        var gate = new Gate();
        var cache = Cache(database, gate, new LatePipeline(_clock, TimeSpan.FromMinutes(6), gate), stamps: false);

        var stored = await cache.SetAsync("k", "v", Life, Windowed, Ct);

        stored.Should().BeFalse();
        StringSets(database).Should().BeEmpty("the life of the unwrapped value ran out before the send");
    }

    [Fact]
    public async Task A_write_whose_life_left_is_under_a_millisecond_sends_nothing()
    {
        var database = Database();
        var cache = Cache(database, new Gate(), new LatePipeline(_clock, Life - TimeSpan.FromTicks(TimeSpan.TicksPerMillisecond / 2), null), stamps: false, frames: false);

        (await cache.SetAsync("set", "v", Life, policy: null, Ct)).Should().BeFalse();
        (await cache.TryAddAsync("add", "v", Life, policy: null, Ct)).Should().BeFalse();
        (await cache.SetAsync<string>([new("batch", "v")], Life, policy: null, Ct)).Should().BeFalse();

        StringSets(database).Should().BeEmpty("the client would send a TTL of 0 ms, which Redis refuses");
        database.DidNotReceive().CreateTransaction(Arg.Any<object?>());
    }

    [Fact]
    public async Task A_plain_batch_whose_life_ran_out_still_removes_its_nulls()
    {
        var database = Database();
        var transaction = Substitute.For<ITransaction>();
        transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        database.CreateTransaction(Arg.Any<object?>()).Returns(transaction);
        var cache = Cache(database, new Gate(), new LatePipeline(_clock, Life + TimeSpan.FromMinutes(1), null), stamps: false, frames: false);

        var stored = await cache.SetAsync<string>([new("gone", null), new("late", "v")], Life, policy: null, Ct);

        stored.Should().BeFalse("the value was not set");
        await transaction.Received(1).KeyDeleteAsync(Arg.Any<RedisKey>(), CommandFlags.DemandMaster);
        SentTtls(transaction).Should().BeEmpty();
        await transaction.Received(1).ExecuteAsync(CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task A_framed_batch_retried_after_its_life_ran_out_still_removes_its_nulls()
    {
        var database = Database();
        var transactions = new List<ITransaction>();
        database.CreateTransaction(Arg.Any<object?>()).Returns(_ =>
        {
            var transaction = Substitute.For<ITransaction>();
            transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(transactions.Count == 0 ? Task.FromException<bool>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "first attempt", null, CommandStatus.Sent)) : Task.FromResult(true));
            transactions.Add(transaction);
            return transaction;
        });
        var cache = Cache(database, new Gate(), new RetryOncePipeline(_clock, Life + Window + TimeSpan.FromMinutes(1)), stamps: false);

        var stored = await cache.SetAsync<string>([new("a", null), new("b", "v")], Life, Windowed, Ct);

        stored.Should().BeFalse("the value was not set");
        transactions.Should().HaveCount(2, "the retry still sends the remove");
        await transactions[1].Received(1).KeyDeleteAsync(Arg.Any<RedisKey>(), CommandFlags.DemandMaster);
        SentTtls(transactions[1]).Should().BeEmpty();
        await transactions[1].Received(1).ExecuteAsync(CommandFlags.DemandMaster);
    }

    private static TimeSpan?[] SentTtls(ITransaction transaction) =>
        [.. transaction.ReceivedCalls().Where(static c => c.GetMethodInfo().Name == nameof(ITransaction.StringSetAsync)).Select(static c => (TimeSpan?)c.GetArguments()[2])];

    private static object?[][] StringSets(IDatabase database) =>
        [.. database.ReceivedCalls().Where(static c => c.GetMethodInfo().Name == nameof(IDatabase.StringSetAsync)).Select(static c => c.GetArguments())];

    private static IDatabase Database()
    {
        var database = Substitute.For<IDatabase>();
        database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>()).Returns(Task.FromResult(RedisResult.Create(1L)));
        database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);
        return database;
    }

    private RedisCache Cache(IDatabase database, IEntryFrameWrites gate, IResiliencePipeline pipeline, bool stamps, bool frames = true)
    {
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(database);
        connector.IsConnected.Returns(true);
        connector.Version.Returns(new Version(7, 4));
        var pipelines = Substitute.For<IResiliencePipelineProvider>();
        pipelines.Get(Arg.Any<string>()).Returns(pipeline);
        return new RedisCache(
            connector,
            new SystemJsonByteSerializerProxy(),
            pipelines,
            NullTelemetryProvider.Instance,
            new RedisCacheOptions { EntryMetadataEnabled = frames, RemoveTombstone = stamps ? TimeSpan.FromSeconds(30) : null, WriteStamp = stamps, ReadScriptsEnabled = true },
            new CacheOptions { KeyNamespace = "test" },
            new DefaultCachePolicyFactory(null, null),
            _clock,
            NullLogger<RedisCache>.Instance)
        {
            FrameWrites = gate,
        };
    }

    public sealed class Throws
    {
        private readonly string _reason = "not serializable";

        public string Name => throw new InvalidOperationException(_reason);
    }

    public sealed class Counted
    {
        public int Reads;

        public string Name
        {
            get
            {
                Reads++;
                return "x";
            }
        }
    }

    private sealed class Gate : IEntryFrameWrites
    {
        public bool Closed { get; set; }

        public bool Configured => true;

        public bool Allowed => !Closed;

        public long WriteStampNow() => Stamp;
    }

    /// <summary>Before its one callback it advances the clock, as a send held back by the pipeline, and may close the frame gate.</summary>
    private sealed class LatePipeline(ManualTimeProvider clock, TimeSpan delay, Gate? gate) : IResiliencePipeline
    {
        public int Callbacks { get; private set; }

        public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default)
        {
            Callbacks++;
            clock.Advance(delay);
            gate?.Closed = true;
            return callback(cancellationToken);
        }
    }

    /// <summary>Runs the callback again after a connection failure, <paramref name="delay"/> later, as one retry of the write pipeline.</summary>
    private sealed class RetryOncePipeline(ManualTimeProvider clock, TimeSpan delay) : IResiliencePipeline
    {
        public async ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default)
        {
            try
            {
                return await callback(cancellationToken).ConfigureAwait(false);
            }
            catch (RedisConnectionException)
            {
                clock.Advance(delay);
                return await callback(cancellationToken).ConfigureAwait(false);
            }
        }
    }
}
