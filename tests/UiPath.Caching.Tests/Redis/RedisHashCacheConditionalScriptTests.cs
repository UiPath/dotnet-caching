using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Policies;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

// The conditional hash commands of the Redis hash cache against a stubbed database: what each reply, failure and argument turns into, and that a call sends at most one attempt that may have run.
[Collection(WriterPoolCollection.Name)]
public class RedisHashCacheConditionalScriptTests(ITestContextAccessor testContextAccessor)
{
    private static readonly Dictionary<string, string?> Fields = new() { ["F"] = "0" };
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(30);

    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private readonly IDatabase _database = Substitute.For<IDatabase>();

    private CancellationToken Token => testContextAccessor.Current.CancellationToken;

    [Fact]
    public async Task A_reply_of_one_is_committed_and_a_reply_of_zero_is_failed_for_both_commands()
    {
        var sut = Create();
        Reply(1);

        (await Merge(sut, new HashCacheEntryOptions())).Should().Be(StoreOutcome.Committed);
        (await Remove(sut)).Should().Be(StoreOutcome.Committed);

        Reply(0);
        (await Merge(sut, new HashCacheEntryOptions())).Should().Be(StoreOutcome.Failed);
        (await Remove(sut)).Should().Be(StoreOutcome.Failed);
    }

    [Fact]
    public async Task The_public_methods_map_the_outcomes_to_results()
    {
        var sut = Create();
        Reply(1);
        (await sut.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields, new HashCacheEntryOptions(), null, Token)).Should().Be(ConditionalWriteResult.Applied);
        (await sut.RemoveIfFieldEqualsAsync<string>("k", "T", "1", null, Token)).Should().Be(ConditionalWriteResult.Applied);
        Reply(0);
        (await sut.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields, new HashCacheEntryOptions(), null, Token)).Should().Be(ConditionalWriteResult.ConditionNotMet);

        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>()).Returns(Task.FromException<RedisResult>(new TimeoutException("lost")));
        (await sut.RemoveIfFieldEqualsAsync<string>("k", "T", "1", null, Token)).Should().Be(ConditionalWriteResult.Unknown);

        var disconnected = Create(connected: false);
        (await disconnected.SetFieldsIfFieldEqualsAsync<string>("k", "T", "1", Fields, new HashCacheEntryOptions(), null, Token)).Should().Be(ConditionalWriteResult.Unavailable);
    }

    [Fact]
    public async Task The_life_is_sent_as_milliseconds_or_a_deadline_keep_persist_or_over_by_what_the_options_name()
    {
        var sut = Create();
        var sent = new List<string>();
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .Returns(call =>
            {
                sent.Add((string)((RedisValue[])call.Args()[2])[2]!);
                return Task.FromResult(RedisResult.Create((RedisValue)1L));
            });

        await Merge(sut, new HashCacheEntryOptions());
        await Merge(sut, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromSeconds(30)));
        await Merge(sut, new HashCacheEntryOptions(TimeToLive: TimeSpan.MaxValue));
        await Merge(sut, new HashCacheEntryOptions(ExpireTime: DateTimeOffset.MaxValue));
        await Merge(sut, new HashCacheEntryOptions(ExpireTime: _time.GetUtcNow().AddMinutes(1)));
        await Merge(sut, new HashCacheEntryOptions(ExpireTime: _time.GetUtcNow().AddMinutes(-1)));

        sent.Should().Equal("-1", "30000", "-2", "-2", "@60000", "0");
    }

    [Fact]
    public async Task A_deadline_is_sent_as_the_instant_it_names_so_the_server_judges_it_and_not_as_a_span_counted_here()
    {
        var sut = Create();
        var sent = new List<string>();
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .Returns(call =>
            {
                sent.Add((string)((RedisValue[])call.Args()[2])[2]!);
                return Task.FromResult(RedisResult.Create((RedisValue)1L));
            });
        var deadline = new DateTimeOffset(2030, 1, 1, 0, 0, 0, 500, TimeSpan.Zero);

        await Merge(sut, new HashCacheEntryOptions(ExpireTime: deadline));
        _time.Advance(TimeSpan.FromDays(365 * 61));
        await Merge(sut, new HashCacheEntryOptions(ExpireTime: deadline));

        sent.Should().Equal($"@{deadline.ToUnixTimeMilliseconds()}", "0");
    }

    [Fact]
    public async Task Overlapping_attempts_of_a_pipeline_send_the_command_once()
    {
        // Both attempts read the clock for the deadline just before they claim the send, and neither goes on until the other has read it, so a check that is not one atomic step lets both through.
        var clock = new RendezvousClock(_time);
        var sut = Create(new Overlapping(clock), clock: clock);
        var release = new TaskCompletionSource<RedisResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>()).Returns(release.Task);

        var merge = Merge(sut, new HashCacheEntryOptions(ExpireTime: _time.GetUtcNow().AddMinutes(1))).AsTask();
        await clock.BothArrivedAsync().WaitAsync(Wait, Token);
        release.SetResult(RedisResult.Create((RedisValue)1L));

        (await merge.WaitAsync(Wait, Token)).Should().Be(StoreOutcome.Committed);
        await _database.Received(1).ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_call_that_cannot_be_sent_is_not_sent_whether_the_cache_is_disconnected_or_the_token_is_cancelled()
    {
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        var sut = Create();
        var disconnected = Create(connected: false);
        Reply(1);

        (await Merge(disconnected, new HashCacheEntryOptions())).Should().Be(StoreOutcome.NotSent);
        (await Remove(disconnected)).Should().Be(StoreOutcome.NotSent);
        (await Merge(sut, new HashCacheEntryOptions(), cancelled.Token)).Should().Be(StoreOutcome.NotSent);
        (await Remove(sut, cancelled.Token)).Should().Be(StoreOutcome.NotSent);

        await _database.DidNotReceive().ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_call_with_an_argument_the_cache_refuses_is_not_sent_when_the_migration_path_calls_it_and_throws_when_a_caller_does()
    {
        var sut = Create();
        Reply(1);
        var migration = (IMigrationHashCache)sut;

        (await migration.WriteIfAsync<string>("k", "T", "1", Fields, new HashCacheEntryOptions(TimeToLive: TimeSpan.Zero), null, Token)).Should().Be(StoreOutcome.NotSent);
        (await migration.WriteIfAsync<string>("k", string.Empty, "1", Fields, new HashCacheEntryOptions(), null, Token)).Should().Be(StoreOutcome.NotSent);
        (await migration.DeleteIfAsync<string>("k", string.Empty, "1", null, Token)).Should().Be(StoreOutcome.NotSent);

        var merge = async () => await sut.SetFieldsIfFieldEqualsAsync<string>("k", string.Empty, "1", Fields, new HashCacheEntryOptions(), null, Token);
        var removal = async () => await sut.RemoveIfFieldEqualsAsync<string>("k", string.Empty, "1", null, Token);
        await merge.Should().ThrowAsync<ArgumentException>();
        await removal.Should().ThrowAsync<ArgumentException>();
        await _database.DidNotReceive().ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_failure_that_may_have_run_is_unknown_and_is_not_sent_again_by_a_pipeline_that_retries(bool merge)
    {
        var pipeline = new Retrying();
        var sut = Create(pipeline);
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>()).Returns(Task.FromException<RedisResult>(new TimeoutException("the answer was lost")));

        var outcome = merge ? await Merge(sut, new HashCacheEntryOptions()) : await Remove(sut);

        outcome.Should().Be(StoreOutcome.Unknown);
        pipeline.Failures.Should().BeGreaterThan(0, "the failure of the attempt that may have run reaches the pipeline, so its breaker counts it");
        await _database.Received(1).ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task An_answered_condition_that_did_not_hold_is_not_sent_again_by_a_pipeline_that_retries_on_false()
    {
        var sut = Create(new Retrying());
        Reply(0);

        (await Merge(sut, new HashCacheEntryOptions())).Should().Be(StoreOutcome.Failed);

        await _database.Received(1).ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_script_the_server_refused_to_run_is_sent_again_and_commits()
    {
        var sut = Create(new Retrying());
        var calls = 0;
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .Returns(_ => ++calls == 1
                ? Task.FromException<RedisResult>(new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "No connection is active/available to service this operation: EVAL", null, CommandStatus.WaitingToBeSent))
                : Task.FromResult(RedisResult.Create((RedisValue)1L)));

        (await Remove(sut)).Should().Be(StoreOutcome.Committed);

        calls.Should().Be(2);
    }

    [Fact]
    public async Task A_command_that_throws_when_it_starts_and_a_failure_that_is_not_a_redis_one_end_the_call_as_unknown()
    {
        var sut = Create();
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>()).Returns<Task<RedisResult>>(_ => throw new TimeoutException("thrown while starting"));
        (await Remove(sut)).Should().Be(StoreOutcome.Unknown);

        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>()).Returns<Task<RedisResult>>(_ => throw new InvalidOperationException("not a redis failure"));
        (await Merge(sut, new HashCacheEntryOptions())).Should().Be(StoreOutcome.Unknown);
    }

    // A guard is encoded as a field is read: a legacy name that a write refuses is a guard, and a name that nothing may read is not.
    [Fact]
    public void A_guard_is_encoded_with_the_checks_of_a_read_and_not_those_of_a_write()
    {
        var sut = Create();
        var codec = (IByteHashCodecCache)sut;

        var guard = codec.EncodeGuard("_revision_", "5", null);
        var write = () => codec.EncodeFields(new Dictionary<string, string?> { ["_revision_"] = "5" }, null, null);
        var unreadable = () => codec.EncodeGuard(string.Empty, "5", null);

        guard.Key.Should().Be("_revision_");
        guard.Value.Should().NotBeEmpty();
        write.Should().Throw<ArgumentException>();
        unreadable.Should().Throw<ArgumentException>();
    }

    private ValueTask<StoreOutcome> Merge(RedisHashCache sut, HashCacheEntryOptions options, CancellationToken? token = null) =>
        ((IMigrationHashCache)sut).WriteIfAsync<string>("k", "T", "1", Fields, options, null, token ?? Token);

    private ValueTask<StoreOutcome> Remove(RedisHashCache sut, CancellationToken? token = null) =>
        ((IMigrationHashCache)sut).DeleteIfAsync<string>("k", "T", "1", null, token ?? Token);

    private void Reply(long value) =>
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>()).Returns(Task.FromResult(RedisResult.Create((RedisValue)value)));

    private RedisHashCache Create(IResiliencePipeline? write = null, bool connected = true, TimeProvider? clock = null)
    {
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(_database);
        connector.Version.Returns(new Version(6, 0));
        connector.IsConnected.Returns(connected);
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(0);
        var pipelines = Substitute.For<IResiliencePipelineProvider>();
        pipelines.Get(ResiliencePipelineNames.Read).Returns(EmptyResiliencePipeline.Instance);
        pipelines.Get(ResiliencePipelineNames.Write).Returns(write ?? EmptyResiliencePipeline.Instance);
        var strategy = Substitute.For<IRedisKeyStrategy>();
        strategy.GetRedisKey(Arg.Any<CacheKey>()).Returns(call => (RedisKey)$"test:hash:{call.Arg<CacheKey>()}");
        var strategies = Substitute.For<IRedisKeyStrategyFactory>();
        strategies.Create(Arg.Any<CacheOptions>(), Arg.Any<Type>()).Returns(strategy);
        var options = new RedisCacheOptions { RedisKeyStrategyFactory = strategies, ReadScriptsEnabled = false };
        return new RedisHashCache(
            connector,
            new SystemJsonByteSerializerProxy(),
            pipelines,
            new RecordingTelemetryProvider(),
            options,
            new CacheOptions { KeyNamespace = "test", ConnectionMonitorEnabled = true },
            new DefaultCachePolicyFactory(null, null),
            clock ?? _time,
            NullLogger<RedisHashCache>.Instance);
    }

    // A clock whose first two reads, once armed, wait for each other: the two attempts of an overlapping pipeline meet there.
    private sealed class RendezvousClock(TimeProvider inner) : TimeProvider
    {
        private readonly Barrier _barrier = new(2);
        private readonly TaskCompletionSource _arrived = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _armed;
        private int _reads;

        public override long TimestampFrequency => inner.TimestampFrequency;

        public void Arm() => Volatile.Write(ref _armed, 1);

        public Task BothArrivedAsync() => _arrived.Task;

        public override long GetTimestamp() => inner.GetTimestamp();

        public override DateTimeOffset GetUtcNow()
        {
            if (Volatile.Read(ref _armed) == 1 && Interlocked.Increment(ref _reads) <= 2)
            {
                if (!_barrier.SignalAndWait(TimeSpan.FromSeconds(10)))
                {
                    var timeout = new TimeoutException("The second attempt never reached the clock.");
                    _arrived.TrySetException(timeout);
                    throw timeout;
                }

                _arrived.TrySetResult();
            }

            return inner.GetUtcNow();
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) => inner.CreateTimer(callback, state, dueTime, period);
    }

    // A resilience pipeline that starts two attempts at once on two threads, as a hedging policy does, and answers with the first that commits.
    private sealed class Overlapping(RendezvousClock clock) : IResiliencePipeline
    {
        public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default) =>
            RunAsync(callback, defaultValue);

        public ValueTask<TResult> ExecuteAsync<TResult, TState>(Func<TState, CancellationToken, ValueTask<TResult>> callback, TState state, TResult defaultValue, CancellationToken cancellationToken = default) =>
            RunAsync(token => callback(state, token), defaultValue);

        private async ValueTask<TResult> RunAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue)
        {
            clock.Arm();
            var first = Task.Run(() => callback(CancellationToken.None).AsTask());
            var second = Task.Run(() => callback(CancellationToken.None).AsTask());
            var results = await Task.WhenAll(first, second);
            var answered = results.Where(result => !EqualityComparer<TResult>.Default.Equals(result, defaultValue)).ToList();
            return answered.Count > 0 ? answered[0] : defaultValue;
        }
    }

    // A resilience pipeline that runs the command again after a failure or a false result, up to three times, as a retry policy does.
    private sealed class Retrying : IResiliencePipeline
    {
        public int Failures { get; private set; }

        public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default) =>
            RunAsync(callback, defaultValue, cancellationToken);

        public ValueTask<TResult> ExecuteAsync<TResult, TState>(Func<TState, CancellationToken, ValueTask<TResult>> callback, TState state, TResult defaultValue, CancellationToken cancellationToken = default) =>
            RunAsync(token => callback(state, token), defaultValue, cancellationToken);

        private async ValueTask<TResult> RunAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken)
        {
            var result = defaultValue;
            for (var attempt = 0; attempt < 3; attempt++)
            {
                try
                {
                    result = await callback(cancellationToken);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    Failures++;
                    continue;
                }

                if (!EqualityComparer<TResult>.Default.Equals(result, defaultValue))
                {
                    return result;
                }
            }

            return result;
        }
    }
}
