using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

/// <summary>A batch fill answers for each key on its own: a command that failed fails only its key.</summary>
public class RedisCacheFillManyTests(ITestContextAccessor testContextAccessor) : IAsyncLifetime
{
    private static readonly RedisResult NoReply = RedisResult.Create(RedisValue.Null);
    private static readonly CachePolicy Windowed = new() { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = TimeSpan.FromMinutes(10) };

    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private readonly DateTimeOffset _now = DateTimeOffset.UnixEpoch;
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly IBatch _batch = Substitute.For<IBatch>();
    private readonly ITransaction _transaction = Substitute.For<ITransaction>();
    private readonly RedisCacheOptions _options = new();
    private RedisKey _redisFirst;
    private RedisKey _redisSecond;
    private IDatabase _database = default!;
    private CachePolicy? _policy;
    private RedisCache? _sut;

    private RedisCache Sut => _sut ??= _policy is null ? _fixture.Create<RedisCache>() : FramedSut();

    [Fact]
    public async Task A_command_that_failed_leaves_the_other_keys_of_its_slot_their_outcomes()
    {
        Sets(_redisFirst, Task.FromResult(true));
        Sets(_redisSecond, Task.FromException<bool>(new RedisException("down")));

        var results = await FillAsync();

        results[0].Outcome.Should().Be(FillOutcome.Added, "its command won, whatever became of the other key's");
        results[1].Outcome.Should().Be(FillOutcome.Failed);
    }

    [Fact]
    public async Task A_winner_that_cannot_be_read_fails_only_its_key()
    {
        Sets(_redisFirst, Task.FromResult(true));
        Sets(_redisSecond, Task.FromResult(false));
        _transaction.StringGetAsync(_redisSecond, Arg.Any<CommandFlags>()).Returns(Task.FromException<RedisValue>(new RedisException("down")));

        var results = await FillAsync();

        results[0].Outcome.Should().Be(FillOutcome.Added);
        results[1].Outcome.Should().Be(FillOutcome.Failed);
    }

    [Fact]
    public async Task A_key_that_lost_its_command_adopts_the_stored_value_while_another_key_of_its_slot_failed()
    {
        Sets(_redisFirst, Task.FromException<bool>(new RedisException("down")));
        Sets(_redisSecond, Task.FromResult(false));
        _transaction.StringGetAsync(_redisSecond, Arg.Any<CommandFlags>()).Returns(Task.FromResult<RedisValue>("\"stored\""u8.ToArray()));

        var results = await FillAsync();

        results[0].Outcome.Should().Be(FillOutcome.Failed);
        results[1].Outcome.Should().Be(FillOutcome.Existed);
        results[1].Existing.Should().Be("stored");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_batch_none_of_whose_commands_was_sent_is_sent_again(bool scripts)
    {
        UseScripts(scripts);
        UseBuiltInPipeline();
        SetsInTurn(NotSent(), NotSent());

        var results = await FillAsync();

        results.Should().OnlyContain(r => r.Outcome == FillOutcome.Added, "the second attempt was answered");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_batch_with_a_command_that_may_have_run_is_not_sent_again(bool scripts)
    {
        UseScripts(scripts);
        UseBuiltInPipeline();
        SetsInTurn(NotSent(), new RedisTimeoutException(CommandFlags.None, "client timeout", CommandStatus.Sent));

        var results = await FillAsync();

        results.Should().OnlyContain(r => r.Outcome == FillOutcome.Failed, "a second attempt would find the value the first one stored");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Batches_whose_every_command_fails_open_the_circuit(bool scripts)
    {
        UseScripts(scripts);
        UseBuiltInPipeline(new ResilienceOptions { ExceptionsAllowedBeforeBreaking = 2 });
        var unanswered = new RedisTimeoutException(CommandFlags.None, "client timeout", CommandStatus.Sent);
        SetsInTurn(unanswered, unanswered, unanswered, unanswered);
        await FillAsync();
        await FillAsync();

        var results = await FillAsync();

        results.Should().OnlyContain(r => r.Outcome == FillOutcome.Failed, "the circuit is open, so nothing was sent");
    }

    [Fact]
    public async Task A_batch_with_default_options_is_one_set_nx_per_key_and_sends_no_script_or_transaction()
    {
        _options.ReadScriptsEnabled = new RedisCacheOptions().ReadScriptsEnabled;
        Sets(_redisFirst, Task.FromResult(true));
        Sets(_redisSecond, Task.FromResult(true));

        var results = await FillAsync();

        results.Should().OnlyContain(r => r.Outcome == FillOutcome.Added);
        _batch.Received(1).Execute();
        ReceivedOneSetNxPerKey();
        await _database.DidNotReceiveWithAnyArgs().ScriptEvaluateAsync(default(string)!, default, default, default);
        _database.DidNotReceiveWithAnyArgs().CreateTransaction(default);
    }

    [Fact]
    public async Task A_batch_over_two_cluster_slots_with_default_options_is_one_set_nx_per_key_and_sends_no_script()
    {
        _options.ReadScriptsEnabled = new RedisCacheOptions().ReadScriptsEnabled;
        _database.Multiplexer.GetHashSlot(Arg.Is<RedisKey>(key => key.ToString().EndsWith("second"))).Returns(8);
        Sets(_redisFirst, Task.FromResult(true));
        Sets(_redisSecond, Task.FromResult(true));

        var results = await FillAsync();

        results.Should().OnlyContain(r => r.Outcome == FillOutcome.Added);
        _batch.Received(2).Execute();
        ReceivedOneSetNxPerKey();
        await _database.DidNotReceiveWithAnyArgs().ScriptEvaluateAsync(default(string)!, default, default, default);
    }

    [Fact]
    public async Task A_batch_under_a_fail_safe_window_is_one_script_per_key_and_sends_no_set_nx()
    {
        UseScripts(true);
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>()).Returns(Task.FromResult(NoReply));

        var results = await FillAsync();

        results.Should().OnlyContain(r => r.Outcome == FillOutcome.Added);
        await _database.Received(2).ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster);
        _ = _batch.DidNotReceiveWithAnyArgs().StringSetAsync(default, default, (TimeSpan?)null, default, default);
    }

    [Fact]
    public async Task A_batch_with_less_than_a_millisecond_left_sends_nothing()
    {
        var results = await Sut.TryFillManyAsync<string>([new("first", "a"), new("second", "b")], _now.AddTicks(TimeSpan.TicksPerMillisecond / 2), policy: null, testContextAccessor.Current.CancellationToken);

        results.Should().OnlyContain(r => r.Outcome == FillOutcome.Failed);
        _ = _batch.DidNotReceiveWithAnyArgs().StringSetAsync(default, default, (TimeSpan?)null, default, default);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_fill_of_one_absent_key_is_one_set_nx_and_sends_no_script_or_transaction(bool tombstones, bool inBatch)
    {
        _options.ReadScriptsEnabled = new RedisCacheOptions().ReadScriptsEnabled;
        _options.RemoveTombstone = tombstones ? TimeSpan.FromSeconds(30) : null;
        Sets(_redisFirst, Task.FromResult(true));
        _database.StringSetAsync(_redisFirst, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.NotExists, CommandFlags.DemandMaster).Returns(true);

        var result = await FillOneAsync(inBatch);

        result.Outcome.Should().Be(FillOutcome.Added);
        _ = (inBatch ? _batch : (IDatabaseAsync)_database).Received(1).StringSetAsync(_redisFirst, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.NotExists, CommandFlags.DemandMaster);
        await _database.DidNotReceiveWithAnyArgs().ScriptEvaluateAsync(default(string)!, default, default, default);
        _database.DidNotReceiveWithAnyArgs().CreateTransaction(default);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_fill_of_one_key_under_a_fail_safe_window_is_one_script_and_sends_no_set_nx(bool inBatch)
    {
        UseScripts(true);
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>()).Returns(Task.FromResult(NoReply));

        var result = await FillOneAsync(inBatch);

        result.Outcome.Should().Be(FillOutcome.Added);
        await _database.Received(1).ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster);
        _database.DidNotReceiveWithAnyArgs().CreateBatch(default);
        await _database.DidNotReceiveWithAnyArgs().StringSetAsync(default, default, (TimeSpan?)null, default, default);
        _database.DidNotReceiveWithAnyArgs().CreateTransaction(default);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_fill_of_one_key_that_lost_its_set_nx_adopts_the_stored_value(bool inBatch)
    {
        _options.ReadScriptsEnabled = new RedisCacheOptions().ReadScriptsEnabled;
        Sets(_redisFirst, Task.FromResult(false));
        _database.StringSetAsync(_redisFirst, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.NotExists, CommandFlags.DemandMaster).Returns(false);
        _transaction.StringGetAsync(_redisFirst, Arg.Any<CommandFlags>()).Returns(Task.FromResult<RedisValue>("\"stored\""u8.ToArray()));

        var result = await FillOneAsync(inBatch);

        result.Outcome.Should().Be(FillOutcome.Existed);
        result.Existing.Should().Be("stored");
        await _database.DidNotReceiveWithAnyArgs().ScriptEvaluateAsync(default(string)!, default, default, default);
    }

    [Fact]
    public async Task A_first_fill_script_the_server_replies_to_with_an_error_falls_back_to_set_nx_for_good()
    {
        UseScripts(true);
        ScriptThrows(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR unsupported by this proxy"));
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.NotExists, CommandFlags.DemandMaster).Returns(true);

        var first = await Sut.TryFillAsync<string>("first", "a", _now.AddMinutes(5), _policy, testContextAccessor.Current.CancellationToken);
        var second = await Sut.TryFillAsync<string>("second", "b", _now.AddMinutes(5), _policy, testContextAccessor.Current.CancellationToken);

        first.Outcome.Should().Be(FillOutcome.Added);
        second.Outcome.Should().Be(FillOutcome.Added);
        await _database.Received(1).ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>());
        await _database.Received(2).StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.NotExists, CommandFlags.DemandMaster);
    }

    [Theory]
    [InlineData("timeout")]
    [InlineData("connection")]
    [InlineData("disposed")]
    [InlineData("LOADING Redis is loading the dataset in memory")]
    [InlineData("BUSY Redis is busy running a script. You can only call SCRIPT KILL or SHUTDOWN NOSAVE.")]
    [InlineData("MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.")]
    [InlineData("TRYAGAIN Multiple keys request during rehashing of slot")]
    [InlineData("CLUSTERDOWN The cluster is down")]
    public async Task A_first_fill_script_that_gets_no_reply_or_a_transient_one_keeps_fill_scripts_on(string failure)
    {
        UseScripts(true);
        Exception error = failure switch
        {
            "timeout" => new RedisTimeoutException(CommandFlags.None, "timed out", CommandStatus.Sent),
            "connection" => new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost"),
            "disposed" => new ObjectDisposedException("multiplexer"),
            _ => new RedisServerException(RedisErrorKind.None, CommandFlags.None, failure),
        };
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromException<RedisResult>(error), Task.FromResult(NoReply));

        var first = await Sut.TryFillAsync<string>("first", "a", _now.AddMinutes(5), _policy, testContextAccessor.Current.CancellationToken);
        var second = await Sut.TryFillAsync<string>("second", "b", _now.AddMinutes(5), _policy, testContextAccessor.Current.CancellationToken);

        first.Outcome.Should().Be(FillOutcome.Failed);
        second.Outcome.Should().Be(FillOutcome.Added);
        await _database.Received(2).ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceiveWithAnyArgs().StringSetAsync(default, default, (TimeSpan?)null, default, default);
    }

    [Fact]
    public async Task A_fill_script_that_fails_after_one_succeeded_does_not_fall_back_to_set_nx()
    {
        UseScripts(true);
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(NoReply), Task.FromException<RedisResult>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "down")));

        var first = await Sut.TryFillAsync<string>("first", "a", _now.AddMinutes(5), _policy, testContextAccessor.Current.CancellationToken);
        var second = await Sut.TryFillAsync<string>("second", "b", _now.AddMinutes(5), _policy, testContextAccessor.Current.CancellationToken);

        first.Outcome.Should().Be(FillOutcome.Added);
        second.Outcome.Should().Be(FillOutcome.Failed);
        await _database.DidNotReceiveWithAnyArgs().StringSetAsync(default, default, (TimeSpan?)null, default, default);
    }

    public ValueTask InitializeAsync()
    {
        const string prefix = "test";
        CacheKey first = "first";
        CacheKey second = "second";
        _redisFirst = string.Join(':', prefix, RedisKeyspaces.String, first.Name).ToLowerInvariant();
        _redisSecond = string.Join(':', prefix, RedisKeyspaces.String, second.Name).ToLowerInvariant();
        var clock = _fixture.Freeze<ISystemClock>();
        _fixture.Inject<TimeProvider>(new SystemClockTimeProvider(clock));
        clock.UtcNow.Returns(_ => _now);
        var pipelines = _fixture.Freeze<IResiliencePipelineProvider>();
        var noOpExecutor = new EmptyResiliencePipeline();
        pipelines.Get(ResiliencePipelineNames.Read).Returns(noOpExecutor);
        pipelines.Get(ResiliencePipelineNames.Write).Returns(noOpExecutor);
        var cacheKeyStrategy = _fixture.Create<ICacheKeyStrategy>();
        cacheKeyStrategy.GetCacheKey<string>(first.Name).Returns(first);
        cacheKeyStrategy.GetCacheKey<string>(second.Name).Returns(second);
        var redisKeyStrategyFactory = _fixture.Create<IRedisKeyStrategyFactory>();
        var redisKeyStrategy = _fixture.Create<IRedisKeyStrategy>();
        redisKeyStrategy.GetRedisKey(first).Returns(_redisFirst);
        redisKeyStrategy.GetRedisKey(second).Returns(_redisSecond);
        redisKeyStrategyFactory.Create(Arg.Any<CacheOptions>(), Arg.Any<Type>()).Returns(redisKeyStrategy);
        var options = _options;
        options.CacheKeyStrategy = cacheKeyStrategy;
        options.RedisKeyStrategyFactory = redisKeyStrategyFactory;
        options.ReadScriptsEnabled = false;

        _database = _fixture.Freeze<IDatabase>();
        _database.CreateBatch(Arg.Any<object>()).Returns(_batch);
        _database.CreateTransaction(Arg.Any<object>()).Returns(_transaction);
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _transaction.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(Task.FromResult<TimeSpan?>(TimeSpan.FromMinutes(1)));
        _fixture.Inject<ISerializerProxy<byte[]>>(new SystemJsonByteSerializerProxy());
        _fixture.Inject(Options.Create(options));
        _fixture.Inject(options);
        _fixture.Inject<ICachingTelemetryProvider>(_telemetry);
        _fixture.Inject(new CacheOptions { KeyNamespace = "test", ConnectionMonitorEnabled = true });
        var connector = _fixture.Freeze<IRedisConnector>();
        connector.Database.Returns(_ => _database);
        connector.Version.Returns(_ => new Version(6, 0));
        connector.IsConnected.Returns(_ => true);
        return ValueTask.CompletedTask;
    }

    public ValueTask DisposeAsync()
    {
        _sut?.Dispose();
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    private static RedisConnectionException NotSent() => new(ConnectionFailureType.SocketFailure, CommandFlags.None, "no connection", null, CommandStatus.WaitingToBeSent);

    private void UseBuiltInPipeline(ResilienceOptions? options = null) =>
        _fixture.Inject<IResiliencePipelineProvider>(new DefaultResiliencePipelineProvider(options ?? new ResilienceOptions(), new ManualTimeProvider(), NullLoggerFactory.Instance, _telemetry, disruptionState: null));

    // The commands fail in turn, whichever key they are for, and every later one stores its value.
    private void SetsInTurn(params Exception[] failures)
    {
        var sent = 0;
        _batch.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.NotExists, CommandFlags.DemandMaster)
            .Returns(_ => ++sent <= failures.Length ? Task.FromException<bool>(failures[sent - 1]) : Task.FromResult(true));
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(_ => ++sent <= failures.Length ? Task.FromException<RedisResult>(failures[sent - 1]) : Task.FromResult(NoReply));
    }

    // With scripts, the two keys are under a fail-safe window, where a batch sends one script per key.
    private void UseScripts(bool scripts)
    {
        _options.ReadScriptsEnabled = scripts;
        _options.EntryMetadataEnabled = scripts;
        _policy = scripts ? Windowed : null;
    }

    private RedisCache FramedSut() =>
        new(
            _fixture.Create<IRedisConnector>(),
            _fixture.Create<ISerializerProxy<byte[]>>(),
            _fixture.Create<IResiliencePipelineProvider>(),
            _telemetry,
            _options,
            _fixture.Create<CacheOptions>(),
            _fixture.Create<ICachePolicyFactory>(),
            _fixture.Create<TimeProvider>(),
            NullLogger<RedisCache>.Instance)
        {
            FrameWrites = new OpenFrameWrites(),
        };

    private void ReceivedOneSetNxPerKey()
    {
        _ = _batch.Received(1).StringSetAsync(_redisFirst, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.NotExists, CommandFlags.DemandMaster);
        _ = _batch.Received(1).StringSetAsync(_redisSecond, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.NotExists, CommandFlags.DemandMaster);
    }

    private void ScriptThrows(Exception error) =>
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>()).Returns(Task.FromException<RedisResult>(error));

    private void Sets(RedisKey key, Task<bool> answer) =>
        _batch.StringSetAsync(key, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.NotExists, CommandFlags.DemandMaster).Returns(answer);

    private async Task<FillResult<string>[]> FillAsync() =>
        await Sut.TryFillManyAsync<string>([new("first", "a"), new("second", "b")], _now.AddMinutes(5), _policy, testContextAccessor.Current.CancellationToken);

    private async Task<FillResult<string>> FillOneAsync(bool inBatch) =>
        inBatch
            ? (await Sut.TryFillManyAsync<string>([new("first", "a")], _now.AddMinutes(5), _policy, testContextAccessor.Current.CancellationToken))[0]
            : await Sut.TryFillAsync<string>("first", "a", _now.AddMinutes(5), _policy, testContextAccessor.Current.CancellationToken);

    private sealed class OpenFrameWrites : IEntryFrameWrites
    {
        public bool Configured => true;

        public bool Allowed => true;
    }
}
