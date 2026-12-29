using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging;
using NSubstitute.ExceptionExtensions;
using StackExchange.Redis;
using UiPath.Caching.Policies;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

public class RedisSetCacheTests(ITestContextAccessor testContextAccessor) : IAsyncLifetime
{
    private const string PopResilienceKeyName = "set-pop";
    private const string Unreadable = "not json";
    private readonly RedisSetCacheOptions _setCacheOptions = new() { ResilienceKeyName = PopResilienceKeyName };
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();

    private string _prefix = default!;
    private IDatabase _database = default!;
    private ITransaction _transaction = default!;
    private SystemJsonByteSerializerProxy _serializer = default!;
    private ISystemClock _clock = default!;
    private RedisCacheOptions _redisCacheOptions = new();
    private DateTimeOffset _now = DateTimeOffset.UnixEpoch;
    private IResiliencePipelineProvider _pipelineProvider = default!;
    private CacheKey _cacheKey = default!;
    private RedisKey _redisKey = default!;
    private ICacheKeyStrategy _cacheKeyStrategy = default!;
    private IRedisKeyStrategyFactory _redisKeyStrategyFactory = default!;
    private IRedisKeyStrategy _redisKeyStrategy = default!;
    private IRedisConnector _connector = default!;
    private bool _isConnected = true;
    private ILogger<RedisSetCache> _logger = default!;

    private RedisSetCache Sut { get => field ??= _fixture.Create<RedisSetCache>(); set; }

    [Fact]
    public void Name_is_Redis() => Sut.Name.Should().Be("Redis");

    [Fact]
    public void The_read_pipeline_is_refused_for_destructive_reads()
    {
        _setCacheOptions.ResilienceKeyName = ResiliencePipelineNames.Read;

        var act = () => Sut;

        act.Should().Throw<Exception>().Which.GetBaseException().Should().BeOfType<InvalidOperationException>()
            .Which.Message.Should().Contain(nameof(RedisSetCacheOptions.ResilienceKeyName));
    }

    [Theory]
    [InlineData("add")]
    [InlineData("add many")]
    [InlineData("pop")]
    [InlineData("pop count")]
    [InlineData("remove item")]
    [InlineData("remove items")]
    [InlineData("remove")]
    public async Task A_replica_read_after_a_set_write_goes_to_the_master_until_the_window_passes(string write)
    {
        _redisCacheOptions.ReadFrom = RedisReadFrom.Replica;
        var flags = new List<CommandFlags>();
        _database.SetLengthAsync(Arg.Any<RedisKey>(), Arg.Do<CommandFlags>(flags.Add)).Returns(1L);
        var token = testContextAccessor.Current.CancellationToken;
        var item = _fixture.Create<TestDto>();
        _ = write switch
        {
            "add" => await Sut.AddAsync(_cacheKey, item, policy: null, token: token) ? 1 : 0,
            "add many" => await Sut.AddAsync(_cacheKey, [item, _fixture.Create<TestDto>()], policy: null, token: token),
            "pop" => await Sut.PopAsync<TestDto>(_cacheKey, policy: null, token: token) is null ? 0 : 1,
            "pop count" => (await Sut.PopAsync<TestDto>(_cacheKey, 2, policy: null, token: token)).Count,
            "remove item" => await Sut.RemoveItemAsync(_cacheKey, item, token) ? 1 : 0,
            "remove items" => await Sut.RemoveItemsAsync(_cacheKey, [item], token),
            "remove" => await Sut.RemoveAsync<TestDto>(_cacheKey, token) ? 1 : 0,
            _ => throw new ArgumentOutOfRangeException(nameof(write)),
        };

        await Sut.CountAsync<TestDto>(_cacheKey, token);
        _now += RecentTouches.DefaultWindow;
        await Sut.CountAsync<TestDto>(_cacheKey, token);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public void Construction_does_not_resolve_the_server_version()
    {
        _ = Sut;

        _ = _connector.DidNotReceive().Version;
    }

    [Fact]
    public void Uses_se_key_prefix()
    {
        _ = Sut;
        _redisKeyStrategyFactory.Received(1).Create(Arg.Any<CacheOptions>(), "se");
    }

    [Fact]
    public async Task Add_single_works()
    {
        var item = _fixture.Create<TestDto>();
        _transaction.SetAddAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster).Returns(1L);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        var actual = await Sut.AddAsync(_cacheKey, item, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeTrue();
        _database.Received(1).CreateTransaction();
        await _transaction.Received(1).SetAddAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster);
        await _transaction.Received(1).KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget);
    }

    [Fact]
    public async Task Add_single_transaction_fail_returns_false()
    {
        var item = _fixture.Create<TestDto>();
        _transaction.SetAddAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster).Returns(1L);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(false);

        var actual = await Sut.AddAsync(_cacheKey, item, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeFalse();
    }

    [Fact]
    public async Task Add_single_not_connected_returns_false()
    {
        _redisCacheOptions.ConnectionMonitorEnabled = true;
        _isConnected = false;
        var item = _fixture.Create<TestDto>();

        var actual = await Sut.AddAsync(_cacheKey, item, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeFalse();
        _database.DidNotReceive().CreateTransaction();
    }

    [Fact]
    public async Task An_add_the_pipeline_gave_up_returns_false_and_logs_nothing()
    {
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new RefusingResiliencePipeline());

        var actual = await Sut.AddAsync(_cacheKey, _fixture.Create<TestDto>(), policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeFalse();
        _logger.ReceivedCalls().Should().NotContain(c => c.GetMethodInfo().Name == "Log");
    }

    [Fact]
    public async Task Add_single_redis_exception_returns_false()
    {
        var item = _fixture.Create<TestDto>();
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).ThrowsAsync<Exception>();

        var actual = await Sut.AddAsync(_cacheKey, item, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeFalse();
        _logger.ReceivedCalls().Should().Contain(c => c.GetMethodInfo().Name == "Log" && (LogLevel)c.GetArguments()[0]! == LogLevel.Warning);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_failed_add_leaves_no_unobserved_result(bool throws)
    {
        var marker = "unobserved-" + Guid.NewGuid().ToString("N");
        var unobserved = 0;
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs e)
        {
            if (e.Exception.Flatten().InnerExceptions.Any(ex => ex.Message == marker))
            {
                Interlocked.Increment(ref unobserved);
            }
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            await AddThroughAFailingTransactionAsync(marker, throws);
#pragma warning disable S1215 // the test needs the abandoned transaction finalized
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
#pragma warning restore S1215
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }

        unobserved.Should().Be(0);
    }

    [Fact]
    public async Task Add_many_retried_after_its_commit_failed_sends_a_new_transaction()
    {
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new RetryOnceResiliencePipeline());
        var items = _fixture.CreateMany<TestDto>().ToArray();
        var first = Substitute.For<ITransaction>();
        var second = Substitute.For<ITransaction>();
        first.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(Task.FromException<bool>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost", null, CommandStatus.Sent)));
        second.SetAddAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster).Returns(items.Length);
        second.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _database.CreateTransaction().Returns(first, second);

        var actual = await Sut.AddAsync<TestDto>(_cacheKey, items, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().Be(items.Length, "the add of the retry answers: executing the first transaction again would send nothing and answer true");
        await first.Received(1).ExecuteAsync(Arg.Any<CommandFlags>());
        await second.Received(1).ExecuteAsync(Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Add_many_retried_after_its_commit_failed_queues_the_life_left_on_the_retry()
    {
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new RetryOnceResiliencePipeline(() => _now += TimeSpan.FromMinutes(2)));
        var items = _fixture.CreateMany<TestDto>().ToArray();
        var (first, second) = RetriedAdd(items.Length);

        var actual = await Sut.AddAsync<TestDto>(_cacheKey, items, TimeSpan.FromMinutes(5), policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().Be(items.Length);
        await first.Received(1).KeyExpireAsync(_redisKey, TimeSpan.FromMinutes(5), Arg.Any<CommandFlags>());
        await second.Received(1).KeyExpireAsync(_redisKey, TimeSpan.FromMinutes(3), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Add_many_retried_after_its_life_ran_out_sends_nothing_again_and_adds_nothing()
    {
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new RetryOnceResiliencePipeline(() => _now += TimeSpan.FromMinutes(6)));
        var items = _fixture.CreateMany<TestDto>().ToArray();
        RetriedAdd(items.Length);

        var actual = await Sut.AddAsync<TestDto>(_cacheKey, items, TimeSpan.FromMinutes(5), policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().Be(0);
        _database.Received(1).CreateTransaction(Arg.Any<object?>());
    }

    [Fact]
    public async Task Add_many_works()
    {
        var items = _fixture.CreateMany<TestDto>().ToArray();
        _transaction.SetAddAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster).Returns(items.Length);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        var actual = await Sut.AddAsync<TestDto>(_cacheKey, items, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().Be(items.Length);
        _database.Received(1).CreateTransaction();
        await _transaction.Received(1).SetAddAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster);
        await _transaction.Received(1).KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget);
    }

    [Fact]
    public async Task Add_many_with_expiration_works()
    {
        var items = _fixture.CreateMany<TestDto>().ToArray();
        _transaction.SetAddAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster).Returns(items.Length);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        var actual = await Sut.AddAsync<TestDto>(_cacheKey, items, _clock.UtcNow.AddHours(1), policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().Be(items.Length);
        await _transaction.Received(1).KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget);
    }

    /// <summary>The per-call spelling of unbounded lands on PERSIST rather than overflowing into a deadline.</summary>
    [Fact]
    public async Task Add_many_with_an_unbounded_duration_persists_the_key()
    {
        var items = _fixture.CreateMany<TestDto>().ToArray();
        _transaction.SetAddAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster).Returns(items.Length);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        var actual = await Sut.AddAsync<TestDto>(_cacheKey, items, TimeSpan.MaxValue, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().Be(items.Length);
        await _transaction.DidNotReceive().KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>());
        await _transaction.Received(1).KeyPersistAsync(_redisKey, CommandFlags.DemandMaster | CommandFlags.FireAndForget);
    }

    [Fact]
    public async Task Add_many_empty_returns_zero_without_transaction()
    {
        var actual = await Sut.AddAsync<TestDto>(_cacheKey, [], policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().Be(0);
        _database.DidNotReceive().CreateTransaction();
    }

    [Fact]
    public async Task Add_many_null_items_throws()
    {
        Func<Task> act = async () => await Sut.AddAsync<TestDto>(_cacheKey, items: null!, policy: null, token: testContextAccessor.Current.CancellationToken);
        await act.Should().ThrowAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task Add_many_transaction_fail_returns_zero()
    {
        var items = _fixture.CreateMany<TestDto>().ToArray();
        _transaction.SetAddAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster).Returns(items.Length);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(false);

        var actual = await Sut.AddAsync<TestDto>(_cacheKey, items, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().Be(0);
    }

    [Fact]
    public async Task Add_many_redis_exception_returns_zero()
    {
        var items = _fixture.CreateMany<TestDto>().ToArray();
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).ThrowsAsync<Exception>();

        var actual = await Sut.AddAsync<TestDto>(_cacheKey, items, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().Be(0);
    }

    [Fact]
    public async Task Pop_single_works()
    {
        var expected = _fixture.Create<TestDto>();
        _database.SetPopAsync(_redisKey, CommandFlags.DemandMaster).Returns(_serializer.Serialize(expected));

        var actual = await Sut.PopAsync<TestDto>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEquivalentTo(expected);
    }

    [Fact]
    public async Task Pop_single_empty_returns_default()
    {
        _database.SetPopAsync(_redisKey, CommandFlags.DemandMaster).Returns(RedisValue.Null);

        var actual = await Sut.PopAsync<TestDto>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeNull();
    }

    [Fact]
    public async Task Pop_single_redis_exception_returns_default()
    {
        _database.SetPopAsync(_redisKey, CommandFlags.DemandMaster).ThrowsAsync<Exception>();

        var actual = await Sut.PopAsync<TestDto>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeNull();
    }

    [Fact]
    public async Task Pop_count_works()
    {
        var expected = _fixture.CreateMany<TestDto>().ToArray();
        var serialized = expected.Select(e => (RedisValue)_serializer.Serialize(e)).ToArray();
        _database.SetPopAsync(_redisKey, expected.Length, CommandFlags.DemandMaster).Returns(serialized);

        var actual = await Sut.PopAsync<TestDto>(_cacheKey, expected.Length, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEquivalentTo(expected);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public async Task Pop_count_non_positive_returns_empty_without_redis_call(long count)
    {
        var actual = await Sut.PopAsync<TestDto>(_cacheKey, count, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEmpty();
        await _database.DidNotReceive().SetPopAsync(_redisKey, Arg.Any<long>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Pop_count_redis_exception_returns_empty()
    {
        _database.SetPopAsync(_redisKey, Arg.Any<long>(), CommandFlags.DemandMaster).ThrowsAsync<Exception>();

        var actual = await Sut.PopAsync<TestDto>(_cacheKey, 3, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEmpty();
    }

    [Fact]
    public async Task Pop_single_not_connected_returns_default_without_redis_call()
    {
        _redisCacheOptions.ConnectionMonitorEnabled = true;
        _isConnected = false;

        var actual = await Sut.PopAsync<TestDto>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeNull();
        await _database.DidNotReceive().SetPopAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Pop_count_not_connected_returns_empty_without_redis_call()
    {
        _redisCacheOptions.ConnectionMonitorEnabled = true;
        _isConnected = false;

        var actual = await Sut.PopAsync<TestDto>(_cacheKey, 3, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEmpty();
        await _database.DidNotReceive().SetPopAsync(_redisKey, Arg.Any<long>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Pop_single_uses_configured_pop_pipeline()
    {
        var pop = new CountingPipeline();
        var write = new CountingPipeline();
        _pipelineProvider.Get(PopResilienceKeyName).Returns(pop);
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(write);
        var expected = _fixture.Create<TestDto>();
        _database.SetPopAsync(_redisKey, CommandFlags.DemandMaster).Returns(_serializer.Serialize(expected));

        var actual = await Sut.PopAsync<TestDto>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEquivalentTo(expected);
        pop.Calls.Should().Be(1);
        write.Calls.Should().Be(0);
    }

    [Fact]
    public async Task Pop_count_uses_configured_pop_pipeline()
    {
        var pop = new CountingPipeline();
        var write = new CountingPipeline();
        _pipelineProvider.Get(PopResilienceKeyName).Returns(pop);
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(write);
        var expected = _fixture.CreateMany<TestDto>().ToArray();
        var serialized = expected.Select(e => (RedisValue)_serializer.Serialize(e)).ToArray();
        _database.SetPopAsync(_redisKey, expected.Length, CommandFlags.DemandMaster).Returns(serialized);

        var actual = await Sut.PopAsync<TestDto>(_cacheKey, expected.Length, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEquivalentTo(expected);
        pop.Calls.Should().Be(1);
        write.Calls.Should().Be(0);
    }

    [Fact]
    public async Task RemoveItem_uses_write_pipeline_not_pop()
    {
        var pop = new CountingPipeline();
        var write = new CountingPipeline();
        _pipelineProvider.Get(PopResilienceKeyName).Returns(pop);
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(write);
        var item = _fixture.Create<TestDto>();
        _database.SetRemoveAsync(_redisKey, Arg.Any<RedisValue>(), CommandFlags.DemandMaster).Returns(true);

        var actual = await Sut.RemoveItemAsync(_cacheKey, item, testContextAccessor.Current.CancellationToken);

        actual.Should().BeTrue();
        write.Calls.Should().Be(1);
        pop.Calls.Should().Be(0);
    }

    [Fact]
    public async Task Members_works()
    {
        var expected = _fixture.CreateMany<TestDto>().ToArray();
        var serialized = expected.Select(e => (RedisValue)_serializer.Serialize(e)).ToArray();
        _database.SetMembersAsync(_redisKey, CommandFlags.PreferMaster).Returns(serialized);

        var actual = await Sut.MembersAsync<TestDto>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEquivalentTo(expected);
    }

    [Fact]
    public async Task Members_not_connected_returns_empty()
    {
        _redisCacheOptions.ConnectionMonitorEnabled = true;
        _isConnected = false;

        var actual = await Sut.MembersAsync<TestDto>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEmpty();
        await _database.DidNotReceive().SetMembersAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Members_redis_exception_returns_empty()
    {
        _database.SetMembersAsync(_redisKey, CommandFlags.PreferMaster).ThrowsAsync<Exception>();

        var actual = await Sut.MembersAsync<TestDto>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEmpty();
    }

    [Theory]
    [InlineData("add")]
    [InlineData("add many")]
    [InlineData("pop")]
    [InlineData("pop count")]
    [InlineData("members")]
    public async Task A_call_cancelled_while_its_command_runs_throws(string call)
    {
        using var cancelSource = CancellationTokenSource.CreateLinkedTokenSource(testContextAccessor.Current.CancellationToken);
        var token = cancelSource.Token;
        Task<T> CancelledByTheCaller<T>()
        {
            cancelSource.Cancel();
            return Task.FromCanceled<T>(token);
        }

        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(_ => CancelledByTheCaller<bool>());
        _database.SetPopAsync(_redisKey, CommandFlags.DemandMaster).Returns(_ => CancelledByTheCaller<RedisValue>());
        _database.SetPopAsync(_redisKey, Arg.Any<long>(), CommandFlags.DemandMaster).Returns(_ => CancelledByTheCaller<RedisValue[]>());
        _database.SetMembersAsync(_redisKey, CommandFlags.PreferMaster).Returns(_ => CancelledByTheCaller<RedisValue[]>());
        var item = _fixture.Create<TestDto>();
        Func<Task> act = call switch
        {
            "add" => async () => await Sut.AddAsync(_cacheKey, item, policy: null, token: token),
            "add many" => async () => await Sut.AddAsync(_cacheKey, [item, _fixture.Create<TestDto>()], policy: null, token: token),
            "pop" => async () => await Sut.PopAsync<TestDto>(_cacheKey, policy: null, token: token),
            "pop count" => async () => await Sut.PopAsync<TestDto>(_cacheKey, 2, policy: null, token: token),
            "members" => async () => await Sut.MembersAsync<TestDto>(_cacheKey, policy: null, token: token),
            _ => throw new ArgumentOutOfRangeException(nameof(call)),
        };

        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Theory]
    [InlineData("pop")]
    [InlineData("pop count")]
    [InlineData("members")]
    public async Task A_value_the_serializer_refuses_is_logged_and_answers_nothing(string call)
    {
        RedisValue refused = Unreadable;
        _database.SetPopAsync(_redisKey, CommandFlags.DemandMaster).Returns(refused);
        _database.SetPopAsync(_redisKey, Arg.Any<long>(), CommandFlags.DemandMaster).Returns([refused]);
        _database.SetMembersAsync(_redisKey, CommandFlags.PreferMaster).Returns([refused]);
        var token = testContextAccessor.Current.CancellationToken;

        var answered = call switch
        {
            "pop" => await Sut.PopAsync<TestDto>(_cacheKey, policy: null, token: token) is null ? 0 : 1,
            "pop count" => (await Sut.PopAsync<TestDto>(_cacheKey, 2, policy: null, token: token)).Count,
            "members" => (await Sut.MembersAsync<TestDto>(_cacheKey, policy: null, token: token)).Count,
            _ => throw new ArgumentOutOfRangeException(nameof(call)),
        };

        answered.Should().Be(0);
        _logger.ReceivedCalls().Should().Contain(c => c.GetMethodInfo().Name == "Log" && (LogLevel)c.GetArguments()[0]! == LogLevel.Warning);
    }

    [Fact]
    public async Task A_count_pop_answers_the_readable_values_when_one_is_refused()
    {
        var first = _fixture.Create<TestDto>();
        var last = _fixture.Create<TestDto>();
        _database.SetPopAsync(_redisKey, Arg.Any<long>(), CommandFlags.DemandMaster).Returns([_serializer.Serialize(first), Unreadable, "nor this", _serializer.Serialize(last)]);

        var actual = await Sut.PopAsync<TestDto>(_cacheKey, 4, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEquivalentTo([first, last]);
        _logger.ReceivedCalls().Count(c => c.GetMethodInfo().Name == "Log" && (LogLevel)c.GetArguments()[0]! == LogLevel.Warning).Should().Be(1);
    }

    [Fact]
    public async Task A_members_read_answers_nothing_when_one_value_is_refused()
    {
        _database.SetMembersAsync(_redisKey, CommandFlags.PreferMaster).Returns([_serializer.Serialize(_fixture.Create<TestDto>()), Unreadable]);

        var actual = await Sut.MembersAsync<TestDto>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEmpty();
    }

    [Fact]
    public async Task A_failed_delete_of_a_lapsed_add_answers_zero()
    {
        _database.KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster).ThrowsAsync(new RedisException("delete failed"));

        var actual = await Sut.AddAsync(_cacheKey, ItemsReadAfterTheDeadline(), TimeSpan.FromMinutes(1), policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().Be(0);
        await _database.Received(1).KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster);
        _logger.ReceivedCalls().Should().Contain(c => c.GetMethodInfo().Name == "Log" && (LogLevel)c.GetArguments()[0]! == LogLevel.Warning);
    }

    [Fact]
    public async Task A_lapsed_add_cancelled_while_it_deletes_throws()
    {
        using var cancelSource = CancellationTokenSource.CreateLinkedTokenSource(testContextAccessor.Current.CancellationToken);
        var token = cancelSource.Token;
        _database.KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster).Returns(_ =>
        {
            cancelSource.Cancel();
            return Task.FromCanceled<bool>(token);
        });

        Func<Task> act = async () => await Sut.AddAsync(_cacheKey, ItemsReadAfterTheDeadline(), TimeSpan.FromMinutes(1), policy: null, token: token);

        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task ContainsItem_works()
    {
        var item = _fixture.Create<TestDto>();
        _database.SetContainsAsync(_redisKey, Arg.Any<RedisValue>(), CommandFlags.PreferMaster).Returns(true);

        var actual = await Sut.ContainsItemAsync(_cacheKey, item, testContextAccessor.Current.CancellationToken);

        actual.Should().BeTrue();
    }

    [Fact]
    public async Task ContainsItem_redis_exception_returns_false()
    {
        var item = _fixture.Create<TestDto>();
        _database.SetContainsAsync(_redisKey, Arg.Any<RedisValue>(), CommandFlags.PreferMaster).ThrowsAsync<Exception>();

        var actual = await Sut.ContainsItemAsync(_cacheKey, item, testContextAccessor.Current.CancellationToken);

        actual.Should().BeFalse();
    }

    [Fact]
    public async Task Count_works()
    {
        var expected = _fixture.Create<long>();
        _database.SetLengthAsync(_redisKey, CommandFlags.PreferMaster).Returns(expected);

        var actual = await Sut.CountAsync<TestDto>(_cacheKey, testContextAccessor.Current.CancellationToken);

        actual.Should().Be(expected);
    }

    [Fact]
    public async Task A_key_format_joins_the_set_key()
    {
        _redisCacheOptions.RedisKeyStrategyFactory = null;
        _redisCacheOptions.KeyFormat = RedisKeyFormat.Dollar;
        var keys = new List<RedisKey>();
        _database.SetLengthAsync(Arg.Do<RedisKey>(keys.Add), Arg.Any<CommandFlags>()).Returns(1L);

        await Sut.CountAsync<TestDto>(new CacheKey("Tenant:Set", CacheKeyCasing.Sensitive), testContextAccessor.Current.CancellationToken);

        keys.Should().ContainSingle().Which.ToString().Should().EndWith("$se$Tenant:Set");
    }

    [Fact]
    public void A_key_format_whose_set_prefix_overlaps_another_keyspace_is_refused()
    {
        _redisCacheOptions.RedisKeyStrategyFactory = null;
        _redisCacheOptions.KeyFormat = RedisKeyFormat.Create('e', shardKey: false);

        var act = () => Sut;

        act.Should().Throw<Exception>().Which.GetBaseException().Message.Should().Contain("keyspace 'se'");
    }

    [Fact]
    public void A_key_format_with_a_custom_factory_is_refused()
    {
        _redisCacheOptions.KeyFormat = RedisKeyFormat.Dollar;

        var act = () => Sut;

        act.Should().Throw<Exception>().Which.GetBaseException().Message.Should().Contain(nameof(RedisCacheOptions.KeyFormat));
    }

    [Fact]
    public async Task Count_redis_exception_returns_zero()
    {
        _database.SetLengthAsync(_redisKey, CommandFlags.PreferMaster).ThrowsAsync<Exception>();

        var actual = await Sut.CountAsync<TestDto>(_cacheKey, testContextAccessor.Current.CancellationToken);

        actual.Should().Be(0);
    }

    [Fact]
    public async Task RemoveItem_works()
    {
        var item = _fixture.Create<TestDto>();
        _database.SetRemoveAsync(_redisKey, Arg.Any<RedisValue>(), CommandFlags.DemandMaster).Returns(true);

        var actual = await Sut.RemoveItemAsync(_cacheKey, item, testContextAccessor.Current.CancellationToken);

        actual.Should().BeTrue();
        await _database.Received(1).SetRemoveAsync(_redisKey, Arg.Any<RedisValue>(), CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task RemoveItem_redis_exception_returns_false()
    {
        var item = _fixture.Create<TestDto>();
        _database.SetRemoveAsync(_redisKey, Arg.Any<RedisValue>(), CommandFlags.DemandMaster).ThrowsAsync<Exception>();

        var actual = await Sut.RemoveItemAsync(_cacheKey, item, testContextAccessor.Current.CancellationToken);

        actual.Should().BeFalse();
    }

    [Fact]
    public async Task RemoveItems_works()
    {
        var items = _fixture.CreateMany<TestDto>().ToArray();
        _database.SetRemoveAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster).Returns(items.Length);

        var actual = await Sut.RemoveItemsAsync(_cacheKey, items, testContextAccessor.Current.CancellationToken);

        actual.Should().Be(items.Length);
        await _database.Received(1).SetRemoveAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task RemoveItems_empty_returns_zero_without_redis_call()
    {
        var actual = await Sut.RemoveItemsAsync(_cacheKey, Array.Empty<TestDto>(), testContextAccessor.Current.CancellationToken);

        actual.Should().Be(0);
        await _database.DidNotReceive().SetRemoveAsync(_redisKey, Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task RemoveItems_null_throws()
    {
        Func<Task> act = async () => await Sut.RemoveItemsAsync<TestDto>(_cacheKey, items: null!, testContextAccessor.Current.CancellationToken);
        await act.Should().ThrowAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task RemoveItems_redis_exception_returns_zero()
    {
        var items = _fixture.CreateMany<TestDto>().ToArray();
        _database.SetRemoveAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster).ThrowsAsync<Exception>();

        var actual = await Sut.RemoveItemsAsync(_cacheKey, items, testContextAccessor.Current.CancellationToken);

        actual.Should().Be(0);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_remove_answers_true_once_Redis_answered_whether_or_not_the_key_was_there(bool wasThere)
    {
        _database.KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster).Returns(wasThere);

        var actual = await Sut.RemoveAsync<TestDto>(_cacheKey, testContextAccessor.Current.CancellationToken);

        actual.Should().BeTrue();
        await _database.Received(1).KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    public async Task Remove_validates_cacheKey(string? cacheKey)
    {
        Func<Task> act = async () => await Sut.RemoveAsync<TestDto>(cacheKey);
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task Remove_redis_exception_returns_false()
    {
        _database.KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster).ThrowsAsync<Exception>();

        var actual = await Sut.RemoveAsync<TestDto>(_cacheKey, testContextAccessor.Current.CancellationToken);

        actual.Should().BeFalse();
    }

    [Fact]
    public async Task Contains_works()
    {
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster).Returns(true);

        var actual = await Sut.ContainsAsync<TestDto>(_cacheKey, testContextAccessor.Current.CancellationToken);

        actual.Should().BeTrue();
    }

    [Fact]
    public async Task Contains_null_cacheKey_throws()
    {
        Func<Task> act = async () => await Sut.ContainsAsync<TestDto>(CacheKey.Null);
        await act.Should().ThrowAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task Contains_redis_exception_returns_false()
    {
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster).ThrowsAsync<Exception>();

        var actual = await Sut.ContainsAsync<TestDto>(_cacheKey, testContextAccessor.Current.CancellationToken);

        actual.Should().BeFalse();
    }

    [Fact]
    public void Dispose_can_be_called()
    {
        Action act = () => Sut.Dispose();
        act.Should().NotThrow();
    }

    public ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    public ValueTask InitializeAsync()
    {
        _prefix = _fixture.Create<string>();
        _cacheKey = _fixture.Create<string>();
        _redisKey = string.Join(':', _prefix, "se", _cacheKey).ToLowerInvariant();

        _database = _fixture.Freeze<IDatabase>();
        _transaction = _fixture.Freeze<ITransaction>();
        _clock = _fixture.Freeze<ISystemClock>();
        _fixture.Inject<TimeProvider>(new SystemClockTimeProvider(_clock));
        _clock.UtcNow.Returns(_ => _now);
        _logger = _fixture.Freeze<ILogger<RedisSetCache>>();
        _logger.IsEnabled(Arg.Any<LogLevel>()).Returns(true);
        _pipelineProvider = _fixture.Freeze<IResiliencePipelineProvider>();
        var resiliencePipeline = new EmptyResiliencePipeline();
        _pipelineProvider.Get(ResiliencePipelineNames.Read).Returns(resiliencePipeline);
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(resiliencePipeline);
        _pipelineProvider.Get(PopResilienceKeyName).Returns(resiliencePipeline);
        _fixture.Inject(_setCacheOptions);
        _database.CreateTransaction().Returns(_transaction);
        _cacheKeyStrategy = _fixture.Create<ICacheKeyStrategy>();
        _redisKeyStrategyFactory = _fixture.Create<IRedisKeyStrategyFactory>();
        _redisKeyStrategy = _fixture.Create<IRedisKeyStrategy>();
        _redisKeyStrategy.GetRedisKey(_cacheKey).Returns(_redisKey);
        _redisKeyStrategyFactory.Create(Arg.Any<CacheOptions>(), Arg.Any<string>())
            .Returns(_redisKeyStrategy);

        _redisCacheOptions = new RedisCacheOptions
        {
            DefaultExpiration = TimeSpan.FromSeconds(Random.Shared.Next(1, 100)),
            CacheKeyStrategy = _cacheKeyStrategy,
            RedisKeyStrategyFactory = _redisKeyStrategyFactory,
        };
        _serializer = new SystemJsonByteSerializerProxy();
        _fixture.Inject<ISerializerProxy<byte[]>>(_serializer);
        var opt = Options.Create(_redisCacheOptions);
        _fixture.Inject(opt);
        _fixture.Inject(opt.Value);
        _connector = _fixture.Freeze<IRedisConnector>();
        _connector.Database.Returns(_ => _database);
        _connector.IsConnected.Returns(_ => _isConnected);
        return ValueTask.CompletedTask;
    }

    // The items are read after the deadline is set, so the clock can pass it in between.
    private IEnumerable<TestDto> ItemsReadAfterTheDeadline()
    {
        _now += TimeSpan.FromMinutes(2);
        yield return _fixture.Create<TestDto>();
    }

    /// <summary>The transactions of two adds: the first loses its reply, and the second commits and adds <paramref name="added"/>.</summary>
    private (ITransaction First, ITransaction Second) RetriedAdd(long added)
    {
        var first = Substitute.For<ITransaction>();
        var second = Substitute.For<ITransaction>();
        first.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(Task.FromException<bool>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost", null, CommandStatus.Sent)));
        second.SetAddAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster).Returns(added);
        second.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _database.CreateTransaction().Returns(first, second);
        return (first, second);
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private async Task AddThroughAFailingTransactionAsync(string marker, bool throws)
    {
        _transaction.SetAddAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster).Returns(_ => Task.FromException<long>(new RedisException(marker)));
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(_ => throws ? Task.FromException<bool>(new RedisException("transaction failed")) : Task.FromResult(false));

        await Sut.AddAsync(_cacheKey, _fixture.Create<TestDto>(), policy: null, token: testContextAccessor.Current.CancellationToken);
    }

    private sealed class CountingPipeline : IResiliencePipeline
    {
        public int Calls { get; private set; }

        public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default)
        {
            Calls++;
            return callback(cancellationToken);
        }
    }
}
