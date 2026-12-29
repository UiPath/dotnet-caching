using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Newtonsoft.Json;
using NSubstitute.ExceptionExtensions;
using StackExchange.Redis;
using UiPath.Caching;
using UiPath.Caching.Logging;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;
using JsonSerializer = UiPath.Caching.SystemJsonByteSerializerProxy;

namespace UiPath.Caching.Tests.Redis;

[Collection(WriterPoolCollection.Name)]
public class RedisHashCacheTests(ITestContextAccessor testContextAccessor) : IAsyncLifetime
{
    private static readonly string[] TwoFields = ["f1", "f2"];
    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private readonly RecordingTelemetryProvider _telemetry = new();

    private string _prefix = default!;
    private IDatabase _database = default!;
    private ITransaction _transaction = default!;
    private JsonSerializer _serializer = default!;
    private ISystemClock _clock = default!;
    private RedisCacheOptions _redisCacheOptions = new();
    private IResiliencePipelineProvider _pipelineProvider = default!;
    private CacheKey _cacheKey = default!;
    private RedisKey _redisKey = default!;
    private ICacheKeyStrategy _cacheKeyStrategy = default!;
    private IRedisKeyStrategy _redisKeyStrategy = default!;
    private IRedisConnector _connector = default!;
    private bool _isConnected = true;
    private Version _version = new(6, 0);
    private ILogger<RedisHashCache> _logger = default!;

    private DateTimeOffset Now
    {
        get => _time.GetUtcNow();
        set => _time.Advance(value - _time.GetUtcNow());
    }

    [AllowNull]
    private RedisHashCache Sut { get => field ??= _fixture.Create<RedisHashCache>(); set; } = null;

    private IEnumerable<DependencyRecord> ReadDeps => _telemetry.Dependencies.Where(d => d.Type == TelemetryScope.DependencyType);

    private Type[] LoggedExceptionTypes =>
        [.. _logger.ReceivedCalls().Where(c => c.GetMethodInfo().Name == "Log").Select(c => c.GetArguments()[3]?.GetType()).OfType<Type>()];

    [Fact]
    public async Task Every_command_waits_for_the_first_connect_asynchronously_and_never_reads_the_database_before_it()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var connected = false;
        var earlyReads = 0;
        ValueTaskStubs.Returns(_connector.ConnectAsync(Arg.Any<CancellationToken>()), _ => WaitForConnectAsync());
        _connector.Database.Returns(_ =>
        {
            if (!Volatile.Read(ref connected))
            {
                Interlocked.Increment(ref earlyReads);
            }

            return _database;
        });
        _connector.Version.Returns(_ =>
        {
            if (!Volatile.Read(ref connected))
            {
                Interlocked.Increment(ref earlyReads);
            }

            return _version;
        });
        _database.HashGetAllAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns([new HashEntry("f", "\"v\"")]);
        _database.KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var values = new Dictionary<string, string?> { ["f"] = "v" };

        static Task Started<T>(ValueTask<T> call) => call.AsTask();
        var calls = new Task[]
        {
            Started(Sut.GetAsync<string>(_cacheKey, policy: null, token)),
            Started(Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token)),
            Started(Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token)),
            Started(Sut.SetAsync(_cacheKey, values, TimeSpan.FromMinutes(1), policy: null, token)),
            Started(Sut.SetAsync(_cacheKey, values, new HashCacheEntryOptions { TimeToLive = TimeSpan.FromMinutes(1) }, policy: null, token)),
            Started(Sut.GetOrAddAsync<string>(_cacheKey, _ => Task.FromResult<IDictionary<string, string?>>(values), TimeSpan.FromMinutes(1), policy: null, token)),
            Started(Sut.RemoveAsync<string>(_cacheKey, token)),
            Started(Sut.ContainsAsync<string>(_cacheKey, token)),
            Started(Sut.RefreshAsync<string>(_cacheKey, TimeSpan.FromMinutes(1), policy: null, token)),
            Started(Sut.TimeToLiveAsync<string>(_cacheKey, token)),
            Started(Sut.ExpireTimeAsync<string>(_cacheKey, token)),
        };
        earlyReads.Should().Be(0, "the library waits for the connect without reading the blocking database accessor");
        gate.SetResult();
        await Task.WhenAll(calls);

        earlyReads.Should().Be(0);

        async ValueTask WaitForConnectAsync()
        {
            await gate.Task;
            Volatile.Write(ref connected, true);
        }
    }

    [Fact]
    public async Task Master_hash_reads_stay_on_the_master_and_track_nothing()
    {
        var flags = StubFieldReads();
        _database.KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);

        await Sut.RemoveAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Single().Should().Be(CommandFlags.PreferMaster);
        Sut.RecentTouches.Should().BeNull();
    }

    [Fact]
    public async Task A_replica_hash_read_of_an_untouched_key_goes_to_a_replica()
    {
        _redisCacheOptions.ReadFrom = RedisReadFrom.Replica;
        var flags = StubFieldReads();

        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Single().Should().Be(CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_hash_read_after_a_remove_goes_to_the_master_until_the_window_passes()
    {
        _redisCacheOptions.ReadFrom = RedisReadFrom.Replica;
        var flags = StubFieldReads();
        _database.KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        await Sut.RemoveAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);

        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_hash_read_after_a_field_removal_goes_to_the_master()
    {
        _redisCacheOptions.ReadFrom = RedisReadFrom.Replica;
        var flags = StubFieldReads();
        _database.HashDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>()).Returns(1L);
        await Sut.RemoveFieldsAsync<string>(_cacheKey, ["f"], testContextAccessor.Current.CancellationToken);

        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Single().Should().Be(CommandFlags.PreferMaster);
    }

    [Fact]
    public async Task A_replica_hash_read_after_a_received_invalidation_goes_to_the_master()
    {
        _redisCacheOptions.ReadFrom = RedisReadFrom.Replica;
        var flags = StubFieldReads();
        ((ISharedTier)Sut).Invalidated(_cacheKey);

        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_hash_read_after_a_clear_goes_to_the_master()
    {
        _redisCacheOptions.ReadFrom = RedisReadFrom.Replica;
        var flags = StubFieldReads();
        ((ISharedTier)Sut).InvalidatedAll();

        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Single().Should().Be(CommandFlags.PreferMaster);
    }

    [Fact]
    public async Task A_replica_hash_read_right_after_a_set_that_outlasted_the_window_goes_to_the_master()
    {
        _redisCacheOptions.ReadFrom = RedisReadFrom.Replica;
        var flags = StubFieldReads();
        var landed = new TaskCompletionSource<bool>();
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(landed.Task);
        var set = Sut.SetAsync<string>(_cacheKey, new Dictionary<string, string?> { ["f"] = "v" }, TimeSpan.FromMinutes(5), policy: null, testContextAccessor.Current.CancellationToken).AsTask();

        Now += RecentTouches.DefaultWindow + RecentTouches.DefaultWindow;
        landed.SetResult(true);
        await set;
        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Theory]
    [InlineData(HashCacheSetOption.HashReplace)]
    [InlineData(HashCacheSetOption.KeyReplace)]
    public async Task A_replica_hash_read_right_after_a_chunked_versioned_set_that_outlasted_the_window_goes_to_the_master(HashCacheSetOption setOption)
    {
        _redisCacheOptions.ReadFrom = RedisReadFrom.Replica;
        _redisCacheOptions.HashFieldBatchSize = 3;
        var flags = StubFieldReads();
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        var landed = new TaskCompletionSource<bool>();
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(_ => landed.Task);
        _database.KeyRenameAsync(Arg.Any<RedisKey>(), Arg.Any<RedisKey>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");
        var set = Sut.SetVersionedAsync(_cacheKey, values, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: setOption), policy: null, new PeerFieldLimits(2, 1024), testContextAccessor.Current.CancellationToken).AsTask();

        Now += RecentTouches.DefaultWindow + RecentTouches.DefaultWindow;
        landed.SetResult(true);
        (await set).Written.Should().BeTrue();
        _transaction.ReceivedCalls().Count(c => c.GetMethodInfo().Name == nameof(IDatabaseAsync.HashSetAsync)).Should().Be(3, "the write took the chunked path");
        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_hash_read_after_a_metadata_write_goes_to_the_master_until_the_window_passes()
    {
        _redisCacheOptions.ReadFrom = RedisReadFrom.Replica;
        var flags = StubFieldReads();
        _database.KeyExistsAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(true);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        await Sut.SetMetadataAsync<string>(_cacheKey, new Dictionary<string, string?> { ["m"] = "1" }, testContextAccessor.Current.CancellationToken);

        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_hash_read_after_a_refresh_goes_to_the_master_until_the_window_passes()
    {
        _redisCacheOptions.ReadFrom = RedisReadFrom.Replica;
        var flags = StubFieldReads();
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(true);
        await Sut.RefreshAsync<string>(_cacheKey, TimeSpan.FromMinutes(1), policy: null, testContextAccessor.Current.CancellationToken);

        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_configured_master_read_window_holds_hash_reads_on_the_master_for_its_length()
    {
        _redisCacheOptions.ReadFrom = RedisReadFrom.Replica;
        _redisCacheOptions.MasterReadWindow = TimeSpan.FromSeconds(5);
        var flags = StubFieldReads();
        ((ISharedTier)Sut).Invalidated(_cacheKey);

        Now += TimeSpan.FromSeconds(5) - TimeSpan.FromMilliseconds(1);
        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += TimeSpan.FromMilliseconds(1);
        await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_field_read_the_caller_cancels_reaches_the_caller_and_is_not_logged_or_counted()
    {
        var pending = PendingHash<RedisValue>();
        _database.HashGetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<CommandFlags>()).Returns(pending.Task);

        await CancelHashCallMidFlightAsync(pending, token => Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: token).AsTask());
    }

    [Fact]
    public async Task A_whole_hash_read_the_caller_cancels_reaches_the_caller_and_is_not_logged_or_counted()
    {
        var pending = PendingHash<HashEntry[]>();
        _database.HashGetAllAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(pending.Task);

        await CancelHashCallMidFlightAsync(pending, token => Sut.GetAsync<string>(_cacheKey, policy: null, token: token).AsTask());
    }

    [Fact]
    public async Task An_adoption_read_that_a_timer_the_library_owns_cancels_reaches_its_owner()
    {
        using var budget = new CancellationTokenSource(TimeSpan.FromMilliseconds(50), _time);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(_ => HangUntilAsync<bool>(budget.Token));

        var read = ((ISharedHashTier)Sut).ReadForAdoptionAsync<string>(_cacheKey, policy: null, budget.Token).AsTask();

        _time.Advance(TimeSpan.FromMilliseconds(50));
        await read.Invoking(r => r).Should().ThrowAsync<OperationCanceledException>();
        LoggedExceptionTypes.Should().BeEmpty();
    }

    [Fact]
    public async Task A_peer_read_that_a_timer_the_library_owns_cancels_reaches_its_owner()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMilliseconds(50), _time);
        _database.HashGetAllAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(_ => HangUntilAsync<HashEntry[]>(timeout.Token));

        var read = Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: timeout.Token).AsTask();

        _time.Advance(TimeSpan.FromMilliseconds(50));
        await read.Invoking(r => r).Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task A_refresh_the_caller_cancels_reaches_the_caller_and_is_not_logged_or_counted()
    {
        var pending = PendingHash<bool>();
        _database.KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(pending.Task);

        await CancelHashCallMidFlightAsync(pending, token => Sut.RefreshAsync<string>(_cacheKey, TimeSpan.FromMinutes(1), policy: null, token).AsTask());
    }

    [Fact]
    public async Task Get_data_from_cacheKey_cache()
    {
        var field = _fixture.Create<string>();
        var expected = _fixture.Create<string>();
        RedisValue redisField = field;
        _database.HashGetAsync(_redisKey, redisField, CommandFlags.PreferMaster)
            .Returns(c =>
            {
                RedisValue ret = JsonConvert.SerializeObject(expected);
                return ret;
            });

        var actual = await Sut.GetItemAsync<string>(_cacheKey, field, policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Should().Be(expected);
        Sut.Name.Should().Be("Redis");
    }

    [Theory]
    [InlineData("")]
    public async Task Get_data_key(string key)
    {

        Func<Task> act = async () => await Sut.GetItemAsync<string>(_cacheKey, key, policy: null, token: testContextAccessor.Current.CancellationToken);
        await act.Should().ThrowAsync<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task A_field_written_over_the_large_value_threshold_logs_one_warning()
    {
        AuditLargeValues();
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var values = new Dictionary<string, string?> { ["large"] = new string('x', 2000), ["small"] = "a" };

        await Sut.SetAsync(_cacheKey, values, TimeSpan.FromMinutes(5), policy: null, token: testContextAccessor.Current.CancellationToken);

        LargeValueWarnings().Should().Be(1);
    }

    [Fact]
    public async Task A_large_hash_write_names_the_callers_key_so_the_masking_policy_decides()
    {
        AuditLargeValues();
        var policy = Substitute.For<IKeyMaskingPolicy>();
        policy.ShouldMask(default).ReturnsForAnyArgs(false);
        _fixture.Inject(policy);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        await Sut.SetAsync(_cacheKey, new Dictionary<string, string?> { ["large"] = new string('x', 2000) }, TimeSpan.FromMinutes(5), policy: null, token: testContextAccessor.Current.CancellationToken);

        LargeValueMessages().Should().ContainSingle().Which.Should().Contain(_redisKey.ToString());
    }

    [Fact]
    public async Task Large_metadata_written_on_its_own_logs_one_warning()
    {
        AuditLargeValues();
        _database.KeyExistsAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(true);
        _database.HashSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<RedisValue>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        await Sut.SetMetadataAsync<string>(_cacheKey, new Dictionary<string, string?> { ["note"] = new string('x', 2000) }, testContextAccessor.Current.CancellationToken);

        LargeValueWarnings().Should().Be(1);
    }

    [Fact]
    public async Task Large_metadata_written_with_a_refresh_logs_one_warning()
    {
        AuditLargeValues();
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var options = new HashCacheEntryOptions { TimeToLive = TimeSpan.FromMinutes(5), Metadata = new Dictionary<string, string?> { ["note"] = new string('x', 2000) } };

        await Sut.RefreshAsync<string>(_cacheKey, options, policy: null, testContextAccessor.Current.CancellationToken);

        LargeValueWarnings().Should().Be(1);
    }

    // An expired write only deletes the key, so nothing large was stored.
    [Fact]
    public async Task An_expired_large_write_logs_nothing()
    {
        AuditLargeValues();
        _database.KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        var options = new HashCacheEntryOptions(ExpireTime: Now.AddMinutes(-1));

        await Sut.SetAsync(_cacheKey, new Dictionary<string, string?> { ["large"] = new string('x', 2000) }, options, policy: null, token: testContextAccessor.Current.CancellationToken);

        LargeValueWarnings().Should().Be(0);
    }

    [Theory]
    [InlineData(false, 1000)]
    [InlineData(true, 0)]
    public async Task A_large_hash_write_logs_nothing_when_auditing_is_off(bool enabled, int threshold)
    {
        AuditLargeValues(enabled, threshold);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        await Sut.SetAsync(_cacheKey, new Dictionary<string, string?> { ["large"] = new string('x', 2000) }, TimeSpan.FromMinutes(5), policy: null, token: testContextAccessor.Current.CancellationToken);

        LargeValueWarnings().Should().Be(0);
    }

    // A value stored once by design would otherwise warn on every read of it.
    [Fact]
    public async Task A_large_field_read_logs_nothing()
    {
        AuditLargeValues();
        var field = _fixture.Create<string>();
        _database.HashGetAsync(_redisKey, (RedisValue)field, CommandFlags.PreferMaster).Returns((RedisValue)JsonConvert.SerializeObject(new string('x', 2000)));

        await Sut.GetItemAsync<string>(_cacheKey, field, policy: null, token: testContextAccessor.Current.CancellationToken);

        LargeValueWarnings().Should().Be(0);
    }

    [Fact]
    public async Task Get_data_from_redis_exception()
    {
        var field = _fixture.Create<string>();
        RedisValue redisField = field;
        _database.HashGetAsync(_redisKey, redisField, CommandFlags.PreferMaster)
            .ThrowsAsync<Exception>();

        var actual = await Sut.GetItemAsync<string>(_cacheKey, field, policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeNull();
        _logger.ReceivedCalls().Should().Contain(c => c.GetMethodInfo().Name == "Log" && (LogLevel)c.GetArguments()[0]! == LogLevel.Warning);
    }

    [Fact]
    public async Task Get_fields_data_from_cacheKey_redis()
    {
        var fields = _fixture.CreateMany<string>().ToArray();
        var expectedValues = fields.Select(k => _fixture.Create<string>()).ToArray();
        var expected = new Dictionary<string, string?>();
        for (var i = 0; i < fields.Length; i++)
        {
            expected.Add(fields[i], expectedValues[i]);
        }

        _database.HashGetAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.PreferMaster)
            .Returns([.. expectedValues.Select(e => (RedisValue)JsonConvert.SerializeObject(e)), RedisValue.Null]);

        var actual = await Sut.GetAsync<string>(_cacheKey, fields, token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeEquivalentTo(expected);
    }

    [Fact]
    public async Task Get_fields_data_from_cacheKey_redis_exception()
    {
        var fields = _fixture.CreateMany<string>().ToArray();
        RedisValue[] redisFields = [.. fields.Select(k => (RedisValue)k), "_tags_"];
        _database.HashGetAsync(_redisKey, Arg.Is<RedisValue[]>(request => request.SequenceEqual(redisFields)), CommandFlags.PreferMaster)
            .ThrowsAsync<Exception>();

        var actual = await Sut.GetAsync<string>(_cacheKey, fields, token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeEmpty();
    }

    [Fact]
    public async Task Hash_multi_field_get_does_not_emit_dependency_by_default()
    {
        var fields = _fixture.CreateMany<string>().ToArray();
        _database.HashGetAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.PreferMaster)
            .Returns([.. fields.Select(f => (RedisValue)JsonConvert.SerializeObject(f)), RedisValue.Null]);

        await Sut.GetAsync<string>(_cacheKey, fields, token: testContextAccessor.Current.CancellationToken);

        ReadDeps.Should().BeEmpty();
    }

    [Fact]
    public async Task Hash_multi_field_get_emits_one_dependency_for_the_hash_key_when_opt_in()
    {
        _redisCacheOptions.KeyReadTelemetryEnabled = true;
        var fields = _fixture.CreateMany<string>().ToArray();
        _database.HashGetAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.PreferMaster)
            .Returns([.. fields.Select(f => (RedisValue)JsonConvert.SerializeObject(f)), RedisValue.Null]);

        await Sut.GetAsync<string>(_cacheKey, fields, token: testContextAccessor.Current.CancellationToken);

        ReadDeps.Should().ContainSingle(d => d.Data == _redisKey.ToString() && d.Success && d.ResultCode == "Hit");
    }

    [Fact]
    public async Task Hash_get_all_emits_one_dependency_for_the_hash_key_when_opt_in()
    {
        _redisCacheOptions.KeyReadTelemetryEnabled = true;
        var expected = _fixture.CreateMany<string>().ToDictionary(k => k, k => _fixture.Create<string?>());
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(c => [.. expected.Select(kv => new HashEntry(kv.Key, JsonConvert.SerializeObject(kv.Value)))]);

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        ReadDeps.Should().ContainSingle(d => d.Data == _redisKey.ToString() && d.Success && d.ResultCode == "Hit");
    }

    [Fact]
    public async Task ReadForAdoption_takes_the_fields_and_their_remaining_ttl_from_one_transaction()
    {
        var ttl = TimeSpan.FromMinutes(9);
        _transaction.HashGetAllAsync(_redisKey, CommandFlags.DemandMaster).Returns([new HashEntry("f", "\"snapshot\"")]);
        _transaction.KeyTimeToLiveAsync(_redisKey, CommandFlags.DemandMaster).Returns(ttl);
        _transaction.ExecuteAsync(CommandFlags.DemandMaster).Returns(true);
        // Two separate commands could pair the fields before a replacement with the lifetime after it.
        _database.HashGetAllAsync(_redisKey, Arg.Any<CommandFlags>()).Returns([new HashEntry("f", "\"replaced\"")]);
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(ttl);

        var entry = await Sut.ReadForAdoptionAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Value.Should().Equal(new Dictionary<string, string?> { ["f"] = "snapshot" });
        entry.Expiration.Should().BeCloseTo(Now.Add(ttl), TimeSpan.FromSeconds(5));
        await _transaction.Received(1).ExecuteAsync(CommandFlags.DemandMaster);
        await _database.DidNotReceive().HashGetAllAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().KeyTimeToLiveAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task ReadForAdoption_reports_a_failed_read_where_a_plain_read_answers_a_miss()
    {
        _transaction.HashGetAllAsync(_redisKey, CommandFlags.DemandMaster).Returns([new HashEntry("f", "\"snapshot\"")]);
        _transaction.KeyTimeToLiveAsync(_redisKey, CommandFlags.DemandMaster).Returns(TimeSpan.FromMinutes(9));
        _transaction.ExecuteAsync(CommandFlags.DemandMaster).Returns(Task.FromException<bool>(new RedisException("lost")));
        _database.HashGetAllAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(Task.FromException<HashEntry[]>(new RedisException("lost")));
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(Task.FromException<TimeSpan?>(new RedisException("lost")));

        var plain = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        var adoption = async () => await Sut.ReadForAdoptionAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        plain.Found.Should().BeFalse();
        await adoption.Should().ThrowAsync<RedisException>();
    }

    [Theory]
    [InlineData("\"value\"")]
    [InlineData("invalid JSON")]
    public async Task ReadSnapshot_reports_a_tagged_hash_as_unreadable_without_a_serializer_failure(string payload)
    {
        _transaction.HashGetAllAsync(_redisKey, CommandFlags.DemandMaster)
            .Returns([new HashEntry("f", payload), new HashEntry("_tags_", RedisValue.EmptyString)]);
        _transaction.ExecuteAsync(CommandFlags.DemandMaster).Returns(true);

        var snapshot = await Sut.ReadSnapshotAsync<string>(_cacheKey, policy: null, testContextAccessor.Current.CancellationToken);

        snapshot.Outcome.Should().Be(SnapshotOutcome.Unreadable);
        snapshot.Entry.Should().BeNull();
        _telemetry.Metrics.Should().NotContain(m => m.Name == "uipath.caching.serializer.unreadable");
        LoggedExceptionTypes.Should().BeEmpty();
    }

    [Fact]
    public async Task Get_no_fields_returns_cacheKey()
    {
        var fields = Array.Empty<string>();
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(c =>
            {
                return [];
            });

        await Sut.GetAsync<string>(_cacheKey, fields, token: testContextAccessor.Current.CancellationToken);
        await _database.Received(1).HashGetAllAsync(_redisKey, CommandFlags.PreferMaster);
    }

    [Fact]
    public async Task Get_all_data_from_cacheKey_redis()
    {
        var fields = _fixture.CreateMany<string>().ToArray();
        var expected = fields.ToDictionary(k => k, k => _fixture.Create<string?>());
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(c =>
            {
                var ret = expected.Select(kv => new HashEntry(kv.Key, JsonConvert.SerializeObject(kv.Value))).ToArray();
                return ret;
            });

        var actual = await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeEquivalentTo(expected);
    }

    [Fact]
    public async Task Get_all_data_from_cacheKey_redis_exception()
    {
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .ThrowsAsync<Exception>();

        var actual = await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeEmpty();
    }

    [Fact]
    public async Task Get_cache_entry_exception()
    {
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .ThrowsAsync<Exception>();

        var actual = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Value.Should().BeEmpty();
    }

    [Fact]
    public async Task Get_cache_entry_for_unknown_cacheKey()
    {
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(ci => false);

        var actual = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Value.Should().BeEmpty();
    }

    [Fact]
    public async Task Get_cache_entry_with_metadata_v7()
    {
        _version = new(7, 0);
        var expected = _fixture.Create<IDictionary<string, string?>>();
        var extendedProps = _fixture.Create<IDictionary<string, string?>>();
        var expireTime = Now.AddSeconds(1);

        var entries = expected.Select(kv => new HashEntry(kv.Key, JsonConvert.SerializeObject(kv.Value)))
            .Union([new HashEntry("_metadata_", JsonConvert.SerializeObject(extendedProps))])
            .ToArray();
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(ci => true);
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster).Returns(entries);
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns((TimeSpan?)TimeSpan.FromSeconds(1));
        var actual = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Value.Should().BeEquivalentTo(expected);
        actual.Expiration.Should().BeCloseTo(expireTime, TimeSpan.FromMilliseconds(1));
        _database.DidNotReceive().CreateTransaction();
    }

    [Fact]
    public async Task Get_cache_entry_keeps_the_read_script_when_the_acl_refuses_only_the_key_v7()
    {
        _version = new(7, 0);
        await MeetALargeHashAsync();
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM No permissions to access a key"));

        _ = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        _ = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        await _database.Received(2).ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().HashGetAllAsync(_redisKey, Arg.Any<CommandFlags>());
        _database.DidNotReceive().CreateTransaction();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RemoveFields_waits_for_a_single_HDEL_and_accepts_zero_deletions(bool succeeds)
    {
        var reply = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        _database.HashDeleteAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster).Returns(reply.Task);

        var removal = Sut.RemoveFieldsAsync<string>(_cacheKey, ["a"], testContextAccessor.Current.CancellationToken);
        removal.IsCompleted.Should().BeFalse();
        if (succeeds)
        {
            reply.SetResult(0);
        }
        else
        {
            reply.SetException(new RedisException("down"));
        }

        (await removal).Should().Be(succeeds);
        await _database.Received(1).HashDeleteAsync(_redisKey, Arg.Is<RedisValue[]>(fields => fields.Length == 2 && fields[0] == "a" && fields[1] == KnownFieldNames.VersionKey), CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task RemoveFields_sends_one_HDEL_per_batch_of_fields_with_the_write_count_in_each()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _database.HashDeleteAsync(_redisKey, Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>()).Returns(1L);
        var fields = Enumerable.Range(0, 7).Select(i => $"f{i}").ToArray();

        (await Sut.RemoveFieldsAsync<string>(_cacheKey, fields, testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        var removed = _database.ReceivedCalls()
            .Where(c => c.GetMethodInfo().Name == nameof(IDatabaseAsync.HashDeleteAsync))
            .Select(c => ((RedisValue[])c.GetArguments()[1]!).Select(f => (string)f!).ToArray())
            .ToArray();
        removed.Should().BeEquivalentTo([["f0", "f1", KnownFieldNames.VersionKey], ["f2", "f3", KnownFieldNames.VersionKey], ["f4", "f5", KnownFieldNames.VersionKey], new[] { "f6", KnownFieldNames.VersionKey }], o => o.WithStrictOrdering());
        _database.DidNotReceive().CreateTransaction();
    }

    [Fact]
    public async Task RemoveFields_is_false_when_a_batch_fails_and_never_removes_a_reserved_field()
    {
        _redisCacheOptions.HashFieldBatchSize = 2;
        Sut = null;
        _database.HashDeleteAsync(_redisKey, Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>()).Returns(Task.FromException<long>(new RedisException("down")));

        (await Sut.RemoveFieldsAsync<string>(_cacheKey, ["a", "b", "c"], testContextAccessor.Current.CancellationToken)).Should().BeFalse();

        var act = async () => await Sut.RemoveFieldsAsync<string>(_cacheKey, ["a", KnownFieldNames.MetadataKey], testContextAccessor.Current.CancellationToken);
        await act.Should().ThrowAsync<ArgumentException>().Where(e => e.Message.Contains("reserved"));
    }

    [Fact]
    public async Task A_replacement_of_many_fields_is_staged_in_chunks_and_renamed_over_the_key()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        _database.HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>()).Returns(Task.CompletedTask);
        _database.KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(true);
        _database.KeyRenameAsync(Arg.Any<RedisKey>(), Arg.Any<RedisKey>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await Sut.SetAsync(_cacheKey, values, TimeSpan.FromMinutes(5), policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        var sets = _transaction.ReceivedCalls().Concat(_database.ReceivedCalls()).Where(c => c.GetMethodInfo().Name == nameof(IDatabaseAsync.HashSetAsync)).ToArray();
        sets.Select(c => ((HashEntry[])c.GetArguments()[1]!).Length).Should().BeEquivalentTo([3, 3, 2]);
        sets.Select(c => (RedisKey)c.GetArguments()[0]!).Should().OnlyContain(k => k != _redisKey, "a replacement fills a staging key");
        await _database.Received(1).KeyRenameAsync(Arg.Is<RedisKey>(k => k != _redisKey), _redisKey, When.Always, CommandFlags.DemandMaster);
        _database.Received(3).CreateTransaction();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_merge_in_chunks_deletes_the_write_count_in_the_transaction_of_every_chunk(bool counted)
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        var chunks = new List<ITransaction>();
        _database.CreateTransaction(Arg.Any<object>()).Returns(_ =>
        {
            var chunk = Substitute.For<ITransaction>();
            chunk.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
            chunks.Add(chunk);
            return chunk;
        });
        var values = Enumerable.Range(0, 7).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        var options = new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace);

        var stored = counted
            ? (await Sut.SetVersionedAsync(_cacheKey, values, options, policy: null, new PeerFieldLimits(2, 1024), testContextAccessor.Current.CancellationToken)).Written
            : await Sut.SetAsync(_cacheKey, values, options, policy: null, token: testContextAccessor.Current.CancellationToken);

        stored.Should().BeTrue();
        chunks.Should().HaveCount(counted ? 4 : 3, "a counted merge counts once, after its chunks");
        foreach (var chunk in chunks.Take(3))
        {
            await chunk.Received(1).HashDeleteAsync(_redisKey, Arg.Is<RedisValue[]>(f => f.Contains(KnownFieldNames.VersionKey) && f.Contains(KnownFieldNames.TagsKey)), Arg.Any<CommandFlags>());
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_writes_in_one_transaction_that_requires_the_key_to_be_absent(bool committed)
    {
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(committed);
        // AutoFixture cannot build a ConditionResult, and the cache discards it.
        _transaction.AddCondition(Arg.Any<Condition>()).Returns((ConditionResult)null!);
        var values = new Dictionary<string, string?> { ["f"] = "v" };

        var written = await Sut.FillVersionedAsync(_cacheKey, values, new HashCacheEntryOptions(ExpireTime: Now.AddMinutes(5)), policy: null, new PeerFieldLimits(2, 1024), counted: true, testContextAccessor.Current.CancellationToken);

        written.Written.Should().Be(committed);
        written.Existed.Should().Be(!committed, "a transaction whose condition fails found the key held");
        _transaction.Received(1).AddCondition(Arg.Any<Condition>());
        var calls = _transaction.ReceivedCalls().Select(c => c.GetMethodInfo().Name).ToArray();
        calls.Should().Contain(nameof(IDatabaseAsync.HashSetAsync));
        await _database.DidNotReceive().KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_fill_whose_deadline_passed_deletes_nothing_a_peer_may_have_stored()
    {
        var values = new Dictionary<string, string?> { ["f"] = "v" };

        var written = await Sut.FillVersionedAsync(_cacheKey, values, new HashCacheEntryOptions(ExpireTime: Now.AddMinutes(-1)), policy: null, new PeerFieldLimits(2, 1024), counted: true, testContextAccessor.Current.CancellationToken);

        written.Written.Should().BeFalse();
        written.Existed.Should().BeFalse();
        await _database.DidNotReceive().KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        _database.DidNotReceive().CreateTransaction();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_write_that_ends_as_a_delete_answers_true_once_Redis_answered(bool existed)
    {
        _database.KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(existed);
        var values = new Dictionary<string, string?> { ["f"] = "v" };

        (await Sut.SetAsync(_cacheKey, values, new HashCacheEntryOptions(ExpireTime: Now.AddMinutes(-1)), policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        await _database.Received(1).KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_write_whose_deadline_passed_still_deletes_the_key()
    {
        var values = new Dictionary<string, string?> { ["f"] = "v" };

        await Sut.SetVersionedAsync(_cacheKey, values, new HashCacheEntryOptions(ExpireTime: Now.AddMinutes(-1)), policy: null, new PeerFieldLimits(2, 1024), testContextAccessor.Current.CancellationToken);

        await _database.Received(1).KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
    }
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_fill_of_many_fields_renames_the_staging_key_only_if_the_key_is_absent(bool renamed)
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        _database.KeyRenameAsync(Arg.Any<RedisKey>(), Arg.Any<RedisKey>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(renamed);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        var written = await Sut.FillVersionedAsync(_cacheKey, values, new HashCacheEntryOptions(ExpireTime: Now.AddMinutes(5), SetOption: HashCacheSetOption.HashReplace), policy: null, new PeerFieldLimits(2, 1024), counted: true, testContextAccessor.Current.CancellationToken);

        written.Written.Should().Be(renamed);
        written.Existed.Should().Be(!renamed);
        await _database.Received(1).KeyRenameAsync(Arg.Is<RedisKey>(k => k != _redisKey), _redisKey, When.NotExists, CommandFlags.DemandMaster);
        await _database.DidNotReceive().KeyRenameAsync(Arg.Any<RedisKey>(), Arg.Any<RedisKey>(), When.Always, Arg.Any<CommandFlags>());
        await _database.DidNotReceive().HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Theory]
    [InlineData(HashCacheSetOption.HashReplace)]
    [InlineData(HashCacheSetOption.KeyReplace)]
    public async Task Every_chunk_of_many_fields_sets_the_lifetime_of_the_key_it_writes(HashCacheSetOption setOption)
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");
        var deadline = Now.AddMinutes(5);

        (await Sut.SetAsync(_cacheKey, values, new HashCacheEntryOptions(ExpireTime: deadline, SetOption: setOption), policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        // Any chunk can be the one that creates the key: after a deadline passed between them, or after an earlier chunk failed.
        var calls = _transaction.ReceivedCalls().ToArray();
        calls.Where(c => c.GetMethodInfo().Name == nameof(IDatabaseAsync.HashSetAsync))
            .Select(c => ((HashEntry[])c.GetArguments()[1]!).Select(e => e.Name.ToString()).First()).Should().Equal("f0", "f3", "f6");
        var written = calls.Where(c => c.GetMethodInfo().Name == nameof(IDatabaseAsync.HashSetAsync)).Select(c => (RedisKey)c.GetArguments()[0]!).ToArray();
        var expiries = calls.Where(c => c.GetMethodInfo().Name == nameof(IDatabaseAsync.KeyExpireAsync)).ToArray();
        expiries.Select(c => (RedisKey)c.GetArguments()[0]!).Should().Equal(written);
        expiries.Select(c => c.GetArguments()[1]).Should().AllBeEquivalentTo((TimeSpan?)TimeSpan.FromMinutes(5));
        await _database.DidNotReceive().HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Every_chunk_of_a_merge_with_no_expiry_persists_the_key()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await Sut.SetAsync(_cacheKey, values, new HashCacheEntryOptions(ExpireTime: DateTimeOffset.MaxValue, SetOption: HashCacheSetOption.HashReplace), policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        var names = _transaction.ReceivedCalls().Select(c => c.GetMethodInfo().Name).ToArray();
        names.Count(n => n == nameof(IDatabaseAsync.HashSetAsync)).Should().Be(3);
        names.Count(n => n == nameof(IDatabaseAsync.KeyPersistAsync)).Should().Be(3);
        names.Should().NotContain(nameof(IDatabaseAsync.KeyExpireAsync));
        await _transaction.Received(3).KeyPersistAsync(_redisKey, CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task A_replacement_with_no_expiry_bounds_each_staged_chunk_and_persists_the_key_with_the_conditional_rename()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _transaction.AddCondition(Arg.Any<Condition>()).Returns((ConditionResult)null!);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await Sut.SetAsync(_cacheKey, values, DateTimeOffset.MaxValue, policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        var calls = _transaction.ReceivedCalls().ToArray();
        var staged = calls.Where(c => c.GetMethodInfo().Name == nameof(IDatabaseAsync.HashSetAsync)).Select(c => (RedisKey)c.GetArguments()[0]!).ToArray();
        staged.Should().HaveCount(3).And.OnlyContain(k => k != _redisKey);
        var expiries = calls.Where(c => c.GetMethodInfo().Name == nameof(IDatabaseAsync.KeyExpireAsync)).ToArray();
        expiries.Select(c => (RedisKey)c.GetArguments()[0]!).Should().Equal(staged);
        expiries.Select(c => c.GetArguments()[1]).Should().AllBeEquivalentTo((TimeSpan?)TimeSpan.FromMinutes(10), "a staging key a crash leaves behind expires on its own");
        await _transaction.Received(1).KeyRenameAsync(staged[0], _redisKey, When.Always, CommandFlags.DemandMaster);
        await _transaction.Received(1).KeyPersistAsync(_redisKey, CommandFlags.DemandMaster);
        _transaction.Received(1).AddCondition(Arg.Any<Condition>());
    }

    [Fact]
    public async Task A_replacement_whose_deadline_passes_before_its_rename_leaves_the_key_gone_as_an_expired_write_does()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _database.KeyRenameAsync(Arg.Any<RedisKey>(), _redisKey, Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(_ =>
            {
                Now = Now.AddMinutes(2);
                return Task.FromException<bool>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR no such key"));
            });
        _database.KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(true);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await Sut.SetAsync(_cacheKey, values, Now.AddMinutes(1), policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        await _database.Received(1).KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster);
        _logger.ReceivedCalls().Where(c => c.GetMethodInfo().Name == "Log").Select(c => ((LogLevel)c.GetArguments()[0]!, c.GetArguments()[3]?.GetType()))
            .Should().Equal([(LogLevel.Debug, typeof(RedisServerException))], "the staging key expiring with the deadline is expected");
    }

    [Fact]
    public async Task An_expired_replacement_answers_true_when_the_key_was_gone_already_and_logs_why_the_rename_failed()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _database.KeyRenameAsync(Arg.Any<RedisKey>(), _redisKey, Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(_ =>
            {
                Now = Now.AddMinutes(2);
                return Task.FromException<bool>(new TimeoutException("rename"));
            });
        _database.KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(false);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await Sut.SetAsync(_cacheKey, values, Now.AddMinutes(1), policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeTrue("the key is gone, as an expired write leaves it");

        await _database.Received(1).KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster);
        _logger.ReceivedCalls().Where(c => c.GetMethodInfo().Name == "Log").Select(c => ((LogLevel)c.GetArguments()[0]!, c.GetArguments()[3]?.GetType()))
            .Should().Equal([(LogLevel.Warning, typeof(TimeoutException))], "a timeout is not the expected expired staging key");
    }

    [Fact]
    public async Task An_expired_replacement_whose_delete_fails_reports_the_rename_failure_not_the_delete()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _database.KeyRenameAsync(Arg.Any<RedisKey>(), _redisKey, Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(_ =>
            {
                Now = Now.AddMinutes(2);
                return Task.FromException<bool>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR no such key"));
            });
        _database.KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(Task.FromException<bool>(new InvalidOperationException("delete")));
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await Sut.SetAsync(_cacheKey, values, Now.AddMinutes(1), policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeFalse();

        LoggedExceptionTypes.Should().Equal([typeof(RedisServerException), typeof(InvalidOperationException), typeof(RedisServerException)], "the rename at debug, the delete, then the rename again as the write's failure");
    }

    [Fact]
    public async Task A_replacement_whose_rename_fails_at_its_deadline_fails_as_an_unexpired_one_does()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var deadline = Now.AddMinutes(1);
        _database.KeyRenameAsync(Arg.Any<RedisKey>(), _redisKey, Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(_ =>
            {
                Now = deadline;
                return Task.FromException<bool>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR no such key"));
            });
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await Sut.SetAsync(_cacheKey, values, deadline, policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeFalse("a write whose deadline is now is written, not deleted");

        await _database.DidNotReceive().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_replacement_whose_rename_fails_before_its_deadline_fails_and_leaves_the_key()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _database.KeyRenameAsync(Arg.Any<RedisKey>(), _redisKey, Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(Task.FromException<bool>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR no such key")));
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await Sut.SetAsync(_cacheKey, values, Now.AddMinutes(1), policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeFalse();

        await _database.DidNotReceive().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_chunk_whose_transaction_does_not_commit_fails_as_a_redis_error_not_a_cancellation()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(false);
        _transaction.HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>()).Returns(Task.FromCanceled(new CancellationToken(true)));
        _transaction.KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(Task.FromCanceled<bool>(new CancellationToken(true)));
        _database.HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>()).Returns(Task.CompletedTask);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await Sut.SetAsync(_cacheKey, values, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace), policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeFalse();

        _logger.ReceivedCalls().Where(c => c.GetMethodInfo().Name == "Log").Select(c => c.GetArguments()[3]?.GetType()).Should()
            .Equal([typeof(RedisException)], "a transaction that did not commit is a Redis failure, not a cancellation");
    }

    [Fact]
    public async Task A_failed_chunk_waits_for_the_chunks_in_flight_and_drops_the_staging_key()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        var inFlight = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>())
            .Returns(_ => Interlocked.Increment(ref calls) == 1 ? inFlight.Task : throw new ObjectDisposedException("multiplexer"));
        var values = Enumerable.Range(0, 11).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        var set = Sut.SetAsync(_cacheKey, values, TimeSpan.FromMinutes(5), policy: null, token: testContextAccessor.Current.CancellationToken).AsTask();

        set.IsCompleted.Should().BeFalse("the first chunk may still read the caller's buffers");
        inFlight.SetResult(true);
        (await set).Should().BeFalse();
        await _database.Received(1).KeyDeleteAsync(Arg.Is<RedisKey>(k => k != _redisKey), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().KeyRenameAsync(Arg.Any<RedisKey>(), Arg.Any<RedisKey>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_chunk_whose_transaction_does_not_commit_fails_as_a_redis_error_though_its_commands_faulted()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(false);
        _transaction.HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>()).Returns(_ => Task.FromException(new RedisCommandException("WRONGTYPE")));
        _transaction.KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(_ => Task.FromException<bool>(new RedisCommandException("WRONGTYPE")));
        _database.HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>()).Returns(Task.CompletedTask);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await Sut.SetAsync(_cacheKey, values, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace), policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeFalse();

        LoggedExceptionTypes.Should().Equal(typeof(RedisException));
    }

    [Fact]
    public async Task A_transaction_that_throws_rethrows_its_own_failure_and_leaves_none_of_its_commands_unobserved()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        var marker = $"queued-{Guid.NewGuid():N}";
        var unobserved = 0;
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs e)
        {
            if (e.Exception.Flatten().InnerExceptions.Any(x => x.Message == marker))
            {
                Interlocked.Increment(ref unobserved);
            }
        }

        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(_ => Task.FromException<bool>(new TimeoutException("exec")));
        _transaction.HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>()).Returns(_ => Task.FromException(new RedisException(marker)));
        _transaction.KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(_ => Task.FromException<bool>(new RedisException(marker)));
        _database.HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>()).Returns(Task.CompletedTask);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");
        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            (await Sut.SetAsync(_cacheKey, values, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace), policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeFalse();
            _transaction.ClearReceivedCalls();
            for (var i = 0; i < 3; i++)
            {
#pragma warning disable S1215 // The test needs the unobserved task exception to surface now.
                GC.Collect();
#pragma warning restore S1215
                GC.WaitForPendingFinalizers();
            }
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }

        LoggedExceptionTypes.Should().Equal(typeof(TimeoutException));
        Volatile.Read(ref unobserved).Should().Be(0);
    }

    [Fact]
    public async Task A_rename_that_does_not_commit_fails_the_replacement_and_drops_the_staging_key()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        var executes = 0;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(_ => Task.FromResult(Interlocked.Increment(ref executes) <= 3));
        _transaction.AddCondition(Arg.Any<Condition>()).Returns((ConditionResult)null!);
        _database.HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>()).Returns(Task.CompletedTask);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await Sut.SetAsync(_cacheKey, values, DateTimeOffset.MaxValue, policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeFalse();

        executes.Should().Be(4, "three chunks with their lifetime, then the conditional rename");
        LoggedExceptionTypes.Should().Equal(typeof(RedisException));
        await _database.Received(1).KeyDeleteAsync(Arg.Is<RedisKey>(k => k != _redisKey), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_failed_chunk_of_a_replacement_drops_the_staging_key_and_never_renames()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        var calls = 0;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>())
            .Returns(_ => Interlocked.Increment(ref calls) == 2 ? Task.FromException<bool>(new RedisException("down")) : Task.FromResult(true));
        _database.KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(true);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await Sut.SetAsync(_cacheKey, values, TimeSpan.FromMinutes(5), policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeFalse();

        await _database.DidNotReceive().KeyRenameAsync(Arg.Any<RedisKey>(), Arg.Any<RedisKey>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
        await _database.Received(1).KeyDeleteAsync(Arg.Is<RedisKey>(k => k != _redisKey), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_merge_of_many_fields_goes_in_chunks_straight_into_the_hash()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _database.HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>()).Returns(Task.CompletedTask);
        _database.KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(true);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await Sut.SetAsync(_cacheKey, values, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace), policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        var sets = _transaction.ReceivedCalls().Concat(_database.ReceivedCalls()).Where(c => c.GetMethodInfo().Name == nameof(IDatabaseAsync.HashSetAsync)).ToArray();
        sets.Select(c => ((HashEntry[])c.GetArguments()[1]!).Length).Should().BeEquivalentTo([3, 3, 2]);
        sets.Select(c => (RedisKey)c.GetArguments()[0]!).Should().OnlyContain(k => k == _redisKey);
        await _database.DidNotReceive().KeyRenameAsync(Arg.Any<RedisKey>(), Arg.Any<RedisKey>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_write_of_no_more_than_a_batch_of_fields_stays_one_transaction()
    {
        _redisCacheOptions.HashFieldBatchSize = 8;
        Sut = null;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        (await Sut.SetAsync(_cacheKey, values, TimeSpan.FromMinutes(5), policy: null, token: testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        _database.Received(1).CreateTransaction();
        await _database.DidNotReceive().KeyRenameAsync(Arg.Any<RedisKey>(), Arg.Any<RedisKey>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
    }

    [Theory]
    [InlineData(HashCacheSetOption.HashReplace)]
    [InlineData(HashCacheSetOption.KeyReplace)]
    public async Task A_chunked_write_whose_count_fails_after_the_chunks_landed_is_written_and_uncounted(HashCacheSetOption setOption)
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _transaction.HashIncrementAsync(Arg.Any<RedisKey>(), KnownFieldNames.VersionKey, 1, Arg.Any<CommandFlags>()).Returns(Task.FromException<long>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost")));
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        var written = await Sut.SetVersionedAsync(_cacheKey, values, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: setOption), policy: null, new PeerFieldLimits(2, 1024), testContextAccessor.Current.CancellationToken);

        written.Written.Should().BeTrue();
        written.Version.Should().Be(0);
    }

    [Theory]
    [InlineData(HashCacheSetOption.HashReplace, 0)]
    [InlineData(HashCacheSetOption.KeyReplace, 5)]
    public async Task A_chunked_merge_is_counted_but_reports_no_version(HashCacheSetOption setOption, long reported)
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(7);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        // AutoFixture cannot build a ConditionResult, and the cache discards it.
        _transaction.AddCondition(Arg.Any<Condition>()).Returns((ConditionResult)null!);
        _transaction.HashIncrementAsync(Arg.Any<RedisKey>(), KnownFieldNames.VersionKey, 1, Arg.Any<CommandFlags>()).Returns(5L);
        _database.KeyRenameAsync(Arg.Any<RedisKey>(), Arg.Any<RedisKey>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);
        var values = Enumerable.Range(0, 8).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        var written = await Sut.SetVersionedAsync(_cacheKey, values, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: setOption), policy: null, new PeerFieldLimits(2, 1024), testContextAccessor.Current.CancellationToken);

        written.Written.Should().BeTrue();
        written.Version.Should().Be(reported, "another write can come between the chunks of a merge and its count");
        await _transaction.Received(1).HashIncrementAsync(Arg.Any<RedisKey>(), KnownFieldNames.VersionKey, 1, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_subset_read_of_many_fields_is_split_into_batches_and_keeps_the_order()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        Sut = null;
        _database.HashGetAsync(_redisKey, Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(call => [.. call.ArgAt<RedisValue[]>(1).Select(f => f == "_tags_" ? RedisValue.Null : (RedisValue)JsonConvert.SerializeObject($"v-{f}"))]);
        var fields = Enumerable.Range(0, 7).Select(i => $"f{i}").ToArray();

        var actual = await Sut.GetAsync<string>(_cacheKey, fields, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().HaveCount(7);
        actual["f6"].Should().Be("v-f6");
        await _database.Received(4).HashGetAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.PreferMaster);
        await _database.Received(4).HashGetAsync(_redisKey, Arg.Is<RedisValue[]>(request => request.Length <= 3), CommandFlags.PreferMaster);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_named_read_with_a_batch_limit_of_one_fetches_each_field_with_the_tag(bool tagged)
    {
        _redisCacheOptions.HashFieldBatchSize = 1;
        _database.HashGetAsync(_redisKey, Arg.Is<RedisValue[]>(request => request.Length == 2 && request[1] == "_tags_"), CommandFlags.PreferMaster)
            .Returns(call => [call.Arg<RedisValue[]>()[0] == "a" ? "\"v\"" : RedisValue.Null, tagged ? RedisValue.EmptyString : RedisValue.Null]);

        var actual = await Sut.GetAsync<string>(_cacheKey, ["a", "missing"], policy: null, testContextAccessor.Current.CancellationToken);

        Dictionary<string, string?> expected = tagged ? [] : new() { ["a"] = "v", ["missing"] = null };
        actual.Should().BeEquivalentTo(expected);
        await _database.DidNotReceive().HashGetAllAsync(_redisKey, Arg.Any<CommandFlags>());
        await _database.Received(1).HashGetAsync(_redisKey, Arg.Is<RedisValue[]>(request => request.Length == 2 && request[0] == "a" && request[1] == "_tags_"), CommandFlags.PreferMaster);
        await _database.Received(1).HashGetAsync(_redisKey, Arg.Is<RedisValue[]>(request => request.Length == 2 && request[0] == "missing" && request[1] == "_tags_"), CommandFlags.PreferMaster);
    }

    [Fact]
    public async Task A_hash_too_large_for_one_read_is_read_by_pages()
    {
        _version = new(7, 0);
        await MeetALargeHashAsync();
        var expireTime = Now.AddSeconds(30);
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), CommandFlags.PreferMaster)
            .Returns(RedisResult.Create([RedisResult.Create((RedisValue)500L, ResultType.Integer), RedisResult.Create((RedisValue)expireTime.ToUnixTimeMilliseconds(), ResultType.Integer)]));
        _database.HashScanAsync(_redisKey, Arg.Any<RedisValue>(), 2, Arg.Any<long>(), Arg.Any<int>(), CommandFlags.PreferMaster)
            .Returns(Pages(Enumerable.Range(0, 5).Select(i => new HashEntry($"f{i}", JsonConvert.SerializeObject($"v{i}"))).Append(new HashEntry("f0", JsonConvert.SerializeObject("v0")))));

        var actual = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Value.Should().HaveCount(5);
        actual.Value!["f4"].Should().Be("v4");
        var sent = (RedisValue[])_database.ReceivedCalls().Single(c => c.GetMethodInfo().Name == nameof(IDatabaseAsync.ScriptEvaluateReadOnlyAsync)).GetArguments()[2]!;
        ((long)sent.Single()).Should().Be(20, "ten batches of two fields");
        actual.Expiration.Should().BeCloseTo(expireTime, TimeSpan.FromMilliseconds(1));
    }

    [Fact]
    public async Task Get_cache_entry_is_one_read_with_no_separate_existence_probe()
    {
        _version = new(7, 0);
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster).Returns([new HashEntry("f", JsonConvert.SerializeObject("v"))]);
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns((TimeSpan?)TimeSpan.FromSeconds(1));

        var actual = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Value.Should().ContainKey("f");
        await _database.DidNotReceive().KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        _database.ReceivedCalls().Select(c => c.GetMethodInfo().Name).Where(n => n.EndsWith("Async", StringComparison.Ordinal))
            .Should().Equal([nameof(IDatabaseAsync.KeyTimeToLiveAsync), nameof(IDatabaseAsync.HashGetAllAsync)], "a key that expires between the two is then a miss, not a hash without a TTL");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_hash_is_read_with_the_script_only_while_its_last_read_was_large(bool entry)
    {
        _version = new(7, 0);
        await MeetALargeHashAsync();
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), CommandFlags.PreferMaster)
            .Returns(RedisResult.Create([RedisResult.Create([(RedisValue)"f", JsonConvert.SerializeObject("script")]), RedisResult.Create((RedisValue)(-1L))]));
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster).Returns([new HashEntry("f", JsonConvert.SerializeObject("pair"))]);

        (await ReadAsync()).Should().Be("script", "the last read was large");
        (await ReadAsync()).Should().Be("pair", "the hash is small again");
        (await ReadAsync()).Should().Be("pair");

        async Task<string?> ReadAsync() => entry
            ? (await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken)).Value!["f"]
            : (await Sut.GetAsync<string>(_cacheKey, policy: null, testContextAccessor.Current.CancellationToken))["f"];
    }

    [Theory]
    [InlineData("write")]
    [InlineData("refresh")]
    public async Task A_write_retried_after_its_commit_failed_sends_a_new_transaction(string path)
    {
        var token = testContextAccessor.Current.CancellationToken;
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new RetryOnceResiliencePipeline());
        var first = Substitute.For<ITransaction>();
        var second = Substitute.For<ITransaction>();
        first.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(Task.FromException<bool>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost", null, CommandStatus.Sent)));
        second.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _database.CreateTransaction().Returns(first, second);

        var done = path == "write"
            ? await Sut.SetAsync(_cacheKey, new Dictionary<string, string?> { ["a"] = "1" }, TimeSpan.FromMinutes(5), token)
            : await Sut.RefreshAsync<string>(_cacheKey, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), Metadata: new Dictionary<string, string?> { ["m"] = "1" }), policy: null, token);

        done.Should().BeTrue();
        await first.Received(1).ExecuteAsync(Arg.Any<CommandFlags>());
        await second.Received(1).ExecuteAsync(Arg.Any<CommandFlags>());
        second.ReceivedCalls().Should().Contain(static call => call.GetMethodInfo().Name == nameof(ITransaction.HashSetAsync), "the retry queues its own write: executing the first transaction again would send nothing and answer true");
    }

    [Fact]
    public async Task Removing_a_tagged_hash_retried_after_its_commit_failed_sends_a_new_transaction()
    {
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new RetryOnceResiliencePipeline());
        _database.HashGetAllAsync(_redisKey, Arg.Any<CommandFlags>()).Returns([new HashEntry("a", "\"1\""), new HashEntry(KnownFieldNames.TagsKey, "t")]);
        var first = Substitute.For<ITransaction>();
        var second = Substitute.For<ITransaction>();
        first.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(Task.FromException<bool>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost", null, CommandStatus.Sent)));
        second.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _database.CreateTransaction().Returns(first, second);

        var removed = await Sut.RemoveIfUnreadableAsync<string>(_cacheKey, policy: null, testContextAccessor.Current.CancellationToken);

        removed.Should().BeTrue();
        await first.Received(1).ExecuteAsync(Arg.Any<CommandFlags>());
        await second.Received(1).ExecuteAsync(Arg.Any<CommandFlags>());
        await second.Received(1).KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task A_counted_write_retried_after_its_commit_failed_reports_the_version_the_retry_counted()
    {
        var (first, second) = RetriedTransactions();
        first.HashIncrementAsync(_redisKey, KnownFieldNames.VersionKey, 1, CommandFlags.DemandMaster).Returns(5L);
        second.HashIncrementAsync(_redisKey, KnownFieldNames.VersionKey, 1, CommandFlags.DemandMaster).Returns(7L);

        var written = await Sut.SetVersionedAsync(_cacheKey, new Dictionary<string, string?> { ["a"] = "1" }, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5)), policy: null, new PeerFieldLimits(8, 1024), testContextAccessor.Current.CancellationToken);

        written.Written.Should().BeTrue();
        written.Version.Should().Be(7, "the count of the attempt that committed answers");
    }

    [Fact]
    public async Task A_routed_fill_retried_after_its_commit_failed_queues_its_conditions_on_the_retry()
    {
        var (first, second) = RetriedTransactions();

        var written = await Sut.FillForRoutingAsync(_cacheKey, new Dictionary<string, string?> { ["a"] = "1" }, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5)), policy: null, testContextAccessor.Current.CancellationToken);

        written.Written.Should().BeTrue();
        first.Received(3).AddCondition(Arg.Any<Condition>());
        second.Received(3).AddCondition(Arg.Any<Condition>());
        second.ReceivedCalls().Should().Contain(static call => call.GetMethodInfo().Name == nameof(ITransaction.HashIncrementAsync), "the retry counts its own write");
    }

    [Fact]
    public async Task A_counted_write_whose_commit_answers_later_reports_its_version()
    {
        var exec = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(exec.Task);
        _transaction.HashIncrementAsync(_redisKey, KnownFieldNames.VersionKey, 1, CommandFlags.DemandMaster).Returns(3L);

        var writing = Sut.SetVersionedAsync(_cacheKey, new Dictionary<string, string?> { ["a"] = "1" }, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5)), policy: null, new PeerFieldLimits(8, 1024), testContextAccessor.Current.CancellationToken).AsTask();
        writing.IsCompleted.Should().BeFalse();
        exec.SetResult(true);
        var written = await writing;

        written.Written.Should().BeTrue();
        written.Version.Should().Be(3);
    }

    [Theory]
    [InlineData("write")]
    [InlineData("refresh")]
    public async Task A_retry_sends_the_life_left_when_it_is_built(string path)
    {
        var (first, second) = RetriedTransactions(() => _time.Advance(TimeSpan.FromMinutes(2)));

        (await WriteOrRefreshAsync(path)).Should().BeTrue();

        await first.Received(1).KeyExpireAsync(_redisKey, TimeSpan.FromMinutes(5), Arg.Any<CommandFlags>());
        await second.Received(1).KeyExpireAsync(_redisKey, TimeSpan.FromMinutes(3), Arg.Any<CommandFlags>());
    }

    [Theory]
    [InlineData("write")]
    [InlineData("refresh")]
    public async Task A_retry_after_the_life_ran_out_sends_nothing_and_answers_false(string path)
    {
        RetriedTransactions(() => _time.Advance(TimeSpan.FromMinutes(6)));

        (await WriteOrRefreshAsync(path)).Should().BeFalse();

        _database.Received(1).CreateTransaction(Arg.Any<object?>());
    }

    [Fact]
    public async Task A_refresh_without_metadata_retried_while_nulls_are_cached_writes_the_marker_again()
    {
        _redisCacheOptions.CacheNullValues = true;
        var (_, second) = RetriedTransactions();

        (await Sut.RefreshAsync<string>(_cacheKey, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5)), policy: null, testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        second.Received(1).AddCondition(Arg.Any<Condition>());
        await second.Received(1).HashSetAsync(_redisKey, Arg.Is<HashEntry[]>(static entries => entries.Length == 1 && entries[0].Name == KnownFieldNames.MetadataKey && entries[0].Value == RedisValue.EmptyString), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Get_cache_entry_sends_the_pair_again_when_the_read_is_retried()
    {
        _pipelineProvider.Get(ResiliencePipelineNames.Read).Returns(new RetryOnceResiliencePipeline());
        var expected = _fixture.Create<IDictionary<string, string?>>();
        var entries = expected.Select(kv => new HashEntry(kv.Key, JsonConvert.SerializeObject(kv.Value))).ToArray();
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster).Returns(true);
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster).Returns(Task.FromException<HashEntry[]>(new RedisException("lost")), Task.FromResult(entries));
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns(Task.FromException<TimeSpan?>(new RedisException("lost")), Task.FromResult<TimeSpan?>(TimeSpan.FromMinutes(15)));

        var actual = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Value.Should().BeEquivalentTo(expected);
    }

    [Fact]
    public async Task Get_cache_entry_with_read_scripts_off_sends_an_hgetall_and_a_pttl_and_no_transaction_v7()
    {
        _version = new(7, 0);
        _redisCacheOptions.ReadScriptsEnabled = false;
        var expected = _fixture.Create<IDictionary<string, string?>>();
        var entries = expected.Select(kv => new HashEntry(kv.Key, JsonConvert.SerializeObject(kv.Value))).ToArray();
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster).Returns(true);
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster).Returns(entries);
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns((TimeSpan?)TimeSpan.FromMinutes(5));

        var actual = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Value.Should().BeEquivalentTo(expected);
        actual.Expiration.Should().Be(_clock.UtcNow.AddMinutes(5));
        _database.DidNotReceive().CreateTransaction();
        await _database.DidNotReceive().ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Get_cache_entry_metadata_v6()
    {
        _version = new(6, 0);
        var expected = _fixture.Create<IDictionary<string, string?>>();
        var extendedProps = _fixture.Create<IDictionary<string, string?>>();
        var expireTime = _fixture.Create<TimeSpan>();

        var entries =
            new[] { new HashEntry("_metadata_", JsonConvert.SerializeObject(extendedProps)) }
            .Union(expected.Select(kv => new HashEntry(kv.Key, JsonConvert.SerializeObject(kv.Value))))
            .ToArray();
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_ => true);
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(entries);
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns((TimeSpan?)expireTime);
        var actual = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Value.Should().BeEquivalentTo(expected);
    }

    [Fact]
    public async Task GetOrAdd_generator_not_called()
    {
        var fields = _fixture.CreateMany<string>().ToArray();
        var expected = fields.ToDictionary(k => k, k => _fixture.Create<string>());
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(c =>
            {
                var ret = expected.Select(kv => new HashEntry(kv.Key, JsonConvert.SerializeObject(kv.Value))).ToArray();
                return ret;
            });
        var generatorCalled = false;
        Task<IDictionary<string, string?>> Generator(CancellationToken token)
        {
            generatorCalled = true;
            return Task.FromResult(fields.ToDictionary(k => k, k => _fixture.Create<string>()) as IDictionary<string, string?>);
        }

        var actual = await Sut.GetOrAddAsync(_cacheKey, Generator, TimeSpan.FromMinutes(5), token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeEquivalentTo(expected);
        generatorCalled.Should().BeFalse();
    }

    [Fact]
    public async Task GetOrAdd_generator_no_expiration()
    {
        var fields = _fixture.CreateMany<string>().ToArray();
        var expected = fields.ToDictionary(k => k, k => _fixture.Create<string>());
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(c =>
            {
                var ret = expected.Select(kv => new HashEntry(kv.Key, JsonConvert.SerializeObject(kv.Value))).ToArray();
                return ret;
            });
        var generatorCalled = false;
        Task<IDictionary<string, string?>> Generator(CancellationToken token)
        {
            generatorCalled = true;
            return Task.FromResult(fields.ToDictionary(k => k, k => _fixture.Create<string>()) as IDictionary<string, string?>);
        }

        var actual = await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<IDictionary<string, string?>>>)Generator, (CachePolicy?)null, testContextAccessor.Current.CancellationToken);
        actual.Should().BeEquivalentTo(expected);
        generatorCalled.Should().BeFalse();
    }

    [Fact]
    public async Task GetOrAdd_generator_called()
    {
        var entries = _fixture.CreateMany<HashEntry>().ToArray();
        IDictionary<string, string?> expected = entries.ToDictionary(k => k.Name.ToString(), k => (string?)k.Value);
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(c =>
            {
                return [];
            });
        var generatorCalled = false;
        Task<IDictionary<string, string?>> Generator(CancellationToken _)
        {
            generatorCalled = true;
            return Task.FromResult(expected);
        }
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var actual = await Sut.GetOrAddAsync(_cacheKey, Generator, TimeSpan.FromMinutes(5), token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeEquivalentTo(expected);
        _database.Received(1).CreateTransaction();
        await _transaction.Received(1).HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget);
        generatorCalled.Should().BeTrue();
    }

    [Fact]
    public async Task GetOrAdd_stateful_generator_receives_its_state_on_a_miss_and_is_stored()
    {
        var token = testContextAccessor.Current.CancellationToken;
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster).Returns([]);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        var actual = await ((IHashCache)Sut).GetOrAddAsync<string, string>(_cacheKey, "state", static (state, _) => Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?> { ["f"] = state }), TimeSpan.FromMinutes(5), policy: null, token);

        actual["f"].Should().Be("state");
        await _transaction.Received(1).HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget);
    }

    [Fact]
    public async Task GetOrAdd_stateful_span_key_generator_receives_its_state_and_does_not_run_on_a_hit()
    {
        var token = testContextAccessor.Current.CancellationToken;
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster).Returns([]);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        var miss = await SpanGetOrAdd("state", static (state, _) => Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?> { ["f"] = state }));

        miss["f"].Should().Be("state");
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster).Returns([new HashEntry("f", JsonConvert.SerializeObject("cached"))]);
        var hit = await SpanGetOrAdd("other", static (_, _) => throw new InvalidOperationException("the generator ran on a hit"));
        hit["f"].Should().Be("cached");

        ValueTask<IDictionary<string, string?>> SpanGetOrAdd(string state, Func<string, CancellationToken, Task<IDictionary<string, string?>>> generator) =>
        ((IHashCache)Sut).GetOrAddAsync<string, string>($"{_cacheKey}", state, generator, (CachePolicy?)null, token);
    }

    [Fact]
    public async Task Span_field_metadata_and_expiry_reads_answer_as_the_key_reads_do()
    {
        var token = testContextAccessor.Current.CancellationToken;
        _version = new(7, 0);
        string[] fields = ["a", "b"];
        var metadata = new Dictionary<string, string?> { ["m"] = "1" };
        var deadline = Now.AddMinutes(5);
        _database.HashGetAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.PreferMaster)
            .Returns([JsonConvert.SerializeObject("va"), RedisValue.Null, RedisValue.Null]);
        _database.HashGetAsync(_redisKey, (RedisValue)KnownFieldNames.MetadataKey, CommandFlags.PreferMaster)
            .Returns(_ => (RedisValue)JsonConvert.SerializeObject(metadata));
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(TimeSpan.FromMinutes(3));
        _database.KeyExpireTimeAsync(_redisKey, Arg.Any<CommandFlags>()).Returns((DateTime?)deadline.UtcDateTime);

        (await ((IHashCache)Sut).GetAsync<string>($"{Key()}", fields, null, token)).Should().BeEquivalentTo(await ((IHashCache)Sut).GetAsync<string>(_cacheKey, fields, null, token)).And.ContainKey("a");
        (await ((IHashCache)Sut).GetMetadataAsync<string>($"{Key()}", token)).Should().BeEquivalentTo(await ((IHashCache)Sut).GetMetadataAsync<string>(_cacheKey, token)).And.BeEquivalentTo(metadata);
        (await ((IHashCache)Sut).TimeToLiveAsync<string>($"{Key()}", token)).Should().Be(await ((IHashCache)Sut).TimeToLiveAsync<string>(_cacheKey, token)).And.Be(TimeSpan.FromMinutes(3));
        (await ((IHashCache)Sut).ExpireTimeAsync<string>($"{Key()}", token)).Should().Be(await ((IHashCache)Sut).ExpireTimeAsync<string>(_cacheKey, token)).And.NotBeNull();

        _database.HashGetAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.PreferMaster).Returns([RedisValue.Null, RedisValue.Null, RedisValue.Null]);
        _database.HashGetAsync(_redisKey, (RedisValue)KnownFieldNames.MetadataKey, CommandFlags.PreferMaster).Returns(_ => RedisValue.Null);
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>()).Returns((TimeSpan?)null);
        _database.KeyExpireTimeAsync(_redisKey, Arg.Any<CommandFlags>()).Returns((DateTime?)null);

        (await ((IHashCache)Sut).GetAsync<string>($"{Key()}", fields, null, token)).Should().BeEquivalentTo(await ((IHashCache)Sut).GetAsync<string>(_cacheKey, fields, null, token));
        (await ((IHashCache)Sut).GetMetadataAsync<string>($"{Key()}", token)).Should().BeNull();
        (await ((IHashCache)Sut).TimeToLiveAsync<string>($"{Key()}", token)).Should().BeNull();
        (await ((IHashCache)Sut).ExpireTimeAsync<string>($"{Key()}", token)).Should().BeNull();

        string Key() => _cacheKey.ToString();
    }

    [Fact]
    public async Task GetOrAdd_stateful_policy_FactoryTimeout_cancels_slow_generator()
    {
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster).Returns([]);
        var policy = new CachePolicy { FactoryTimeout = TimeSpan.FromMilliseconds(50) };

        async Task<IDictionary<string, string?>> Act() => await ((IHashCache)Sut).GetOrAddAsync<string, int>(_cacheKey, 1, SlowGenerator, policy, testContextAccessor.Current.CancellationToken);

        var running = Act();
        await _time.WaitForTimerAsync(testContextAccessor.Current.CancellationToken);
        _time.Advance(TimeSpan.FromMilliseconds(50));
        await ((Func<Task>)(() => running)).Should().ThrowAsync<TimeoutException>();

        static async Task<IDictionary<string, string?>> SlowGenerator(int state, CancellationToken ct)
        {
            await new TaskCompletionSource().Task.WaitAsync(ct);
            return new Dictionary<string, string?>();
        }
    }

    [Theory]
    [InlineData(HashCacheSetOption.KeyReplace)]
    [InlineData(HashCacheSetOption.HashReplace)]
    public async Task GetOrAdd_generator_called_hashCacheSetOption(HashCacheSetOption hashCacheSetOption)
    {
        var entries = _fixture.CreateMany<HashEntry>().ToArray();
        IDictionary<string, string?> expected = entries.ToDictionary(k => k.Name.ToString(), k => (string?)k.Value);
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(c =>
            {
                return [];
            });
        var generatorCalled = false;
        Task<IDictionary<string, string?>> Generator(CancellationToken _)
        {
            generatorCalled = true;
            return Task.FromResult(expected);
        }
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var actual = await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<IDictionary<string, string?>>>)Generator, expiration: _clock.UtcNow.AddDays(1), setOption: hashCacheSetOption, token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeEquivalentTo(expected);
        _database.Received().CreateTransaction();
        await _transaction.Received(1).HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget);
        generatorCalled.Should().BeTrue();
    }

    [Fact]
    public async Task GetOrAdd_generator_called_empty_result()
    {
        IDictionary<string, string?> expected = new Dictionary<string, string?>();
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(c =>
            {
                return [];
            });
        var generatorCalled = false;
        Task<IDictionary<string, string?>> Generator(CancellationToken _)
        {
            generatorCalled = true;
            return Task.FromResult(expected);
        }
        var actual = await Sut.GetOrAddAsync(_cacheKey, Generator, TimeSpan.FromMinutes(5), token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeEquivalentTo(expected);
        _database.Received(0).CreateTransaction();
        await _transaction.Received(0).HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget);
        await _database.Received(1).KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster);
        generatorCalled.Should().BeTrue();
    }

    [Fact]
    public async Task GetOrAdd_returns_empty_dict_without_invoking_generator_when_only_metadata_marker_present()
    {
        _redisCacheOptions.CacheNullValues = true;
        Sut = null;
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_ => [new HashEntry(KnownFieldNames.MetadataKey, RedisValue.EmptyString)]);
        var generatorCalled = false;
        Task<IDictionary<string, string?>> Generator(CancellationToken _)
        {
            generatorCalled = true;
            return Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?> { ["fresh"] = "v" });
        }

        var actual = await Sut.GetOrAddAsync(_cacheKey, Generator, TimeSpan.FromMinutes(5), token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEmpty();
        generatorCalled.Should().BeFalse();
    }

    [Fact]
    public async Task Hash_get_all_with_only_metadata_marker_is_a_hit_when_CacheNullValues_on()
    {
        _redisCacheOptions.CacheNullValues = true;
        _redisCacheOptions.KeyReadTelemetryEnabled = true;
        Sut = null;
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_ => [new HashEntry(KnownFieldNames.MetadataKey, RedisValue.EmptyString)]);

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        ReadDeps.Should().ContainSingle(d => d.Data == _redisKey.ToString() && d.ResultCode == "Hit");
    }

    [Fact]
    public async Task Hash_get_all_with_only_system_fields_is_a_miss_when_CacheNullValues_off()
    {
        _redisCacheOptions.CacheNullValues = false;
        _redisCacheOptions.KeyReadTelemetryEnabled = true;
        Sut = null;
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_ => [new HashEntry(KnownFieldNames.MetadataKey, RedisValue.EmptyString)]);

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        ReadDeps.Should().ContainSingle(d => d.Data == _redisKey.ToString() && d.ResultCode == "Miss");
    }

    [Fact]
    public async Task Hash_get_all_with_only_empty_sentinel_field_is_a_miss_when_CacheNullValues_off()
    {
        _redisCacheOptions.CacheNullValues = false;
        _redisCacheOptions.KeyReadTelemetryEnabled = true;
        Sut = null;
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_ => [new HashEntry("f1", RedisValue.EmptyString)]);

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        ReadDeps.Should().ContainSingle(d => d.Data == _redisKey.ToString() && d.ResultCode == "Miss");
    }

    [Fact]
    public async Task Hash_get_all_with_only_empty_sentinel_field_is_a_hit_when_CacheNullValues_on()
    {
        _redisCacheOptions.CacheNullValues = true;
        _redisCacheOptions.KeyReadTelemetryEnabled = true;
        Sut = null;
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_ => [new HashEntry("f1", RedisValue.EmptyString)]);

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        ReadDeps.Should().ContainSingle(d => d.Data == _redisKey.ToString() && d.ResultCode == "Hit");
    }

    [Fact]
    public void Decoding_peer_fields_hands_each_cache_its_own_copy_of_the_event_bytes()
    {
        _fixture.Inject<ISerializerProxy<byte[]>>(new RawByteSerializerProxy());
        byte[] shared = [1, 2, 3];
        var encoded = new Dictionary<string, byte[]?> { ["a"] = shared };

        Sut.TryDecodeFields<byte[]>(encoded, policy: null, out var first).Should().BeTrue();
        Sut.TryDecodeFields<byte[]>(encoded, policy: null, out var second).Should().BeTrue();

        first!["a"].Should().Equal(shared).And.NotBeSameAs(shared);
        second!["a"].Should().NotBeSameAs(first["a"]).And.NotBeSameAs(shared);
    }

    [Fact]
    public async Task Set_asks_a_memory_serializer_for_memory_instead_of_an_array()
    {
        var serializer = new RecordingRawSerializer();
        _fixture.Inject<ISerializerProxy<byte[]>>(serializer);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        HashEntry[]? captured = null;
        _transaction.HashSetAsync(_redisKey, Arg.Do<HashEntry[]>(h => captured = h), Arg.Any<CommandFlags>())
            .Returns(Task.CompletedTask);
        var payload = new byte[] { 1, 2, 3 };
        var fields = new Dictionary<string, ReadOnlyMemory<byte>> { ["data"] = payload };

        await Sut.SetAsync(_cacheKey, fields, TimeSpan.FromMinutes(1), policy: null, token: testContextAccessor.Current.CancellationToken);

        serializer.MemoryCalls.Should().Be(1);
        serializer.ArrayCalls.Should().Be(0, "the memory member is the whole path; no array is materialized");
        captured.Should().NotBeNull();
        ((byte[]?)captured![0].Value).Should().Equal(payload);
    }

    [Fact]
    public async Task Set_uses_the_array_member_of_a_serializer_without_memory()
    {
        var serializer = Substitute.For<ISerializerProxy<byte[]>>();
        serializer.Serialize(Arg.Any<object?>()).Returns([7]);
        _fixture.Inject(serializer);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        await Sut.SetAsync(_cacheKey, new Dictionary<string, string?> { ["f"] = "v" }, TimeSpan.FromMinutes(1), policy: null, token: testContextAccessor.Current.CancellationToken);

        serializer.Received(1).Serialize("v");
    }

    [Fact]
    public async Task GetOrAdd_empty_result_with_CacheNullValues_writes_metadata_marker()
    {
        _redisCacheOptions.CacheNullValues = true;
        IDictionary<string, string?> generated = new Dictionary<string, string?>();
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_ => []);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        HashEntry[]? captured = null;
        _transaction.HashSetAsync(_redisKey, Arg.Do<HashEntry[]>(h => captured = h), Arg.Any<CommandFlags>())
            .Returns(Task.CompletedTask);

        var actual = await Sut.GetOrAddAsync(_cacheKey, _ => Task.FromResult(generated), TimeSpan.FromMinutes(5), token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEmpty();
        captured.Should().NotBeNull();
        captured!.Should().ContainSingle()
            .Which.Name.Should().Be((RedisValue)KnownFieldNames.MetadataKey);
        captured[0].Value.Length().Should().Be(0, "the marker keeps the hash alive in Redis without carrying user metadata");
        await _database.DidNotReceive().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetOrAdd_empty_result_without_CacheNullValues_deletes_key()
    {
        _redisCacheOptions.CacheNullValues = false;
        IDictionary<string, string?> generated = new Dictionary<string, string?>();
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_ => []);

        var actual = await Sut.GetOrAddAsync(_cacheKey, _ => Task.FromResult(generated), TimeSpan.FromMinutes(5), token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEmpty();
        await _database.Received().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Theory]
    [InlineData("_metadata_")]
    [InlineData("_anything_")]
    [InlineData("_x_")]
    [InlineData("_tags_")]
    public async Task SetAsync_rejects_reserved_field_name_pattern(string reservedName)
    {
        var values = new Dictionary<string, string?> { [reservedName] = "v" };
        Func<Task> act = async () => await Sut.SetAsync(_cacheKey, values, policy: null, token: testContextAccessor.Current.CancellationToken);
        await act.Should().ThrowAsync<ArgumentException>()
            .Where(e => e.Message.Contains("reserved"));
    }

    [Fact]
    public async Task GetCacheEntry_marker_only_hash_returns_miss_when_CacheNullValues_false()
    {
        _redisCacheOptions.CacheNullValues = false;
        Sut = null;
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster).Returns(_ => true);
        _transaction.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns([new HashEntry(KnownFieldNames.MetadataKey, RedisValue.EmptyString)]);
        _transaction.KeyExpireTimeAsync(_redisKey, CommandFlags.PreferMaster).Returns((DateTime?)Now.AddMinutes(5).UtcDateTime);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        var actual = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Found.Should().BeFalse();
    }

    [Fact]
    public async Task GetCacheEntry_marker_only_hash_returns_hit_when_CacheNullValues_true()
    {
        _redisCacheOptions.CacheNullValues = true;
        Sut = null;
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster).Returns(_ => true);
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns([new HashEntry(KnownFieldNames.MetadataKey, RedisValue.EmptyString)]);
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns((TimeSpan?)TimeSpan.FromMinutes(5));

        var actual = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Found.Should().BeTrue();
        actual.Value.Should().BeEmpty();
    }

    [Fact]
    public async Task GetCacheEntry_legacy_nonempty_metadata_only_hash_returns_miss_when_CacheNullValues_true()
    {
        _redisCacheOptions.CacheNullValues = true;
        Sut = null;
        var legacyMetadata = _serializer.Serialize(new Dictionary<string, string?> { ["legacy"] = "v" });
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster).Returns(_ => true);
        _transaction.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns([new HashEntry(KnownFieldNames.MetadataKey, legacyMetadata)]);
        _transaction.KeyExpireTimeAsync(_redisKey, CommandFlags.PreferMaster).Returns((DateTime?)Now.AddMinutes(5).UtcDateTime);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        var actual = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Found.Should().BeFalse("only Length==0 _metadata_ is the cached-empty sentinel; legacy hashes containing non-empty _metadata_ with no user fields must remain misses to avoid being reinterpreted on opt-in");
    }

    [Fact]
    public async Task GetOrAdd_legacy_nonempty_metadata_only_hash_runs_generator_when_CacheNullValues_true()
    {
        _redisCacheOptions.CacheNullValues = true;
        Sut = null;
        var legacyMetadata = _serializer.Serialize(new Dictionary<string, string?> { ["legacy"] = "v" });
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_ => [new HashEntry(KnownFieldNames.MetadataKey, legacyMetadata)]);
        var generatorCalled = false;
        Task<IDictionary<string, string?>> Generator(CancellationToken _)
        {
            generatorCalled = true;
            return Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?> { ["fresh"] = "v" });
        }

        await Sut.GetOrAddAsync(_cacheKey, Generator, TimeSpan.FromMinutes(5), token: testContextAccessor.Current.CancellationToken);

        generatorCalled.Should().BeTrue("only Length==0 _metadata_ is the cached-empty sentinel in the GetOrAdd probe path; legacy non-empty _metadata_-only hashes must remain misses");
    }

    [Fact]
    public async Task GetOrAdd_marker_only_hash_runs_generator_when_CacheNullValues_false()
    {
        _redisCacheOptions.CacheNullValues = false;
        Sut = null;
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_ => [new HashEntry(KnownFieldNames.MetadataKey, RedisValue.EmptyString)]);
        var generated = new Dictionary<string, string?> { ["k"] = "v" };
        bool generatorCalled = false;
        Task<IDictionary<string, string?>> Generator(CancellationToken _)
        {
            generatorCalled = true;
            return Task.FromResult<IDictionary<string, string?>>(generated);
        }

        var actual = await Sut.GetOrAddAsync(_cacheKey, Generator, TimeSpan.FromMinutes(5), token: testContextAccessor.Current.CancellationToken);

        generatorCalled.Should().BeTrue();
        actual.Should().BeEquivalentTo(generated);
    }

    [Fact]
    public async Task SetAsync_empty_with_metadata_and_CacheNullValues_false_removes()
    {
        _redisCacheOptions.CacheNullValues = false;
        Sut = null;
        var metadata = _fixture.Create<IDictionary<string, string?>>();
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        await Sut.SetAsync(
            _cacheKey,
            new Dictionary<string, string?>(),
            new HashCacheEntryOptions(TimeToLive: _fixture.Create<TimeSpan>(), Metadata: metadata),
            token: testContextAccessor.Current.CancellationToken);

        await _database.Received().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
        await _transaction.DidNotReceive().HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task SetMetadataAsync_empty_with_CacheNullValues_uses_KeyExists_condition()
    {
        _redisCacheOptions.CacheNullValues = true;
        Sut = null;
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster).Returns(true);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        await Sut.SetMetadataAsync<string>(_cacheKey, new Dictionary<string, string?>(), testContextAccessor.Current.CancellationToken);

        _transaction.Received(1).AddCondition(Arg.Any<Condition>());
    }

    [Fact]
    public async Task SetMetadataAsync_nonempty_with_CacheNullValues_uses_KeyExists_condition()
    {
        _redisCacheOptions.CacheNullValues = true;
        Sut = null;
        var metadata = _fixture.Create<IDictionary<string, string?>>();
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster).Returns(true);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        await Sut.SetMetadataAsync<string>(_cacheKey, metadata, testContextAccessor.Current.CancellationToken);

        _transaction.Received(1).AddCondition(Arg.Any<Condition>());
        await _database.DidNotReceive().HashSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<RedisValue>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetOrAdd_empty_result_forces_KeyReplace_even_when_caller_passes_HashReplace()
    {
        _redisCacheOptions.CacheNullValues = true;
        Sut = null;
        IDictionary<string, string?> generated = new Dictionary<string, string?>();
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_ => []);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        await Sut.GetOrAddAsync(
            _cacheKey,
            _ => Task.FromResult(generated),
            expiration: Now.AddMinutes(5),
            setOption: HashCacheSetOption.HashReplace,
            policy: null,
            token: testContextAccessor.Current.CancellationToken);

        await _transaction.Received(1).KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster | CommandFlags.FireAndForget);
    }

    [Fact]
    public async Task GetItemAsync_rejects_metadata_system_field_name()
    {
        Func<Task> act = async () => await Sut.GetItemAsync<string>(_cacheKey, KnownFieldNames.MetadataKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        await act.Should().ThrowAsync<ArgumentException>()
            .Where(e => e.Message.Contains("reserved for system metadata"));
    }

    [Fact]
    public async Task GetItemAsync_allows_legacy_underscore_bracketed_names()
    {
        var expected = _fixture.Create<string>();
        _database.HashGetAsync(_redisKey, (RedisValue)"_legacy_field_", CommandFlags.PreferMaster)
            .Returns(_ => (RedisValue)JsonConvert.SerializeObject(expected));

        var actual = await Sut.GetItemAsync<string>(_cacheKey, "_legacy_field_", policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Should().Be(expected);
    }

    [Fact]
    public async Task GetItemAsync_allows_legacy_expiration_field_name()
    {
        var expected = _fixture.Create<string>();
        _database.HashGetAsync(_redisKey, (RedisValue)KnownFieldNames.ExpirationKey, CommandFlags.PreferMaster)
            .Returns(_ => (RedisValue)JsonConvert.SerializeObject(expected));

        var actual = await Sut.GetItemAsync<string>(_cacheKey, KnownFieldNames.ExpirationKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Should().Be(expected, "before this PR _expiration_ was a regular user field name (only _metadata_ was reserved); legacy data writing it must remain readable");
    }

    [Fact]
    public async Task GetCacheEntry_with_empty_hashEntries_returns_miss()
    {
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster).Returns(_ => true);
        _transaction.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster).Returns([]);
        _transaction.KeyExpireTimeAsync(_redisKey, CommandFlags.PreferMaster).Returns((DateTime?)Now.AddMinutes(5).UtcDateTime);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        var actual = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Found.Should().BeFalse();
        actual.Value.Should().BeEmpty();
    }

    [Fact]
    public async Task Refresh_no_metadata_with_CacheNullValues_gates_marker_write_on_KeyExists()
    {
        _redisCacheOptions.CacheNullValues = true;
        Sut = null;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var options = new HashCacheEntryOptions(default, _fixture.Create<TimeSpan>(), default);

        await Sut.RefreshAsync<string>(_cacheKey, options, token: testContextAccessor.Current.CancellationToken);

        _transaction.Received(1).AddCondition(Arg.Any<Condition>());
        await _transaction.DidNotReceive().HashDeleteAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Refresh_with_metadata_and_CacheNullValues_gates_marker_write_on_KeyExists()
    {
        _redisCacheOptions.CacheNullValues = true;
        Sut = null;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var metadata = _fixture.Create<IDictionary<string, string?>>();
        var options = new HashCacheEntryOptions(default, _fixture.Create<TimeSpan>(), metadata);

        await Sut.RefreshAsync<string>(_cacheKey, options, token: testContextAccessor.Current.CancellationToken);

        _transaction.Received(1).AddCondition(Arg.Any<Condition>());
    }

    [Fact]
    public async Task Refresh_with_metadata_without_CacheNullValues_does_not_add_KeyExists_condition()
    {
        _redisCacheOptions.CacheNullValues = false;
        Sut = null;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var metadata = _fixture.Create<IDictionary<string, string?>>();
        var options = new HashCacheEntryOptions(default, _fixture.Create<TimeSpan>(), metadata);

        await Sut.RefreshAsync<string>(_cacheKey, options, token: testContextAccessor.Current.CancellationToken);

        _transaction.DidNotReceive().AddCondition(Arg.Any<Condition>());
    }

    [Fact]
    public async Task GetAsync_all_fields_returns_legacy_expiration_field_as_user_data()
    {
        var expectedExpirationValue = _fixture.Create<string>();
        var entries = new[]
        {
            new HashEntry("a", JsonConvert.SerializeObject("1")),
            new HashEntry(KnownFieldNames.ExpirationKey, JsonConvert.SerializeObject(expectedExpirationValue)),
        };
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster).Returns(entries);

        var actual = await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().ContainKey(KnownFieldNames.ExpirationKey, "_expiration_ is not reserved by this cache; only _metadata_ is. Legacy data using this field name must round-trip.");
        actual[KnownFieldNames.ExpirationKey].Should().Be(expectedExpirationValue);
        actual["a"].Should().Be("1");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Full_hash_reads_preserve_legacy_reserved_looking_fields(bool cacheEntry)
    {
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster).Returns(
        [
            new HashEntry("a", "\"1\""),
            new HashEntry("__", "\"2\""),
            new HashEntry("_x_", "\"3\""),
            new HashEntry((RedisValue)"_ext_"u8.ToArray(), "\"4\""),
            new HashEntry(KnownFieldNames.ExpirationKey, "\"5\""),
        ]);
        var token = testContextAccessor.Current.CancellationToken;

        var actual = cacheEntry
            ? (await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token)).Value
            : await Sut.GetAsync<string>(_cacheKey, policy: null, token);

        actual.Should().BeEquivalentTo(new Dictionary<string, string?>
        {
            ["a"] = "1",
            ["__"] = "2",
            ["_x_"] = "3",
            ["_ext_"] = "4",
            [KnownFieldNames.ExpirationKey] = "5",
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Full_hash_reads_miss_when_the_tags_field_exists(bool cacheEntry)
    {
        _redisCacheOptions.CacheNullValues = true;
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster).Returns(
        [
            new HashEntry("a", "\"1\""),
            new HashEntry(KnownFieldNames.MetadataKey, RedisValue.EmptyString),
            new HashEntry((RedisValue)"_tags_"u8.ToArray(), RedisValue.EmptyString),
        ]);
        var token = testContextAccessor.Current.CancellationToken;

        if (cacheEntry)
        {
            var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token);
            entry.Found.Should().BeFalse();
            entry.Value.Should().BeEmpty();
        }
        else
        {
            var values = await Sut.GetAsync<string>(_cacheKey, policy: null, token);
            values.Should().BeEmpty();
        }
    }

    [Fact]
    public async Task A_paged_hash_read_misses_when_a_page_contains_the_tags_field()
    {
        _version = new(7, 0);
        await MeetALargeHashAsync();
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), CommandFlags.PreferMaster)
            .Returns(RedisResult.Create([RedisResult.Create((RedisValue)500L), RedisResult.Create((RedisValue)(-1L))]));
        _database.HashScanAsync(_redisKey, Arg.Any<RedisValue>(), 2, Arg.Any<long>(), Arg.Any<int>(), CommandFlags.PreferMaster)
            .Returns(Pages([new HashEntry("a", "\"value\""), new HashEntry("_tags_", "\"stamps\"")]));

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, testContextAccessor.Current.CancellationToken);

        entry.Found.Should().BeFalse();
    }

    [Theory]
    [InlineData(2, 3)]
    [InlineData(10, 1)]
    public async Task Named_hash_reads_miss_when_the_tags_field_exists_in_any_batch(int batchSize, int commands)
    {
        _redisCacheOptions.HashFieldBatchSize = batchSize;
        _database.HashGetAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.PreferMaster)
            .Returns(call =>
            {
                var fields = call.ArgAt<RedisValue[]>(1);
                var tagged = fields.Contains((RedisValue)"c");
                return [.. fields.Select(field => field == "_tags_"
                    ? tagged ? RedisValue.EmptyString : RedisValue.Null
                    : (RedisValue)JsonConvert.SerializeObject(field.ToString()))];
            });

        var values = await Sut.GetAsync<string>(_cacheKey, ["a", "b", "c"], policy: null, testContextAccessor.Current.CancellationToken);

        values.Should().BeEmpty();
        await _database.Received(commands).HashGetAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.PreferMaster);
        await _database.Received(commands).HashGetAsync(_redisKey, Arg.Is<RedisValue[]>(fields => fields[fields.Length - 1] == "_tags_"), CommandFlags.PreferMaster);
        await _database.DidNotReceive().HashGetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Named_hash_reads_preserve_legacy_reserved_looking_fields()
    {
        _database.HashGetAsync(_redisKey, Arg.Any<RedisValue[]>(), CommandFlags.PreferMaster)
            .Returns(call => [.. call.ArgAt<RedisValue[]>(1).Select(field => field == "_tags_"
                ? RedisValue.Null
                : (RedisValue)JsonConvert.SerializeObject(field.ToString()))]);

        var values = await Sut.GetAsync<string>(_cacheKey, ["a", "_x_", KnownFieldNames.ExpirationKey], policy: null, testContextAccessor.Current.CancellationToken);

        values.Should().BeEquivalentTo(new Dictionary<string, string?>
        {
            ["a"] = "a",
            ["_x_"] = "_x_",
            [KnownFieldNames.ExpirationKey] = KnownFieldNames.ExpirationKey,
        });
    }

    [Fact]
    public async Task SetAsync_empty_with_metadata_and_CacheNullValues_preserves_metadata()
    {
        _redisCacheOptions.CacheNullValues = true;
        var metadata = _fixture.Create<IDictionary<string, string?>>();
        HashEntry[]? captured = null;
        _transaction.HashSetAsync(_redisKey, Arg.Do<HashEntry[]>(h => captured = h), Arg.Any<CommandFlags>())
            .Returns(Task.CompletedTask);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        await Sut.SetAsync(
            _cacheKey,
            new Dictionary<string, string?>(),
            new HashCacheEntryOptions(TimeToLive: _fixture.Create<TimeSpan>(), Metadata: metadata),
            token: testContextAccessor.Current.CancellationToken);

        captured.Should().NotBeNull();
        captured!.Should().ContainSingle()
            .Which.Name.Should().Be((RedisValue)KnownFieldNames.MetadataKey);
        captured![0].Value.Length().Should().BeGreaterThan(0, "metadata serialized into the marker field, not lost");
    }

    [Fact]
    public async Task SetAsync_with_metadata_writes_the_bytes_Serialize_writes()
    {
        var metadata = new Dictionary<string, string?> { ["owner"] = "a", ["version"] = "2" };
        byte[]? written = null;
        // Copied during the call: the buffer goes back to the pool once the write completes.
        _transaction.HashSetAsync(_redisKey, Arg.Do<HashEntry[]>(h => written = ((ReadOnlyMemory<byte>)h.Single(e => e.Name == KnownFieldNames.MetadataKey).Value).ToArray()), Arg.Any<CommandFlags>())
            .Returns(Task.CompletedTask);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        await Sut.SetAsync(
            _cacheKey,
            new Dictionary<string, string?> { ["field"] = "value" },
            new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(1), Metadata: metadata),
            token: testContextAccessor.Current.CancellationToken);

        written.Should().Equal(_serializer.Serialize(metadata));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SetMetadataAsync_writes_the_bytes_Serialize_writes(bool cacheNullValues)
    {
        _redisCacheOptions.CacheNullValues = cacheNullValues;
        Sut = null;
        var metadata = new Dictionary<string, string?> { ["owner"] = "a", ["version"] = "2" };
        byte[]? written = null;
        _database.KeyExistsAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(true);
        // Copied during the call: the buffer goes back to the pool once the write completes.
        _database.HashSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Do<RedisValue>(v => written = ((ReadOnlyMemory<byte>)v).ToArray()), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(true);
        _transaction.HashSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Do<RedisValue>(v => written = ((ReadOnlyMemory<byte>)v).ToArray()), Arg.Any<When>(), Arg.Any<CommandFlags>())
            .Returns(true);
        // AutoFixture cannot build a ConditionResult, and the cache discards it.
        _transaction.AddCondition(Arg.Any<Condition>()).Returns((ConditionResult)null!);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        await Sut.SetMetadataAsync<string>(_cacheKey, metadata, testContextAccessor.Current.CancellationToken);

        written.Should().Equal(_serializer.Serialize(metadata));
    }

    [Fact]
    public async Task RefreshAsync_with_metadata_writes_the_bytes_Serialize_writes()
    {
        var metadata = new Dictionary<string, string?> { ["owner"] = "a", ["version"] = "2" };
        byte[]? written = null;
        // Copied during the call: the buffer goes back to the pool once the transaction has executed.
        _transaction.HashSetAsync(_redisKey, Arg.Do<HashEntry[]>(h => written = ((ReadOnlyMemory<byte>)h.Single(e => e.Name == KnownFieldNames.MetadataKey).Value).ToArray()), Arg.Any<CommandFlags>())
            .Returns(Task.CompletedTask);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        await Sut.RefreshAsync<string>(
            _cacheKey,
            new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(1), Metadata: metadata),
            null,
            testContextAccessor.Current.CancellationToken);

        written.Should().Equal(_serializer.Serialize(metadata));
    }

    [Fact]
    public async Task RefreshAsync_returns_the_metadata_buffer_when_queueing_the_write_throws()
    {
        // Over the writer's 16 KB copy limit, so the payload keeps its rented array.
        var metadata = new Dictionary<string, string?> { ["owner"] = new string('a', 20_000), ["version"] = "2" };
        byte[]? rented = null;
        using var pool = new RecordingPool();
        _transaction.HashSetAsync(
                _redisKey,
                Arg.Do<HashEntry[]>(h =>
                {
                    MemoryMarshal.TryGetArray((ReadOnlyMemory<byte>)h[0].Value, out var segment);
                    rented = segment.Array;
                }),
                Arg.Any<CommandFlags>())
            .Returns<Task>(_ => throw new ObjectDisposedException("multiplexer"));

        var refreshed = await Sut.RefreshAsync<string>(
            _cacheKey,
            new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(1), Metadata: metadata),
            null,
            testContextAccessor.Current.CancellationToken);

        refreshed.Should().BeFalse();
        rented.Should().NotBeNull();
        pool.Returned.Should().Contain(rented!);
    }

    [Fact]
    public async Task Set_returns_the_buffers_when_the_clock_throws_before_the_command()
    {
        // The thread's writer keeps a buffer of up to 64 KB between calls, and here it starts with one; a payload over that still rents inside the call.
        PooledJsonWriter.Serialize(new string('p', 12_000), options: null).Dispose();
        IDictionary<string, string?> values = new Dictionary<string, string?> { ["f"] = new string('v', 100_000) };
        using var pool = new RecordingPool();
        // The first read resolves the expiration before serializing; the second is the write's own, after the buffers are rented.
        _clock.UtcNow.Returns(_ => Now, _ => throw new InvalidOperationException("clock"));
        _fixture.Inject<TimeProvider>(new SystemClockTimeProvider(_clock));

        var act = () => Sut.SetAsync(_cacheKey, values, TimeSpan.FromMinutes(1), token: testContextAccessor.Current.CancellationToken).AsTask();

        await act.Should().ThrowAsync<InvalidOperationException>();
        pool.RentedByThisThread.Should().NotBeEmpty().And.BeSubsetOf(pool.Returned);
    }

    [Fact]
    public async Task Contains_null_cacheKey_throws_exception()
    {
        Func<Task> act = async () => { await Sut.ContainsAsync<string>(CacheKey.Null); };
        await act.Should().ThrowAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task Contains_works_as_expected()
    {
        var fieldsCalled = false;
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster)
            .Returns(c =>
            {
                fieldsCalled = true;
                return true;
            });

        var actual = await Sut.ContainsAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        fieldsCalled.Should().BeTrue();
        actual.Should().BeTrue();
    }

    [Fact]
    public async Task Contains_redis_exception()
    {
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster)
            .ThrowsAsync<Exception>();

        var actual = await Sut.ContainsAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        actual.Should().BeFalse();
    }

    [Theory]
    [InlineData(null)]
    [InlineData(3)]
    public async Task Refresh_works_as_expected(int? expirationMinutes)
    {
        var fieldsCalled = false;
        TimeSpan actualExpiration = default;
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget)
            .Returns(c =>
            {
                fieldsCalled = true;
                actualExpiration = ((TimeSpan?)c[1]).GetValueOrDefault();
                return _fixture.Create<bool>();
            });

        // No expiration minutes means the caller omits the argument entirely, which is now the
        // only way to ask for the policy default.
        await (expirationMinutes.HasValue
            ? Sut.RefreshAsync<string>(_cacheKey, TimeSpan.FromMinutes(expirationMinutes.Value), policy: null, testContextAccessor.Current.CancellationToken)
            : Sut.RefreshAsync<string>(_cacheKey, policy: null, testContextAccessor.Current.CancellationToken));
        fieldsCalled.Should().BeTrue();
        _logger.ReceivedCalls().Should().Contain(c => c.GetMethodInfo().Name == "Log" && (LogLevel)c.GetArguments()[0]! == LogLevel.Trace);
        var expectedTime = expirationMinutes.HasValue
            ? TimeSpan.FromMinutes(expirationMinutes.Value)
            : _redisCacheOptions.DefaultExpiration ?? TimeSpan.MinValue;
        actualExpiration.Should().Be(expectedTime);
    }

    [Fact]
    public async Task Refresh_default_expiration()
    {
        var fieldsCalled = false;
        TimeSpan actualExpiration = default;
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget)
            .Returns(c =>
            {
                fieldsCalled = true;
                actualExpiration = ((TimeSpan?)c[1]).GetValueOrDefault();
                return _fixture.Create<bool>();
            });

        await Sut.RefreshAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        fieldsCalled.Should().BeTrue();
        var expectedTime = _redisCacheOptions.DefaultExpiration ?? TimeSpan.MinValue;
        actualExpiration.Should().Be(expectedTime);
    }

    [Fact]
    public async Task Refresh_redis_exception_timespan()
    {
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget)
            .ThrowsAsync<Exception>();

        var actual = await Sut.RefreshAsync<string>(_cacheKey, TimeSpan.FromMinutes(5), token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeFalse();
    }

    [Fact]
    public async Task Refresh_redis_exception_datetime()
    {
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget)
            .ThrowsAsync<Exception>();

        var actual = await Sut.RefreshAsync<string>(_cacheKey, _clock.UtcNow.AddMinutes(5), token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeFalse();
    }

    [Fact]
    public async Task Refresh_redis_exception_datetime_max()
    {
        _database.KeyPersistAsync(_redisKey, CommandFlags.DemandMaster | CommandFlags.FireAndForget)
            .ThrowsAsync<Exception>();

        var actual = await Sut.RefreshAsync<string>(_cacheKey, DateTimeOffset.MaxValue, token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeFalse();
    }

    [Fact]
    public async Task Refresh_HashCacheEntryOptions_expired()
    {
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget)
            .ThrowsAsync<Exception>();
        var options = new HashCacheEntryOptions(Now.Subtract(TimeSpan.FromMilliseconds(1)), null, null);
        await Sut.RefreshAsync<string>(_cacheKey, options, token: testContextAccessor.Current.CancellationToken);
        await _database.Received(1).KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
        await _transaction.DidNotReceive().ExecuteAsync();
    }

    [Fact]
    public async Task Refresh_HashCacheEntryOptions_with_extended_props()
    {
        var metadata = _fixture.Create<IDictionary<string, string?>>();
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget)
            .ThrowsAsync<Exception>();
        var options = new HashCacheEntryOptions(default, _fixture.Create<TimeSpan>(), metadata);
        var actual = await Sut.RefreshAsync<string>(_cacheKey, options, token: testContextAccessor.Current.CancellationToken);
        await _database.DidNotReceive().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
        await _transaction.Received(1).HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>());
        await _transaction.Received(1).KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>());
        await _transaction.Received(1).ExecuteAsync(CommandFlags.DemandMaster);
        actual.Should().BeTrue();
    }

    [Fact]
    public async Task Refresh_HashCacheEntryOptions_no_extended_props()
    {
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget)
            .ThrowsAsync<Exception>();
        var options = new HashCacheEntryOptions(default, _fixture.Create<TimeSpan>(), default);
        await Sut.RefreshAsync<string>(_cacheKey, options, token: testContextAccessor.Current.CancellationToken);
        await _database.DidNotReceive().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
        await _transaction.Received(1).HashDeleteAsync(_redisKey, new RedisValue("_metadata_"), Arg.Any<CommandFlags>());
        await _transaction.Received(1).KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>());
        await _transaction.Received(1).ExecuteAsync(CommandFlags.DemandMaster);
    }

    /// <summary>The per-call spelling of unbounded lands on the same PERSIST as the configured one.</summary>
    [Fact]
    public async Task Refresh_persists_the_key_for_a_per_call_unbounded_duration()
    {
        await Sut.RefreshAsync<string>(_cacheKey, TimeSpan.MaxValue, policy: null, testContextAccessor.Current.CancellationToken);

        await _database.DidNotReceive().KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>());
        await _database.Received(1).KeyPersistAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Set_with_a_per_call_unbounded_duration_writes_no_expiry()
    {
        IDictionary<string, string?> values = new Dictionary<string, string?> { ["f"] = "v" };

        var actual = await Sut.SetAsync(_cacheKey, values, TimeSpan.MaxValue, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeTrue();
        await _transaction.Received(1).HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget);
        await _transaction.DidNotReceive().KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>());
        await _transaction.DidNotReceive().KeyPersistAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Refresh_HashCacheEntryOptions_with_extended_props_unbounded_default()
    {
        _redisCacheOptions.DefaultExpiration = TimeSpan.MaxValue;
        var metadata = _fixture.Create<IDictionary<string, string?>>();
        var options = new HashCacheEntryOptions(default, default, metadata);
        var actual = await Sut.RefreshAsync<string>(_cacheKey, options, token: testContextAccessor.Current.CancellationToken);
        await _database.DidNotReceive().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
        await _transaction.Received(1).HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>());
        await _transaction.Received(1).KeyPersistAsync(_redisKey, Arg.Any<CommandFlags>());
        await _transaction.Received(1).ExecuteAsync(CommandFlags.DemandMaster);
        actual.Should().BeTrue();
    }

    [Fact]
    public async Task Refresh_HashCacheEntryOptions_transaction_fail()
    {
        _redisCacheOptions.DefaultExpiration = TimeSpan.MaxValue;
        var metadata = _fixture.Create<IDictionary<string, string?>>();
        var options = new HashCacheEntryOptions(default, default, metadata);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(false);
        var actual = await Sut.RefreshAsync<string>(_cacheKey, options, token: testContextAccessor.Current.CancellationToken);
        await _database.DidNotReceive().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
        await _transaction.Received(1).HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>());
        await _transaction.Received(1).KeyPersistAsync(_redisKey, Arg.Any<CommandFlags>());
        await _transaction.Received(1).ExecuteAsync(CommandFlags.DemandMaster);
        actual.Should().BeFalse();
    }

    [Fact]
    public async Task Refresh_HashCacheEntryOptions_transaction_exception()
    {
        _redisCacheOptions.DefaultExpiration = TimeSpan.MaxValue;
        var metadata = _fixture.Create<IDictionary<string, string?>>();
        var options = new HashCacheEntryOptions(default, default, metadata);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).ThrowsAsync(new Exception());
        var actual = await Sut.RefreshAsync<string>(_cacheKey, options, token: testContextAccessor.Current.CancellationToken);
        await _database.DidNotReceive().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
        await _transaction.Received(1).HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>());
        await _transaction.Received(1).KeyPersistAsync(_redisKey, Arg.Any<CommandFlags>());
        await _transaction.Received(1).ExecuteAsync(CommandFlags.DemandMaster);
        actual.Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_remove_answers_true_once_Redis_answered_whether_or_not_the_key_was_there(bool existed)
    {
        _database.KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster).Returns(existed);

        (await Sut.RemoveAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken)).Should().BeTrue();

        await _database.Received(1).KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task Remove_redis_exception()
    {
        _database.KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster)
            .ThrowsAsync<Exception>();

        var actual = await Sut.RemoveAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        actual.Should().BeFalse();
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    public async Task Remove_cacheKey_validates_input(string? cacheKey)
    {
        Func<Task> act = async () => await Sut.RemoveAsync<string>(cacheKey);
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Set_works_as_expected(bool transactionSuccess)
    {
        var entries = _fixture.CreateMany<HashEntry>().ToArray();
        var expiration = _clock.UtcNow.AddHours(5);
        IDictionary<string, string?> values = entries.ToDictionary(k => k.Name.ToString(), k => (string?)k.Value);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(transactionSuccess);
        var actual = await Sut.SetAsync(_cacheKey, values, expiration, token: testContextAccessor.Current.CancellationToken);
        actual.Should().Be(transactionSuccess);
        _database.Received(1).CreateTransaction();
        await _transaction.Received(1).HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget);
        await _transaction.Received(1).KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget);
    }

    [Fact]
    public async Task Set_no_expiration()
    {
        var entries = _fixture.CreateMany<HashEntry>().ToArray();
        IDictionary<string, string?> values = entries.ToDictionary(k => k.Name.ToString(), k => (string?)k.Value);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var actual = await Sut.SetAsync(_cacheKey, values, policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Should().Be(true);
        _database.Received(1).CreateTransaction();
        await _transaction.Received(1).HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget);
        await _transaction.Received(1).KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget);
    }

    [Fact]
    public async Task Set_HashCacheEntryOptions()
    {
        var values = _fixture.Create<IDictionary<string, string?>>();
        var metadata = _fixture.Create<IDictionary<string, string?>>();
        var options = new HashCacheEntryOptions(Now.AddMilliseconds(1), default, metadata);
        await Sut.SetAsync(_cacheKey, values, options, token: testContextAccessor.Current.CancellationToken);
        _database.Received(1).CreateTransaction();
    }

    [Fact]
    public async Task Set_HashReplaceSetOption()
    {
        var values = _fixture.Create<IDictionary<string, string?>>();
        var metadata = _fixture.Create<IDictionary<string, string?>>();
        var options = new HashCacheEntryOptions(Now.AddMilliseconds(1), default, metadata, HashCacheSetOption.HashReplace);
        await Sut.SetAsync(_cacheKey, values, options, token: testContextAccessor.Current.CancellationToken);
        _database.Received(1).CreateTransaction();
        await _database.DidNotReceive().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
        await _transaction.Received(1).HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>());
        await _transaction.Received(1).ExecuteAsync(CommandFlags.DemandMaster);
    }

    /// <summary>A HashReplace leaves the key, and any TTL an earlier write gave it, in place; unbounded has to clear that TTL.</summary>
    [Fact]
    public async Task Set_HashReplace_with_an_unbounded_expiration_persists_the_key()
    {
        var values = _fixture.Create<IDictionary<string, string?>>();
        var options = new HashCacheEntryOptions(DateTimeOffset.MaxValue, default, default, HashCacheSetOption.HashReplace);

        await Sut.SetAsync(_cacheKey, values, options, token: testContextAccessor.Current.CancellationToken);

        await _database.DidNotReceive().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
        await _transaction.DidNotReceive().KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>());
        await _transaction.Received(1).KeyPersistAsync(_redisKey, CommandFlags.DemandMaster | CommandFlags.FireAndForget);
        await _transaction.Received(1).ExecuteAsync(CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task Set_empty_values()
    {
        var values = new Dictionary<string, string?>();
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _database.KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster).Returns(false);

        (await Sut.SetAsync(_cacheKey, values, TimeSpan.FromMinutes(5), token: testContextAccessor.Current.CancellationToken)).Should().BeTrue("the hash is gone, as a set of no fields leaves it");

        await _database.Received(1).KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster);
        _database.Received(0).CreateTransaction();
        await _transaction.Received(0).HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget);
        await _transaction.Received(0).KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), CommandFlags.DemandMaster | CommandFlags.FireAndForget);
    }

    [Fact]
    public async Task Set_no_fields()
    {
        IDictionary<string, string?> values = null!;
        Func<Task> act = async () => await Sut.SetAsync(_cacheKey, values, policy: null, token: testContextAccessor.Current.CancellationToken);
        await act.Should().ThrowAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task Set_with_special_key()
    {
        var values = _fixture.Create<IDictionary<string, string?>>();
        values.Add("_metadata_", _fixture.Create<string>());
        Func<Task> act = async () => await Sut.SetAsync(_cacheKey, values, policy: null, token: testContextAccessor.Current.CancellationToken);
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task Set_redis_exception()
    {
        var entries = _fixture.CreateMany<HashEntry>().ToArray();
        IDictionary<string, string?> values = entries.ToDictionary(k => k.Name.ToString(), k => (string?)k.Value);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).ThrowsAsync<Exception>();
        var actual = await Sut.SetAsync(_cacheKey, values, TimeSpan.FromMinutes(5), token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeFalse();
        _database.Received(1).CreateTransaction();
    }

    [Fact]
    public async Task Read_ExpireTime_For_Unknown_cacheKey_v7()
    {
        _version = new(7, 0);
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>())
            .Returns(default(TimeSpan?));
        var actual = await Sut.ExpireTimeAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        await _database.Received(1).KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>());
        actual.Should().BeNull();
    }

    [Fact]
    public async Task Read_ExpireTime_throw_exception_v7()
    {
        _version = new(7, 0);
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>())
            .ThrowsAsync(new Exception());
        var actual = await Sut.ExpireTimeAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        await _database.Received(1).KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>());
        actual.Should().BeNull();
    }

    [Fact]
    public async Task Read_ExpireTime_For_Known_cacheKey_v7()
    {
        _version = new(7, 0);
        TimeSpan? expected = _fixture.Create<TimeSpan>();
        _database.KeyExpireTimeAsync(_redisKey, Arg.Any<CommandFlags>()).Returns((DateTime?)Now.AddHours(1).UtcDateTime);
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>())
            .Returns(expected);
        var actual = await Sut.ExpireTimeAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        await _database.DidNotReceive().KeyExpireTimeAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        actual.Should().Be(_clock.UtcNow.Add(expected.Value));
    }

    [Fact]
    public async Task Read_ExpireTime_For_Known_cacheKey_v6()
    {
        var wasCalled = false;
        _version = new(6, 0);
        TimeSpan? expected = _fixture.Create<TimeSpan>();
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs(ci =>
            {
                wasCalled = true;
                return expected;
            });
        var actual = await Sut.ExpireTimeAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        wasCalled.Should().BeTrue();
        actual.Should().NotBeNull();
    }
    [Fact]
    public async Task Read_ExpireTime_For_Known_cacheKey_v6_not_default_expiration()
    {
        var wasCalled = false;
        _version = new(6, 0);
        _redisCacheOptions.DefaultExpiration = null;
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>())
            .ReturnsForAnyArgs(ci =>
            {
                wasCalled = true;
                return default(TimeSpan?);
            });
        var actual = await Sut.ExpireTimeAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        wasCalled.Should().BeTrue();
        actual.Should().BeNull();
    }

    [Fact]
    public async Task Read_TimeToLive_For_Unknown_cacheKey()
    {
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>())
            .Returns(default(TimeSpan?));
        var actual = await Sut.TimeToLiveAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        await _database.Received(1).KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>());
        actual.Should().BeNull();
    }

    [Fact]
    public async Task Read_TimeToLive_For_Known_Key()
    {
        TimeSpan? expected = _fixture.Create<TimeSpan>();
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>())
            .Returns(expected);
        var actual = await Sut.TimeToLiveAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        await _database.Received(1).KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>());
        actual.Should().Be(expected.GetValueOrDefault());
    }

    [Fact]
    public async Task TimeToLive_for_a_null_key_is_answered_as_a_miss()
    {
        var actual = await Sut.TimeToLiveAsync<string>(CacheKey.Null, testContextAccessor.Current.CancellationToken);

        actual.Should().BeNull();
        await _database.DidNotReceive().KeyTimeToLiveAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        _telemetry.Metrics.Should().ContainSingle(m => m.Name.Contains(".Misses."));
    }

    [Fact]
    public async Task ExpireTime_with_a_cancelled_token_is_answered_as_a_miss()
    {
        var actual = await Sut.ExpireTimeAsync<string>(_cacheKey, new CancellationToken(canceled: true));

        actual.Should().BeNull();
        await _database.DidNotReceive().KeyTimeToLiveAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().KeyExpireTimeAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        _telemetry.Metrics.Should().ContainSingle(m => m.Name.Contains(".Misses."));
    }

    [Fact]
    public async Task Read_TimeToLive_throws_Exception()
    {
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>())
            .ThrowsAsync<Exception>();
        var actual = await Sut.TimeToLiveAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        await _database.Received(1).KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>());
        actual.Should().Be(null);
    }

    [Fact]
    public async Task SetMetadata_works_for_unknown_cacheKey()
    {
        var expected = _fixture.Create<IDictionary<string, string?>>();
        _database.KeyExistsAsync(_redisKey, Arg.Any<CommandFlags>())
            .Returns(false);

        var response = await Sut.SetMetadataAsync<string>(_cacheKey, expected, testContextAccessor.Current.CancellationToken);
        response.Should().BeFalse();
        await _database.Received(1).KeyExistsAsync(_redisKey, Arg.Any<CommandFlags>());
        await _database.DidNotReceive().HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().HashDeleteAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task SetMetadata_works_for_known_cacheKey()
    {
        var expected = _fixture.Create<IDictionary<string, string?>>();
        _database.KeyExistsAsync(_redisKey, Arg.Any<CommandFlags>())
            .Returns(true);

        await Sut.SetMetadataAsync<string>(_cacheKey, expected, testContextAccessor.Current.CancellationToken);
        await _database.Received().KeyExistsAsync(_redisKey, Arg.Any<CommandFlags>());
        await _database.Received().HashSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<RedisValue>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().HashDeleteAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task SetMetadata_works_with_no_props()
    {
        _database.KeyExistsAsync(_redisKey, Arg.Any<CommandFlags>())
            .Returns(true);

        await Sut.SetMetadataAsync<string>(_cacheKey, new Dictionary<string, string?>(), testContextAccessor.Current.CancellationToken);
        await _database.Received().KeyExistsAsync(_redisKey, Arg.Any<CommandFlags>());
        await _database.DidNotReceive().HashSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<RedisValue>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
        await _database.Received().HashDeleteAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task SetMetadata_throw_exception()
    {
        _database.KeyExistsAsync(_redisKey, Arg.Any<CommandFlags>())
            .ThrowsAsync(new Exception());

        var actual = await Sut.SetMetadataAsync<string>(_cacheKey, new Dictionary<string, string?>(), testContextAccessor.Current.CancellationToken);
        await _database.Received().KeyExistsAsync(_redisKey, Arg.Any<CommandFlags>());
        await _database.DidNotReceive().HashSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<RedisValue>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().HashDeleteAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
        actual.Should().BeFalse();
    }

    [Fact]
    public async Task GetMetadata_works_as_expected()
    {
        var expected = _fixture.Create<IDictionary<string, string?>>();
        _database.KeyExistsAsync(_redisKey, Arg.Any<CommandFlags>())
            .ThrowsAsync(new Exception());
        _database.HashGetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<CommandFlags>())
            .Returns(new RedisValue(JsonConvert.SerializeObject(expected)));
        var actual = await Sut.GetMetadataAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        actual.Should().BeEquivalentTo(expected);
    }

    [Fact]
    public void Dispose_can_be_called()
    {
        Action act = () => Sut.Dispose();
        act.Should().NotThrow();
    }

    [Fact]
    public async Task Set_WithNoConnection()
    {
        _redisCacheOptions.ConnectionMonitorEnabled = true;
        _isConnected = false;
        var values = _fixture.Create<IDictionary<string, string?>>();
        var actual = await Sut.SetAsync(_cacheKey, values, policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeFalse();
        await _transaction.DidNotReceive().ExecuteAsync();
    }

    [Fact]
    public async Task Get_WithNoConnection()
    {
        _redisCacheOptions.ConnectionMonitorEnabled = true;
        _isConnected = false;
        var actual = await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeEmpty();
        await _database.DidNotReceive().HashGetAllAsync(_redisKey, CommandFlags.PreferMaster);
    }

    [Fact]
    public async Task GetItem_WithNoConnection()
    {
        _redisCacheOptions.ConnectionMonitorEnabled = true;
        _isConnected = false;
        var actual = await Sut.GetItemAsync<string>(_cacheKey, "f", policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeNull();
        await _database.DidNotReceive().HashGetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetFields_WithNoConnection()
    {
        _redisCacheOptions.ConnectionMonitorEnabled = true;
        _isConnected = false;
        var actual = await Sut.GetAsync<string>(_cacheKey, TwoFields, token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeEmpty();
        await _database.DidNotReceive().HashGetAsync(_redisKey, Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>());
    }

    public ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    [Theory]
    [InlineData("merge", 1)]
    [InlineData("replace", 2)]
    [InlineData("fill", 1)]
    [InlineData("refresh with metadata", 1)]
    [InlineData("refresh with metadata over cached nulls", 1)]
    [InlineData("refresh without metadata", 1)]
    [InlineData("refresh without metadata over cached nulls", 1)]
    [InlineData("refresh", 2)]
    [InlineData("set metadata", 1)]
    [InlineData("set metadata over cached nulls", 1)]
    [InlineData("clear metadata", 1)]
    [InlineData("clear metadata over cached nulls", 1)]
    [InlineData("remove an unreadable hash", 1)]
    [InlineData("renew past its expiry", 1)]
    [InlineData("renew the expiry alone past it", 1)]
    public async Task A_hash_write_is_sent_again_after_a_lost_connection_only_when_it_leaves_the_same_hash(string write, int sent)
    {
        var token = testContextAccessor.Current.CancellationToken;
        var commits = 0;
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new DefaultResiliencePipelineProvider(new ResilienceOptions(), _time, NullLoggerFactory.Instance, _telemetry, disruptionState: null).Get(ResiliencePipelineNames.Write));
        _database.CreateTransaction().Returns(_ =>
        {
            var transaction = Substitute.For<ITransaction>();
            transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(_ =>
            {
                commits++;
                return LostReply();
            });
            return transaction;
        });
        _database.KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(_ =>
        {
            commits++;
            return LostReply();
        });
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        _database.HashSetAsync(Arg.Any<RedisKey>(), KnownFieldNames.MetadataKey, Arg.Any<RedisValue>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(_ =>
        {
            commits++;
            return LostReply();
        });
        _database.HashDeleteAsync(Arg.Any<RedisKey>(), KnownFieldNames.MetadataKey, Arg.Any<CommandFlags>()).Returns(_ =>
        {
            commits++;
            return LostReply();
        });
        _database.HashGetAllAsync(_redisKey, Arg.Any<CommandFlags>()).Returns([new HashEntry("a", "\"1\""), new HashEntry(KnownFieldNames.TagsKey, "t")]);
        var values = new Dictionary<string, string?> { ["a"] = "1" };
        var life = TimeSpan.FromMinutes(5);
        _redisCacheOptions.CacheNullValues = write.EndsWith("over cached nulls", StringComparison.Ordinal);

        try
        {
            switch (write)
            {
                case "merge":
                    await Sut.SetAsync(_cacheKey, values, new HashCacheEntryOptions(TimeToLive: life, SetOption: HashCacheSetOption.HashReplace), policy: null, token: token);
                    break;
                case "replace":
                    await Sut.SetAsync(_cacheKey, values, new HashCacheEntryOptions(TimeToLive: life, SetOption: HashCacheSetOption.KeyReplace), policy: null, token: token);
                    break;
                case "fill":
                    await Sut.FillVersionedAsync(_cacheKey, values, new HashCacheEntryOptions(ExpireTime: Now.AddMinutes(5)), policy: null, new PeerFieldLimits(2, 1024), counted: true, token);
                    break;
                case "refresh with metadata":
                case "refresh with metadata over cached nulls":
                    await Sut.RefreshAsync<string>(_cacheKey, new HashCacheEntryOptions(TimeToLive: life, Metadata: new Dictionary<string, string?> { ["m"] = "1" }), policy: null, token);
                    break;
                case "refresh without metadata":
                case "refresh without metadata over cached nulls":
                    await Sut.RefreshAsync<string>(_cacheKey, new HashCacheEntryOptions(TimeToLive: life), policy: null, token);
                    break;
                case "set metadata":
                case "set metadata over cached nulls":
                    await Sut.SetMetadataAsync<string>(_cacheKey, new Dictionary<string, string?> { ["m"] = "1" }, token);
                    break;
                case "clear metadata":
                case "clear metadata over cached nulls":
                    await Sut.SetMetadataAsync<string>(_cacheKey, new Dictionary<string, string?>(), token);
                    break;
                case "renew past its expiry":
                    await ((IMigrationHashCache)Sut).RenewAsync<string>(_cacheKey, new HashCacheEntryOptions(ExpireTime: Now.AddMinutes(-1)), policy: null, token);
                    break;
                case "renew the expiry alone past it":
                    await ((IMigrationHashCache)Sut).RenewExpiryAsync<string>(_cacheKey, new HashCacheEntryOptions(ExpireTime: Now.AddMinutes(-1)), policy: null, token);
                    break;
                case "remove an unreadable hash":
                    await Sut.RemoveIfUnreadableAsync<string>(_cacheKey, policy: null, token);
                    break;
                default:
                    await Sut.RefreshAsync<string>(_cacheKey, life, policy: null, token);
                    break;
            }
        }
        catch (RedisConnectionException)
        {
            // Whether the failure reaches the caller is not what this test checks.
        }

        commits.Should().Be(sent);
    }

    [Theory]
    [InlineData(false, 3)]
    [InlineData(true, 6)]
    public async Task A_merge_in_chunks_is_sent_again_only_when_no_chunk_landed(bool everyChunkRefused, int sent)
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        UseBuiltInPipeline();
        var commits = 0;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(_ => ++commits == 1 && !everyChunkRefused ? Task.FromResult(true) : Task.FromException<bool>(OutOfMemory()));
        var values = Enumerable.Range(0, 7).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        var stored = await Sut.SetAsync(_cacheKey, values, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace), policy: null, token: testContextAccessor.Current.CancellationToken);

        stored.Should().BeFalse();
        commits.Should().Be(sent);
    }

    [Fact]
    public async Task A_merge_in_chunks_whose_transactions_ran_is_not_sent_again_when_a_command_in_them_was_refused()
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        UseBuiltInPipeline();
        var commits = 0;
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(_ =>
        {
            commits++;
            return Task.FromResult(true);
        });
        _transaction.KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(_ => Task.FromException<bool>(OutOfMemory()));
        var values = Enumerable.Range(0, 7).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        var stored = await Sut.SetAsync(_cacheKey, values, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace), policy: null, token: testContextAccessor.Current.CancellationToken);

        stored.Should().BeFalse();
        commits.Should().Be(3, "each chunk stored its fields");
    }

    [Theory]
    [InlineData(1, 2)]
    [InlineData(0, 2)]
    public async Task A_traced_merge_in_chunks_is_not_sent_again_once_a_chunk_landed(int landed, int sent)
    {
        _redisCacheOptions.HashFieldBatchSize = 3;
        UseBuiltInPipeline();
        var chunks = 0;
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(_ => ++chunks <= landed ? Task.FromResult(RedisResult.Create((RedisValue)1)) : Task.FromException<RedisResult>(OutOfMemory()));
        var values = Enumerable.Range(0, 7).ToDictionary(i => $"f{i}", i => (string?)$"v{i}");

        var outcome = await ((IMigrationHashCache)Sut).WriteAsync(_cacheKey, values, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace), policy: null, testContextAccessor.Current.CancellationToken);

        outcome.Should().Be(StoreOutcome.Unknown);
        chunks.Should().Be(sent);
    }

    [Theory]
    [InlineData("the expiry was refused", 1)]
    [InlineData("the fields may have run and the expiry was not sent", 1)]
    [InlineData("both were refused", 2)]
    [InlineData("the fields were refused and the hash has the new expiry", 1)]
    [InlineData("the fields were refused and the hash may have the new expiry", 1)]
    [InlineData("the fields were refused and there is no hash", 2)]
    public async Task A_pipelined_merge_is_sent_again_only_when_it_changed_nothing(string failure, int sent)
    {
        _redisCacheOptions.PipelinedHashMerges = true;
        UseBuiltInPipeline();
        var batch = Substitute.For<IBatch>();
        _database.CreateBatch(Arg.Any<object>()).Returns(batch);
        batch.HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>()).Returns(_ => failure switch
        {
            "the expiry was refused" => Task.CompletedTask,
            "the fields may have run and the expiry was not sent" => LostReply(),
            _ => Task.FromException(OutOfMemory()),
        });
        batch.KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(_ => failure switch
        {
            "the fields were refused and the hash has the new expiry" => Task.FromResult(true),
            "the fields were refused and the hash may have the new expiry" => LostReply(),
            "the fields were refused and there is no hash" => Task.FromResult(false),
            _ => Task.FromException<bool>(OutOfMemory()),
        });

        var stored = await Sut.SetAsync(_cacheKey, new Dictionary<string, string?> { ["a"] = "1" }, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace), policy: null, token: testContextAccessor.Current.CancellationToken);

        stored.Should().BeFalse();
        await batch.Received(sent).HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>());
    }

    [Theory]
    [InlineData("the transaction failed", false)]
    [InlineData("the transaction was aborted", false)]
    [InlineData("the batch failed", false)]
    [InlineData("the batch failed at its question alone", true)]
    public async Task A_question_whose_reply_is_lost_tells_nothing_and_leaves_no_unobserved_exception(string failure, bool written)
    {
        _redisCacheOptions.PipelinedHashMerges = failure.StartsWith("the batch", StringComparison.Ordinal);
        Sut = null;
        var marker = $"asked-{Guid.NewGuid():N}";
        var unobserved = 0;
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs e)
        {
            if (e.Exception.Flatten().InnerExceptions.Any(x => x.Message == marker))
            {
                Interlocked.Increment(ref unobserved);
            }
        }

        var batch = Substitute.For<IBatch>();
        _database.CreateBatch(Arg.Any<object>()).Returns(batch);
        batch.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(_ => Task.FromException<bool>(new RedisException(marker)));
        batch.HashSetAsync(Arg.Any<RedisKey>(), Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>()).Returns(_ => written ? Task.CompletedTask : Task.FromException(new RedisException("fields")));
        batch.KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(true);
        _transaction.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(_ => Task.FromException<bool>(new RedisException(marker)));
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(_ => failure == "the transaction failed" ? Task.FromException<bool>(new TimeoutException("exec")) : Task.FromResult(false));
        VersionedWrite outcome = default;
        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            outcome = await ((ISharedHashTier)Sut).MergeUncountedAsync(_cacheKey, new Dictionary<string, string?> { ["a"] = "1" }, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace), policy: null, testContextAccessor.Current.CancellationToken);
            _transaction.ClearReceivedCalls();
            batch.ClearReceivedCalls();
            for (var i = 0; i < 3; i++)
            {
#pragma warning disable S1215 // The test needs the unobserved task exception to surface now.
                GC.Collect();
#pragma warning restore S1215
                GC.WaitForPendingFinalizers();
            }
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }

        outcome.Should().Be(new VersionedWrite(written, 0, null));
        Volatile.Read(ref unobserved).Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_merge_is_sent_although_the_client_may_not_ask_whether_it_found_a_hash(bool pipelined)
    {
        _redisCacheOptions.PipelinedHashMerges = pipelined;
        Sut = null;
        static Task<bool> Disabled() => throw new RedisCommandException("This operation has been disabled in the command-map and cannot be used: EXISTS");
        var batch = Substitute.For<IBatch>();
        _database.CreateBatch(Arg.Any<object>()).Returns(batch);
        batch.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(_ => Disabled());
        batch.KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(true);
        _transaction.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(_ => Disabled());
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        var outcome = await ((ISharedHashTier)Sut).MergeUncountedAsync(_cacheKey, new Dictionary<string, string?> { ["a"] = "1" }, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace), policy: null, testContextAccessor.Current.CancellationToken);

        outcome.Should().Be(new VersionedWrite(true, 0, null), "a question that was not asked proves nothing");
        IDatabaseAsync queue = pipelined ? batch : _transaction;
        await queue.Received(1).HashSetAsync(_redisKey, Arg.Any<HashEntry[]>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_scripted_merge_sends_its_life_and_its_fields_in_one_script_and_no_transaction()
    {
        _redisCacheOptions.ScriptedHashMerges = true;
        RedisValue[] sent = [];
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Do<RedisValue[]>(values => sent = values), Arg.Any<CommandFlags>())
            .Returns(Task.FromResult(RedisResult.Create((RedisValue)1)));

        var stored = await Sut.SetAsync(_cacheKey, new Dictionary<string, string?> { ["a"] = "1" }, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace), policy: null, token: testContextAccessor.Current.CancellationToken);

        stored.Should().BeTrue();
        await _database.Received(1).ScriptEvaluateAsync(Arg.Any<string>(), Arg.Is<RedisKey[]>(keys => keys.Length == 1 && keys[0] == _redisKey), Arg.Any<RedisValue[]>(), CommandFlags.DemandMaster);
        _database.DidNotReceive().CreateTransaction(Arg.Any<object>());
        sent.Should().HaveCount(5);
        ((long)sent[0]).Should().BeInRange(1, (long)TimeSpan.FromMinutes(5).TotalMilliseconds);
        ((string?)sent[1]).Should().Be("0", "there is no metadata field to drop");
        ((string?)sent[2]).Should().Be("0", "no layered cache asks whether the hash was there");
        ((string?)sent[3]).Should().Be("a");
        ((string?)sent[4]).Should().Be(JsonConvert.SerializeObject("1"));
    }

    [Fact]
    public async Task A_scripted_merge_the_server_refuses_goes_as_the_transaction_and_so_does_the_next_one()
    {
        _redisCacheOptions.ScriptedHashMerges = true;
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>())
            .Returns(_ => Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'evalsha' command")));
        var merge = new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace);

        var first = await Sut.SetAsync(_cacheKey, new Dictionary<string, string?> { ["a"] = "1" }, merge, policy: null, token: testContextAccessor.Current.CancellationToken);
        var second = await Sut.SetAsync(_cacheKey, new Dictionary<string, string?> { ["b"] = "2" }, merge, policy: null, token: testContextAccessor.Current.CancellationToken);

        first.Should().BeTrue("the refused script ran nothing, so the same attempt sends the transaction");
        second.Should().BeTrue();
        await _database.Received(1).ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>());
        _database.Received(2).CreateTransaction(Arg.Any<object>());
    }

    [Theory]
    [InlineData("the server refused it before it ran", 2)]
    [InlineData("the reply was lost", 1)]
    [InlineData("the key holds another type", 1)]
    public async Task A_scripted_merge_is_sent_again_only_when_it_never_ran(string failure, int sent)
    {
        _redisCacheOptions.ScriptedHashMerges = true;
        UseBuiltInPipeline();
        _database.ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>()).Returns(_ => failure switch
        {
            "the server refused it before it ran" => Task.FromException<RedisResult>(OutOfMemory()),
            "the reply was lost" => Task.FromException<RedisResult>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost", null, CommandStatus.Sent)),
            _ => Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR Error running script (call to f_0123): @user_script:1: WRONGTYPE Operation against a key holding the wrong kind of value")),
        });

        var stored = await Sut.SetAsync(_cacheKey, new Dictionary<string, string?> { ["a"] = "1" }, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace), policy: null, token: testContextAccessor.Current.CancellationToken);

        stored.Should().BeFalse();
        await _database.Received(sent).ScriptEvaluateAsync(Arg.Any<string>(), Arg.Any<RedisKey[]>(), Arg.Any<RedisValue[]>(), Arg.Any<CommandFlags>());
        _database.DidNotReceive().CreateTransaction(Arg.Any<object>());
    }

    [Fact]
    public async Task A_traced_merge_the_pipeline_gave_up_reads_the_type_of_the_key_once()
    {
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new RefusingResiliencePipeline());
        _database.KeyTypeAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(RedisType.Hash);

        var outcome = await ((IMigrationHashCache)Sut).WriteAsync(_cacheKey, new Dictionary<string, string?> { ["a"] = "1" }, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), SetOption: HashCacheSetOption.HashReplace), policy: null, testContextAccessor.Current.CancellationToken);

        outcome.Should().Be(StoreOutcome.NotSent);
        await _database.Received(1).KeyTypeAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
    }

    [Theory]
    [InlineData("write")]
    [InlineData("fill")]
    [InlineData("refresh")]
    public async Task A_hash_write_the_pipeline_gave_up_answers_false_and_logs_nothing(string path)
    {
        var token = testContextAccessor.Current.CancellationToken;
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new RefusingResiliencePipeline());
        var values = new Dictionary<string, string?> { ["a"] = "1" };

        if (path == "fill")
        {
            var filled = await Sut.FillVersionedAsync(_cacheKey, values, new HashCacheEntryOptions(ExpireTime: Now.AddMinutes(5)), policy: null, new PeerFieldLimits(2, 1024), counted: true, token);

            filled.Written.Should().BeFalse();
            filled.Existed.Should().BeFalse("nothing was sent, so nothing was found held");
        }
        else
        {
            (await WriteOrRefreshAsync(path)).Should().BeFalse();
        }

        _logger.ReceivedCalls().Should().NotContain(static c => c.GetMethodInfo().Name == nameof(ILogger.Log));
    }

    [Fact]
    public async Task A_hash_read_the_pipeline_gave_up_is_a_miss_that_logs_nothing()
    {
        _pipelineProvider.Get(ResiliencePipelineNames.Read).Returns(new RefusingResiliencePipeline());

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, testContextAccessor.Current.CancellationToken);

        entry.Found.Should().BeFalse();
        _logger.ReceivedCalls().Should().NotContain(static c => c.GetMethodInfo().Name == nameof(ILogger.Log));
    }

    public ValueTask InitializeAsync()
    {
        // A TTL under 1 ms is not sent, and AutoFixture's TimeSpan is a few ticks.
        _fixture.Customize<TimeSpan>(c => c.FromFactory<byte>(static seconds => TimeSpan.FromSeconds(60 + seconds)));
        _prefix = _fixture.Create<string>();
        _cacheKey = _fixture.Create<string>();
        _redisKey = string.Join(':', _prefix, RedisKeyspaces.Hash, _cacheKey).ToLowerInvariant();

        _database = _fixture.Freeze<IDatabase>();
        _transaction = _fixture.Freeze<ITransaction>();
        _clock = _fixture.Freeze<ISystemClock>();
        _fixture.Inject<TimeProvider>(_time);
        _clock.UtcNow.Returns(c => Now);
        _logger = _fixture.Freeze<ILogger<RedisHashCache>>();
        _logger.IsEnabled(Arg.Any<LogLevel>()).Returns(true);
        _pipelineProvider = _fixture.Freeze<IResiliencePipelineProvider>();
        var resiliencePipeline = new EmptyResiliencePipeline();
        _pipelineProvider.Get(ResiliencePipelineNames.Read).Returns(resiliencePipeline);
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(resiliencePipeline);
        _database.CreateTransaction().Returns(_transaction);
        _cacheKeyStrategy = _fixture.Create<ICacheKeyStrategy>();
        var redisKeyStrategyFactory = _fixture.Create<IRedisKeyStrategyFactory>();
        _redisKeyStrategy = _fixture.Create<IRedisKeyStrategy>();
        _redisKeyStrategy.GetRedisKey(_cacheKey).Returns(_redisKey);
        redisKeyStrategyFactory.Create(Arg.Any<CacheOptions>(), Arg.Any<Type>())
            .Returns(_redisKeyStrategy);

        _redisCacheOptions = new RedisCacheOptions
        {
            ReadScriptsEnabled = true,
            DefaultExpiration = TimeSpan.FromSeconds(Random.Shared.Next(1, 100)),
            EntryFactory = new TestCacheEntryFactory(),
            CacheKeyStrategy = _cacheKeyStrategy,
            RedisKeyStrategyFactory = redisKeyStrategyFactory,
        };
        _serializer = new JsonSerializer();
        _fixture.Inject<ISerializerProxy<byte[]>>(_serializer);
        _fixture.Inject<ICachingTelemetryProvider>(_telemetry);
        var opt = Options.Create(_redisCacheOptions);
        _fixture.Inject(opt);
        _fixture.Inject(opt.Value);
        _connector = _fixture.Freeze<IRedisConnector>();
        _connector.Database.Returns(_ => _database);
        _connector.Version.Returns(_ => _version);
        _connector.IsConnected.Returns(_ => _isConnected);
        return ValueTask.CompletedTask;
    }

    private static TaskCompletionSource<T> PendingHash<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static async Task<T> HangUntilAsync<T>(CancellationToken token)
    {
        await new TaskCompletionSource().Task.WaitAsync(token);
        return default!;
    }

    private static async IAsyncEnumerable<HashEntry> Pages(IEnumerable<HashEntry> entries)
    {
        foreach (var entry in entries)
        {
            await Task.Yield();
            yield return entry;
        }
    }

    private static Task<bool> LostReply() =>
        Task.FromException<bool>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost", null, CommandStatus.Sent));

    private static RedisServerException OutOfMemory() => new(RedisErrorKind.None, CommandFlags.None, "OOM command not allowed when used memory > 'maxmemory'.");

    // 21 fields are over ten batches of two: the next read of the key asks the script.
    private async Task MeetALargeHashAsync()
    {
        _redisCacheOptions.HashFieldBatchSize = 2;
        Sut = null;
        _database.HashGetAllAsync(_redisKey, CommandFlags.PreferMaster).Returns([.. Enumerable.Range(0, 21).Select(i => new HashEntry($"f{i}", JsonConvert.SerializeObject("v")))]);
        (await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, testContextAccessor.Current.CancellationToken)).Value.Should().HaveCount(21);
        _database.ClearReceivedCalls();
    }

    private void UseBuiltInPipeline() =>
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new DefaultResiliencePipelineProvider(new ResilienceOptions(), _time, NullLoggerFactory.Instance, _telemetry, disruptionState: null).Get(ResiliencePipelineNames.Write));

    private async Task CancelHashCallMidFlightAsync<T>(TaskCompletionSource<T> pending, Func<CancellationToken, Task> call)
    {
        using var cts = new CancellationTokenSource();
        var running = call(cts.Token);
        await cts.CancelAsync();
        pending.TrySetException(new OperationCanceledException(cts.Token));

        await running.Invoking(r => r).Should().ThrowAsync<OperationCanceledException>();
        LoggedExceptionTypes.Should().BeEmpty();
        _telemetry.Metrics.Should().NotContain(m => m.Name.StartsWith("Caching.Stats.", StringComparison.Ordinal), "a cancelled call is neither a hit nor a miss");
    }

    private List<CommandFlags> StubFieldReads()
    {
        var flags = new List<CommandFlags>();
        _database.HashGetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Do<CommandFlags>(flags.Add)).Returns(_ => (RedisValue)JsonConvert.SerializeObject("v"));
        return flags;
    }

    private int LargeValueWarnings() => LargeValueMessages().Length;

    private string[] LargeValueMessages() =>
        [.. _logger.ReceivedCalls()
            .Where(c => c.GetMethodInfo().Name == nameof(ILogger.Log) && (LogLevel)c.GetArguments()[0]! == LogLevel.Warning)
            .Select(c => c.GetArguments()[2]?.ToString() ?? string.Empty)
            .Where(m => m.Contains("large value", StringComparison.Ordinal))];

    private void AuditLargeValues(bool enabled = true, int threshold = 1000) =>
        _fixture.Inject(new CacheOptions { KeyNamespace = "test", AuditEnabled = enabled, LargeValueThreshold = threshold });

    /// <summary>A write pipeline that runs a second attempt after the first commit lost its reply, and the transaction of each attempt.</summary>
    private (ITransaction First, ITransaction Second) RetriedTransactions(Action? beforeRetry = null)
    {
        _pipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new RetryOnceResiliencePipeline(beforeRetry));
        var first = Substitute.For<ITransaction>();
        var second = Substitute.For<ITransaction>();
        first.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(LostReply());
        second.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        _database.CreateTransaction().Returns(first, second);
        return (first, second);
    }

    private async Task<bool> WriteOrRefreshAsync(string path) =>
        path == "write"
            ? await Sut.SetAsync(_cacheKey, new Dictionary<string, string?> { ["a"] = "1" }, TimeSpan.FromMinutes(5), testContextAccessor.Current.CancellationToken)
            : await Sut.RefreshAsync<string>(_cacheKey, new HashCacheEntryOptions(TimeToLive: TimeSpan.FromMinutes(5), Metadata: new Dictionary<string, string?> { ["m"] = "1" }), policy: null, testContextAccessor.Current.CancellationToken);

    private sealed class RecordingRawSerializer : RawByteSerializerProxy
    {
        public int ArrayCalls { get; private set; }

        public int MemoryCalls { get; private set; }

        public override byte[]? Serialize(object? value)
        {
            ArrayCalls++;
            return base.Serialize(value);
        }

        public override ReadOnlyMemory<byte> SerializeToMemory<T>(T? value) where T : default
        {
            MemoryCalls++;
            return base.SerializeToMemory(value);
        }
    }
}
