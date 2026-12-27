using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Reflection;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute.ExceptionExtensions;
using NSubstitute.ReceivedExtensions;
using StackExchange.Redis;
using UiPath.Caching;
using UiPath.Caching.Logging;
using UiPath.Caching.Policies;
using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

public class RedisCacheTests(ITestContextAccessor testContextAccessor) : IAsyncLifetime
{
    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private readonly RecordingTelemetryProvider _telemetry = new();
    private ISystemClock _clock = default!;
    private IResiliencePipelineProvider _resiliencePipelineProvider = default!;
    private RedisCacheOptions _cacheOptions = default!;
    private IDatabase _database = default!;
    private ITransaction _transaction = default!;
    private SystemJsonByteSerializerProxy _serializer = default!;
    private CacheKey _cacheKey = default!;
    private RedisKey _redisKey = default!;
    private CacheKey _multiKey = default!;
    private RedisKey _redisMultiKey = default!;
    private ICacheKeyStrategy _cacheKeyStrategy = default!;
    private IRedisKeyStrategy _redisKeyStrategy = default!;
    private string _prefix = default!;
    private IRedisConnector _connector = default!;
    private bool _isConnected = true;
    private Version _version = new(6, 0);
    private ILogger<RedisCache> _logger = default!;

    private DateTimeOffset Now
    {
        get => _time.GetUtcNow();
        set => _time.Advance(value - _time.GetUtcNow());
    }

    [AllowNull]
    private RedisCache Sut { get => field ??= _fixture.Create<RedisCache>(); set; } = null;

    private int HitCount => _telemetry.Metrics.Count(m => m.Name.Contains(".Hits."));
    private int MissCount => _telemetry.Metrics.Count(m => m.Name.Contains(".Misses."));
    private IEnumerable<DependencyRecord> ReadDeps => _telemetry.Dependencies.Where(d => d.Type == TelemetryScope.DependencyType);

    [Fact]
    public void A_plain_batch_entry_read_has_a_bounded_state_machine()
    {
#if DEBUG
        Assert.Skip("Allocation pins are measured in Release.");
#endif
        Assert.SkipUnless(IntPtr.Size == 8, "The state-machine layout is pinned on 64-bit runtimes.");
        const int stateSizeLimit = 192;
        var method = typeof(RedisCache).GetMethod("GetCacheEntriesInternalAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var state = method.GetCustomAttribute<AsyncStateMachineAttribute>()!.StateMachineType
            .MakeGenericType(typeof(string), typeof(PlainFormat));
        // Measure the state carried by a suspended read independently of Redis and the Task wrapper.
        var sizeOfState = typeof(Unsafe).GetMethod(nameof(Unsafe.SizeOf))!.MakeGenericMethod(state);
        Assert.IsType<int>(sizeOfState.Invoke(null, null)).Should().BeLessThanOrEqualTo(stateSizeLimit);
    }

    [Fact]
    public async Task Get_works_as_expected()
    {
        var expectedValue = _fixture.Create<string>();
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(ci =>
            {
                return _serializer.Serialize(expectedValue);
            });
        var actualValue = await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        actualValue.Should().Be(expectedValue);
        Sut.Name.Should().Be("Redis");
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task An_anchored_batch_read_failure_is_confined_to_its_slot(bool withExpiration, bool retry)
    {
        var token = testContextAccessor.Current.CancellationToken;
        if (retry)
        {
            _resiliencePipelineProvider.Get(ResiliencePipelineNames.Read).Returns(new RetryOnceResiliencePipeline());
        }

        _database.Multiplexer.GetHashSlot(_redisKey).ReturnsForAnyArgs(call =>
            call.Arg<RedisKey>().ToString().Contains(_redisMultiKey.ToString(), StringComparison.Ordinal) ? 1 : 0);
        var frame = EntryFrame.Write(_serializer.Serialize("winner"), Now.AddMinutes(1), TimeSpan.FromMinutes(1), null);
        var ttl = TimeSpan.FromMinutes(2);
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), CommandFlags.PreferMaster).Returns([frame]);
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster).Returns(ttl);
        var failed = Substitute.For<ITransaction>();
        failed.ExecuteAsync(CommandFlags.DemandMaster).Returns(Task.FromException<bool>(new RedisException("injected")));
        _transaction.ExecuteAsync(CommandFlags.DemandMaster).Returns(true);
        _transaction.StringGetAsync(Arg.Any<RedisKey[]>(), CommandFlags.DemandMaster).Returns([frame]);
        _transaction.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.DemandMaster).Returns(ttl);
        _database.CreateTransaction().Returns(failed, _transaction);

        string?[] values = withExpiration
            ? [.. (await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], null, token)).Select(p => p.Value.Value)]
            : [.. (await Sut.GetAsync<string>([_cacheKey, _multiKey], null, token)).Select(p => p.Value)];

        values.Should().Equal(retry ? "winner" : null, "winner");
        _database.Received(retry ? 3 : 2).CreateTransaction();
    }

    [Fact]
    public void Reads_go_to_the_master_by_default()
    {
        new RedisCacheOptions().ReadFrom.Should().Be(RedisReadFrom.Master);
        Sut.ReadFlagsFor(_redisKey).Should().Be(CommandFlags.PreferMaster);
    }

    [Fact]
    public void Reads_inside_a_master_scope_demand_the_master()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;

        using (((ISharedTier)Sut).DemandMaster())
        {
            Sut.ReadFlagsFor(_redisKey).Should().Be(CommandFlags.DemandMaster);
            Sut.ReadFlagsFor([_redisKey]).Should().Be(CommandFlags.DemandMaster);
        }
    }

    [Fact]
    public async Task The_master_scope_flows_across_awaits_and_ends_on_dispose()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        var scope = ((ISharedTier)Sut).DemandMaster();
        try
        {
            await Task.Yield();
            Sut.ReadFlagsFor(_redisKey).Should().Be(CommandFlags.DemandMaster);
        }
        finally
        {
            scope.Dispose();
        }

        Sut.ReadFlagsFor(_redisKey).Should().Be(CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task Reads_outside_a_master_scope_keep_their_flags()
    {
        var opened = new TaskCompletionSource();
        var release = new TaskCompletionSource();
        async Task HoldScope()
        {
            using (((ISharedTier)Sut).DemandMaster())
            {
                opened.SetResult();
                await release.Task;
            }
        }

        var other = Task.Run(HoldScope, testContextAccessor.Current.CancellationToken);
        await opened.Task;
        try
        {
            Sut.ReadFlagsFor(_redisKey).Should().Be(CommandFlags.PreferMaster);
        }
        finally
        {
            release.SetResult();
            await other;
        }
    }

    [Theory]
    [InlineData("Master", RedisReadFrom.Master)]
    [InlineData("Replica", RedisReadFrom.Replica)]
    [InlineData("replica", RedisReadFrom.Replica)]
    public void ReadFrom_binds_from_configuration_strings(string configured, RedisReadFrom expected)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?> { ["ReadFrom"] = configured }).Build();

        configuration.Get<RedisCacheOptions>()!.ReadFrom.Should().Be(expected);
    }

    [Fact]
    public void An_undefined_ReadFrom_is_rejected()
    {
        _cacheOptions.ReadFrom = (RedisReadFrom)7;

        var act = () => Sut;

        act.Should().Throw<Exception>().WithMessage("*ReadFrom has the unsupported value 7*");
    }

    [Fact]
    public void MasterReadWindow_defaults_to_one_second() => new RedisCacheOptions().MasterReadWindow.Should().Be(TimeSpan.FromSeconds(1));

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void A_non_positive_MasterReadWindow_is_rejected(int seconds)
    {
        _cacheOptions.MasterReadWindow = TimeSpan.FromSeconds(seconds);

        var act = () => Sut;

        act.Should().Throw<Exception>().WithMessage("*MasterReadWindow must be positive*");
    }

    [Fact]
    public async Task A_configured_master_read_window_holds_reads_on_the_master_for_its_length()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        _cacheOptions.MasterReadWindow = TimeSpan.FromSeconds(5);
        StubReads(out var flags);
        StubWrites();
        await Sut.SetAsync<string>(_cacheKey, "a", TimeSpan.FromMinutes(1), policy: null, testContextAccessor.Current.CancellationToken);

        Now += TimeSpan.FromSeconds(5) - TimeSpan.FromMilliseconds(1);
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += TimeSpan.FromMilliseconds(1);
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_read_right_after_a_TryAdd_that_outlasted_the_window_goes_to_the_master()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        StubReads(out var flags);
        var landed = new TaskCompletionSource<bool>();
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.NotExists, Arg.Any<CommandFlags>()).Returns(landed.Task);
        var add = Sut.TryAddAsync<string>(_cacheKey, "a", TimeSpan.FromMinutes(1), policy: null, testContextAccessor.Current.CancellationToken).AsTask();

        Now += RecentTouches.DefaultWindow + RecentTouches.DefaultWindow;
        landed.SetResult(true);
        (await add).Should().BeTrue();
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_read_right_after_a_batch_remove_that_outlasted_the_window_goes_to_the_master_for_each_key()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        StubReads(out var flags);
        var landed = new TaskCompletionSource<long>();
        _database.KeyDeleteAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>()).Returns(landed.Task);
        var remove = Sut.RemoveAsync<string>([_cacheKey, _multiKey], testContextAccessor.Current.CancellationToken).AsTask();

        Now += RecentTouches.DefaultWindow + RecentTouches.DefaultWindow;
        landed.SetResult(2);
        await remove;
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        await Sut.GetAsync<string>(_multiKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task Master_reads_stay_on_the_master_and_track_nothing()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Master;
        StubReads(out var flags);
        StubWrites();

        await Sut.SetAsync<string>(_cacheKey, "a", TimeSpan.FromMinutes(1), policy: null, testContextAccessor.Current.CancellationToken);
        await Sut.RemoveAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        ((ISharedTier)Sut).Invalidated(_cacheKey);
        ((ISharedTier)Sut).InvalidatedAll();
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Single().Should().Be(CommandFlags.PreferMaster);
        Sut.RecentTouches.Should().BeNull();
    }

    [Fact]
    public void Master_flag_lookups_and_write_notes_allocate_nothing()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Master;
        RedisKey[] keys = [_redisKey, _redisMultiKey];
        var sut = Sut;
        var sink = (ISharedTier)sut;
        sut.ReadFlagsFor(_redisKey);
        sut.ReadFlagsFor(keys);
        sut.NoteWritten(_redisKey);
        sut.NoteWritten(keys);
        sink.Invalidated(_cacheKey);
        sink.InvalidatedAll();

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 1000; i++)
        {
            sut.ReadFlagsFor(_redisKey);
            sut.ReadFlagsFor(keys);
            sut.NoteWritten(_redisKey);
            sut.NoteWritten(keys);
            sink.Invalidated(_cacheKey);
            sink.InvalidatedAll();
        }

        (GC.GetAllocatedBytesForCurrentThread() - before).Should().Be(0);
    }

    [Fact]
    public async Task A_replica_read_of_an_untouched_key_goes_to_a_replica()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        StubReads(out var flags);

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Single().Should().Be(CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_read_inside_the_window_after_a_set_goes_to_the_master_and_after_it_to_a_replica()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        StubReads(out var flags);
        StubWrites();
        await Sut.SetAsync<string>(_cacheKey, "a", TimeSpan.FromMinutes(1), policy: null, testContextAccessor.Current.CancellationToken);

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow - TimeSpan.FromMilliseconds(1);
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += TimeSpan.FromMilliseconds(1);
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_read_right_after_a_set_that_outlasted_the_window_goes_to_the_master()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        StubReads(out var flags);
        var landed = new TaskCompletionSource<bool>();
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(landed.Task);
        var set = Sut.SetAsync<string>(_cacheKey, "a", TimeSpan.FromMinutes(1), policy: null, testContextAccessor.Current.CancellationToken).AsTask();

        Now += RecentTouches.DefaultWindow + RecentTouches.DefaultWindow;
        landed.SetResult(true);
        await set;
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_read_after_a_refresh_goes_to_the_master_until_the_window_passes()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        StubReads(out var flags);
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(true);
        await Sut.RefreshAsync<string>(_cacheKey, TimeSpan.FromMinutes(1), policy: null, testContextAccessor.Current.CancellationToken);

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_read_inside_the_window_after_a_remove_goes_to_the_master_and_after_it_to_a_replica()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        StubReads(out var flags);
        StubWrites();
        await Sut.RemoveAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_set_of_another_key_leaves_a_replica_read_on_a_replica()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        StubReads(out var flags);
        StubWrites();
        await Sut.SetAsync<string>(_multiKey, "a", TimeSpan.FromMinutes(1), policy: null, testContextAccessor.Current.CancellationToken);

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Single().Should().Be(CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_read_after_a_batch_set_of_the_key_goes_to_the_master()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        StubReads(out var flags);
        StubWrites();
        await Sut.SetAsync<string>([new(_cacheKey, "a")], TimeSpan.FromMinutes(1), policy: null, testContextAccessor.Current.CancellationToken);

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Single().Should().Be(CommandFlags.PreferMaster);
    }

    [Fact]
    public async Task A_replica_read_after_a_received_invalidation_goes_to_the_master_until_the_window_passes()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        StubReads(out var flags);
        ((ISharedTier)Sut).Invalidated(_cacheKey);

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        await Sut.GetAsync<string>(_multiKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_batch_read_with_one_guarded_key_goes_to_the_master()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        var batchFlags = new List<CommandFlags>();
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), Arg.Do<CommandFlags>(batchFlags.Add)).Returns(_ => [_serializer.Serialize("a"), _serializer.Serialize("b")]);
        var keys = new CacheKey[] { _cacheKey, _multiKey };

        await Sut.GetAsync<string>(keys, policy: null, token: testContextAccessor.Current.CancellationToken);
        ((ISharedTier)Sut).Invalidated(_multiKey);
        await Sut.GetAsync<string>(keys, policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetAsync<string>(keys, policy: null, token: testContextAccessor.Current.CancellationToken);

        batchFlags.Should().Equal(CommandFlags.PreferReplica, CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_read_after_a_clear_goes_to_the_master_for_every_key_until_the_window_passes()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        StubReads(out var flags);
        ((ISharedTier)Sut).InvalidatedAll();

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        await Sut.GetAsync<string>(_multiKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task A_replica_read_goes_to_the_master_for_every_key_while_the_tracker_is_full()
    {
        _cacheOptions.ReadFrom = RedisReadFrom.Replica;
        StubReads(out var flags);
        for (var i = 0; i <= RecentTouches.MaxKeys; i++)
        {
            Sut.NoteWritten((RedisKey)$"filler:{i}");
        }

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        Now += RecentTouches.DefaultWindow;
        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        flags.Should().Equal(CommandFlags.PreferMaster, CommandFlags.PreferReplica);
    }

    [Fact]
    public async Task Get_works_as_expected_when_disconnected()
    {
        _isConnected = false;
        var value = _fixture.Create<string>();
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(ci =>
            {
                return _serializer.Serialize(value);
            });
        var actualValue = await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        actualValue.Should().Be(null);
    }

    [Fact]
    public async Task Get_has_no_redis_exceptions()
    {
        _database.StringGetAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisException("test"));
        var actualValue = await Sut.GetAsync<int?>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        actualValue.Should().Be(default(int?));
    }

    [Fact]
    public async Task Multi_get_works_as_expected()
    {
        var expectedValue = _fixture.Create<string>();
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k != null && k.Contains(_redisKey) && k.Contains(_redisMultiKey)), CommandFlags.PreferMaster)
            .Returns(ci =>
            {
                return [_serializer.Serialize(expectedValue), _serializer.Serialize(expectedValue)];
            });
        var actualValue = await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);
        actualValue.Should().BeEquivalentTo(new KeyValuePair<CacheKey, string>[] { new(_cacheKey, expectedValue), new(_multiKey, expectedValue) });
    }

    [Fact]
    public async Task Multi_get_reads_each_slot_with_its_own_command()
    {
        GiveKeysDifferentSlots();
        var (first, second) = (_fixture.Create<string>(), _fixture.Create<string>());
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisKey })), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(first)]);
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisMultiKey })), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(second)]);

        var actual = await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().Equal(new KeyValuePair<CacheKey, string?>(_cacheKey, first), new KeyValuePair<CacheKey, string?>(_multiKey, second));
        await _database.Received(2).StringGetAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>());
        HitCount.Should().Be(1);
        _telemetry.Metrics.Should().ContainSingle(m => m.Name.Contains(".Hits.") && m.Properties![TelemetryScope.KeysTag] == "2-10");
    }

    [Fact]
    public async Task Multi_get_keeps_the_slots_that_answered_when_one_does_not()
    {
        GiveKeysDifferentSlots();
        var first = _fixture.Create<string>();
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisKey })), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(first)]);
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisMultiKey })), CommandFlags.PreferMaster)
            .Returns([]);

        var actual = await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().Equal(new KeyValuePair<CacheKey, string?>(_cacheKey, first), new KeyValuePair<CacheKey, string?>(_multiKey, null));
    }

    [Fact]
    public async Task Multi_get_does_not_split_keys_the_key_prefix_puts_in_one_slot()
    {
        // KeyPrefix mirrors the prefix the application's connector applies with WithKeyPrefix, so a hash
        // tag there is what the server hashes; the composed keys alone say nothing about the slot.
        _cacheOptions.KeyPrefix = "{tag}:";
        GiveKeysDifferentSlots();
        _database.Multiplexer.GetHashSlot(_redisKey.Prepend(_cacheOptions.KeyPrefix)).Returns(7);
        _database.Multiplexer.GetHashSlot(_redisMultiKey.Prepend(_cacheOptions.KeyPrefix)).Returns(7);
        var expectedValue = _fixture.Create<string>();
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k != null && k.Contains(_redisKey) && k.Contains(_redisMultiKey)), CommandFlags.PreferMaster)
            .Returns(_ => [_serializer.Serialize(expectedValue), _serializer.Serialize(expectedValue)]);

        var actualValue = await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        actualValue.Should().BeEquivalentTo(new KeyValuePair<CacheKey, string>[] { new(_cacheKey, expectedValue), new(_multiKey, expectedValue) });
        await _database.Received(1).StringGetAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Multi_get_hashes_the_prefix_the_connector_applies_when_KeyPrefix_is_not_set()
    {
        _cacheOptions.KeyPrefix = string.Empty;
        _database.ExecuteAsync("ECHO", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
            .Returns(RedisResult.Create((RedisValue)("{tag}:" + ConnectorKeyPrefix.ProbeMarker)));
        GiveKeysDifferentSlots();
        _database.Multiplexer.GetHashSlot(_redisKey.Prepend("{tag}:")).Returns(7);
        _database.Multiplexer.GetHashSlot(_redisMultiKey.Prepend("{tag}:")).Returns(7);
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), CommandFlags.PreferMaster)
            .Returns(ci => new RedisValue[ci.Arg<RedisKey[]>().Length]);

        await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        await _database.Received(1).StringGetAsync(Arg.Is<RedisKey[]>(k => k.Length == 2), CommandFlags.PreferMaster);
    }

    [Fact]
    public async Task A_multi_get_does_not_wait_for_a_connector_probe_still_in_flight()
    {
        // The slot grouping runs outside the pipeline's latency cap, so the configured prefix stands in rather than a wait.
        _cacheOptions.KeyPrefix = "{tag}:";
        _database.ExecuteAsync("ECHO", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
            .Returns(new TaskCompletionSource<RedisResult>().Task);
        GiveKeysDifferentSlots();
        _database.Multiplexer.GetHashSlot(_redisKey.Prepend("{tag}:")).Returns(7);
        _database.Multiplexer.GetHashSlot(_redisMultiKey.Prepend("{tag}:")).Returns(7);
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), CommandFlags.PreferMaster)
            .Returns(_ => [RedisValue.Null, RedisValue.Null]);

        var running = Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken).AsTask();
        running.IsCompleted.Should().BeTrue("the unresolved probe does not block the read");
        await ((Func<Task>)(() => running)).Should().NotThrowAsync();
    }

    [Fact]
    public async Task A_fallback_prefix_is_not_kept_while_the_connector_probe_can_still_answer()
    {
        _cacheOptions.KeyPrefix = string.Empty;
        _database.ExecuteAsync("ECHO", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
            .Returns(
                _ => Task.FromException<RedisResult>(new RedisException("not yet")),
                _ => Task.FromResult(RedisResult.Create((RedisValue)("{tag}:" + ConnectorKeyPrefix.ProbeMarker))));
        GiveKeysDifferentSlots();
        _database.Multiplexer.GetHashSlot(_redisKey.Prepend("{tag}:")).Returns(7);
        _database.Multiplexer.GetHashSlot(_redisMultiKey.Prepend("{tag}:")).Returns(7);
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), CommandFlags.PreferMaster)
            .Returns(ci => new RedisValue[ci.Arg<RedisKey[]>().Length]);
        var keys = new CacheKey[] { _cacheKey, _multiKey };

        await Sut.GetAsync<string>(keys, policy: null, token: testContextAccessor.Current.CancellationToken);
        await _database.Received(2).StringGetAsync(Arg.Is<RedisKey[]>(k => k.Length == 1), CommandFlags.PreferMaster);

        await Sut.GetAsync<string>(keys, policy: null, token: testContextAccessor.Current.CancellationToken);
        await _database.Received(1).StringGetAsync(Arg.Is<RedisKey[]>(k => k.Length == 2), CommandFlags.PreferMaster);
    }

    [Fact]
    public async Task Multi_get_splits_keys_the_key_prefix_puts_in_different_slots()
    {
        _cacheOptions.KeyPrefix = "prefix:";
        _database.Multiplexer.GetHashSlot(_redisKey.Prepend(_cacheOptions.KeyPrefix)).Returns(1);
        _database.Multiplexer.GetHashSlot(_redisMultiKey.Prepend(_cacheOptions.KeyPrefix)).Returns(2);
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), CommandFlags.PreferMaster)
            .Returns(ci => new RedisValue[ci.Arg<RedisKey[]>().Length]);

        await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        await _database.Received(2).StringGetAsync(Arg.Is<RedisKey[]>(k => k.Length == 1), CommandFlags.PreferMaster);
    }

    [Fact]
    public async Task Multi_get_cache_entries_reads_each_slot_with_its_own_get_and_pttls()
    {
        GiveKeysDifferentSlots();
        var (first, second) = (_fixture.Create<string>(), _fixture.Create<string>());
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisKey })), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(first)]);
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisMultiKey })), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(second)]);
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns(TimeSpan.FromMinutes(5));
        _database.KeyTimeToLiveAsync(_redisMultiKey, CommandFlags.PreferMaster).Returns(TimeSpan.FromMinutes(10));

        var actual = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Select(e => (e.Key, e.Value.Value, e.Value.Expiration)).Should().Equal(
            (_cacheKey, first, Now.AddMinutes(5)),
            (_multiKey, second, Now.AddMinutes(10)));
    }

    [Fact]
    public async Task Multi_remove_deletes_each_slot_with_its_own_command()
    {
        GiveKeysDifferentSlots();
        _database.KeyDeleteAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>()).Returns(1L);

        var removed = await Sut.RemoveAsync<string>([_cacheKey, _multiKey], testContextAccessor.Current.CancellationToken);

        removed.Should().BeTrue();
        await _database.Received(1).KeyDeleteAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisKey })), CommandFlags.DemandMaster);
        await _database.Received(1).KeyDeleteAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisMultiKey })), CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task Multi_remove_reports_failure_when_one_slot_fails()
    {
        GiveKeysDifferentSlots();
        _database.KeyDeleteAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisKey })), Arg.Any<CommandFlags>()).Returns(1L);
        _database.KeyDeleteAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisMultiKey })), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisException("test"));

        var removed = await Sut.RemoveAsync<string>([_cacheKey, _multiKey], testContextAccessor.Current.CancellationToken);

        removed.Should().BeFalse();
        await _database.Received(1).KeyDeleteAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisKey })), CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task Multi_set_writes_each_slot_in_its_own_transaction()
    {
        GiveKeysDifferentSlots();
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var (first, second) = (_fixture.Create<string>(), _fixture.Create<string>());

        var stored = await Sut.SetAsync(new KeyValuePair<CacheKey, string?>[] { new(_cacheKey, first), new(_multiKey, second) }, _fixture.Create<TimeSpan>(), policy: null, token: testContextAccessor.Current.CancellationToken);

        stored.Should().BeTrue();
        _database.Received(2).CreateTransaction(Arg.Any<object?>());
        await _transaction.Received(2).ExecuteAsync(CommandFlags.DemandMaster);
        await _transaction.Received(1).StringSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.Always, CommandFlags.DemandMaster);
        await _transaction.Received(1).StringSetAsync(_redisMultiKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.Always, CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task Multi_get_keeps_the_slots_that_answered_when_one_throws()
    {
        GiveKeysDifferentSlots();
        var first = _fixture.Create<string>();
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisKey })), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(first)]);
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisMultiKey })), CommandFlags.PreferMaster)
            .ThrowsAsync(new RedisException("test"));

        var actual = await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().Equal(new KeyValuePair<CacheKey, string?>(_cacheKey, first), new KeyValuePair<CacheKey, string?>(_multiKey, null));
    }

    [Fact]
    public async Task A_multi_set_whose_second_slot_fails_to_start_returns_only_after_the_first_slot_has_written()
    {
        GiveKeysDifferentSlots();
        var written = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var failing = Substitute.For<ITransaction>();
        failing.When(t => t.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()))
            .Do(_ => throw new RedisException("test"));
        _database.CreateTransaction(Arg.Any<object?>()).Returns(_transaction, failing);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(written.Task);
        var value = _fixture.Create<string>();

        var set = Sut.SetAsync(new KeyValuePair<CacheKey, string?>[] { new(_cacheKey, value), new(_multiKey, value) }, _fixture.Create<TimeSpan>(), policy: null, token: testContextAccessor.Current.CancellationToken).AsTask();

        set.IsCompleted.Should().BeFalse("the first slot's write still holds the serialized payload");
        written.SetResult(true);
        (await set).Should().BeFalse();
    }

    [Fact]
    public async Task Multi_set_reports_failure_when_one_slot_does_not_commit()
    {
        GiveKeysDifferentSlots();
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true, false);
        var value = _fixture.Create<string>();

        var stored = await Sut.SetAsync(new KeyValuePair<CacheKey, string?>[] { new(_cacheKey, value), new(_multiKey, value) }, _fixture.Create<TimeSpan>(), policy: null, token: testContextAccessor.Current.CancellationToken);

        stored.Should().BeFalse();
        await _transaction.Received(2).ExecuteAsync(CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task Multi_get_still_reports_a_miss_when_the_connection_cannot_be_resolved()
    {
        // The slot check reads the multiplexer, so a Redis that cannot be reached must not turn a
        // graceful miss into a thrown connection error.
        _connector.Database.Throws(new RedisException("test"));
        var actual = await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);
        actual.Should().BeEquivalentTo(new KeyValuePair<CacheKey, string?>[] { new(_cacheKey, null), new(_multiKey, null) });
    }

    [Fact]
    public async Task Multi_get_has_no_redis_exceptions()
    {
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisException("test"));
        var actualValue = await Sut.GetAsync<int?>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);
        actualValue.Should().BeEquivalentTo(new KeyValuePair<CacheKey, int?>[] { new(_cacheKey, default), new(_multiKey, default) });
    }

    [Fact]
    public async Task Multi_get_returns_defaults_without_redis_or_telemetry_when_disconnected()
    {
        _isConnected = false;

        var actual = await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEquivalentTo(new KeyValuePair<CacheKey, string?>[] { new(_cacheKey, default), new(_multiKey, default) });
        await _database.DidNotReceive().StringGetAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>());
        HitCount.Should().Be(0);
        MissCount.Should().Be(0);
    }

    [Fact]
    public async Task Single_get_tracks_one_hit_for_the_key()
    {
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(ci => _serializer.Serialize(_fixture.Create<string>()));

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        HitCount.Should().Be(1);
        MissCount.Should().Be(0);
    }

    [Fact]
    public async Task Single_get_tracks_one_miss_for_the_key()
    {
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(RedisValue.Null);

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        HitCount.Should().Be(0);
        MissCount.Should().Be(1);
    }

    [Fact]
    public async Task Multi_get_emits_one_metric_per_operation_with_key_count()
    {
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k != null && k.Contains(_redisKey) && k.Contains(_redisMultiKey)), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(_fixture.Create<string>()), RedisValue.Null]);

        await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        HitCount.Should().Be(1);
        MissCount.Should().Be(0);
        _telemetry.Metrics.Should().ContainSingle(m => m.Name.Contains(".Hits.") && m.Properties![TelemetryScope.KeysTag] == "2-10");
    }

    [Fact]
    public async Task Multi_get_emits_one_miss_metric_when_no_values_returned()
    {
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), CommandFlags.PreferMaster)
            .Returns([]);

        await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        HitCount.Should().Be(0);
        MissCount.Should().Be(1);
        _telemetry.Metrics.Should().ContainSingle(m => m.Name.Contains(".Misses.") && m.Properties![TelemetryScope.KeysTag] == "2-10");
    }

    [Fact]
    public async Task Multi_get_returns_defaults_when_value_array_is_partial()
    {
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k != null && k.Contains(_redisKey) && k.Contains(_redisMultiKey)), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(_fixture.Create<string>())]);

        var actual = await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        actual.Should().BeEquivalentTo(new KeyValuePair<CacheKey, string?>[] { new(_cacheKey, default), new(_multiKey, default) });
        HitCount.Should().Be(0);
        MissCount.Should().Be(1);
    }

    [Theory]
    [InlineData("set")]
    [InlineData("set many")]
    [InlineData("try add")]
    [InlineData("get or add")]
    public async Task A_write_over_the_large_value_threshold_logs_one_warning(string write)
    {
        AuditLargeValues();

        await WriteLargeAsync(write);

        LargeValueWarnings().Should().Be(1);
    }

    // With only the composed key, a policy that leaves this key readable never gets asked and the whole key is masked.
    [Theory]
    [InlineData("set")]
    [InlineData("set many")]
    [InlineData("try add")]
    [InlineData("get or add")]
    public async Task A_large_write_names_the_callers_key_so_the_masking_policy_decides(string write)
    {
        AuditLargeValues();
        var policy = Substitute.For<IKeyMaskingPolicy>();
        policy.ShouldMask(default).ReturnsForAnyArgs(false);
        _fixture.Inject(policy);

        await WriteLargeAsync(write);

        LargeValueMessages().Should().ContainSingle().Which.Should().Contain(_redisKey.ToString());
    }

    [Fact]
    public async Task A_large_write_logs_nothing_when_auditing_is_off()
    {
        AuditLargeValues(enabled: false);

        await WriteLargeAsync("set");

        LargeValueWarnings().Should().Be(0);
    }

    [Fact]
    public async Task A_write_under_the_large_value_threshold_logs_nothing()
    {
        AuditLargeValues();
        StubWrites();

        await Sut.SetAsync(_cacheKey, "a", TimeSpan.FromMinutes(1), policy: null, testContextAccessor.Current.CancellationToken);

        LargeValueWarnings().Should().Be(0);
    }

    // A value stored once by design would otherwise warn on every read of it; Redis 7 reads through the script, Redis 6 without it.
    [Theory]
    [InlineData(6)]
    [InlineData(7)]
    public async Task A_read_of_a_large_value_logs_nothing(int major)
    {
        _version = new(major, 4);
        AuditLargeValues();
        var large = new string('x', 2000);
        _database.StringGetAsync(_redisKey, Arg.Any<CommandFlags>()).Returns((RedisValue)_serializer.Serialize(large));
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>()).Returns((TimeSpan?)null);
        StubReadScript(_serializer.Serialize(large), -1);
        var token = testContextAccessor.Current.CancellationToken;

        (await Sut.GetAsync<string>(_cacheKey, policy: null, token: token)).Should().Be(large);
        (await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: token)).Value.Should().Be(large);

        LargeValueWarnings().Should().Be(0);
    }

    [Fact]
    public async Task Multi_set_metric_carries_the_key_count()
    {
        _transaction.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        await Sut.SetAsync(new KeyValuePair<CacheKey, string?>[] { new(_cacheKey, "a"), new(_multiKey, "b") }, policy: null, token: testContextAccessor.Current.CancellationToken);

        _telemetry.Metrics.Should().Contain(m => m.Name.Contains(".Hits.") && m.Properties![TelemetryScope.KeysTag] == "2-10");
    }

    [Fact]
    public async Task Multi_get_emits_one_miss_metric_on_redis_exception()
    {
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisException("test"));

        await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        HitCount.Should().Be(0);
        MissCount.Should().Be(1);
    }

    [Fact]
    public async Task GetCacheEntries_emits_one_metric_per_operation_with_key_count()
    {
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k != null && k.Contains(_redisKey) && k.Contains(_redisMultiKey)), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(_fixture.Create<string>()), RedisValue.Null]);
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster)
            .Returns(TimeSpan.FromMinutes(15));

        await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        HitCount.Should().Be(1);
        MissCount.Should().Be(0);
        _telemetry.Metrics.Should().ContainSingle(m => m.Name.Contains(".Hits.") && m.Properties![TelemetryScope.KeysTag] == "2-10");
    }

    [Fact]
    public async Task GetCacheEntries_emits_one_miss_metric_on_redis_exception()
    {
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisException("test"));

        await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        HitCount.Should().Be(0);
        MissCount.Should().Be(1);
    }

    [Fact]
    public async Task Multi_get_does_not_carry_keys_by_default()
    {
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k != null && k.Contains(_redisKey) && k.Contains(_redisMultiKey)), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(_fixture.Create<string>()), RedisValue.Null]);

        await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        ReadDeps.Should().BeEmpty();
    }

    [Fact]
    public async Task Multi_get_carries_key_per_hit_and_miss_when_opt_in()
    {
        _cacheOptions.KeyReadTelemetryEnabled = true;
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k != null && k.Contains(_redisKey) && k.Contains(_redisMultiKey)), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(_fixture.Create<string>()), RedisValue.Null]);

        await Sut.GetAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        ReadDeps.Should().Contain(d => d.Data == _redisKey.ToString() && d.Success && d.ResultCode == "Hit");
        ReadDeps.Should().Contain(d => d.Data == _redisMultiKey.ToString() && d.Success && d.ResultCode == "Miss");
    }

    [Fact]
    public async Task GetCacheEntries_carries_key_per_hit_and_miss_when_opt_in()
    {
        _cacheOptions.KeyReadTelemetryEnabled = true;
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k != null && k.Contains(_redisKey) && k.Contains(_redisMultiKey)), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(_fixture.Create<string>()), RedisValue.Null]);
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster)
            .Returns(TimeSpan.FromMinutes(15));

        await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        ReadDeps.Should().Contain(d => d.Data == _redisKey.ToString() && d.Success && d.ResultCode == "Hit");
        ReadDeps.Should().Contain(d => d.Data == _redisMultiKey.ToString() && d.Success && d.ResultCode == "Miss");
    }

    [Fact]
    public async Task Single_get_carries_key_when_opt_in()
    {
        _cacheOptions.KeyReadTelemetryEnabled = true;
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(ci => _serializer.Serialize(_fixture.Create<string>()));

        await Sut.GetAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        ReadDeps.Should().ContainSingle(d => d.Data == _redisKey.ToString() && d.Success && d.ResultCode == "Hit");
    }

    [Fact]
    public async Task GetCacheEntry_without_a_ttl_reports_the_maximum_expiration_on_the_get_and_pttl_read()
    {
        var expectedValue = _fixture.Create<string>();
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(_serializer.Serialize(expectedValue));
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns((TimeSpan?)null);

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Value.Should().Be(expectedValue);
        entry.Expiration.Should().Be(DateTimeOffset.MaxValue);
    }

    [Fact]
    public async Task GetCacheEntry_of_a_missing_key_is_a_miss_the_server_confirmed()
    {
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(RedisValue.Null);
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns((TimeSpan?)null);

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Found.Should().BeFalse();
        entry.Should().NotBeAssignableTo<IUnconfirmedMiss>();
    }

    [Fact]
    public async Task GetCacheEntry_of_a_missing_key_reports_the_miss_before_an_entry_factory_that_throws_fails_the_read()
    {
        _cacheOptions.EntryFactory = new NoMissEntryFactory();
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(RedisValue.Null);
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns((TimeSpan?)null);

        var reading = () => Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken).AsTask();

        (await reading.Should().ThrowAsync<InvalidOperationException>()).WithMessage(NoMissEntryFactory.Message);
        MissCount.Should().Be(1, "the server answered, so the read is a miss whatever the factory does next");
        HitCount.Should().Be(0);
    }

    [Fact]
    public async Task GetCacheEntry_asks_an_entry_factory_that_throws_for_the_miss_entry_only_after_Redis_answered_a_miss()
    {
        var factory = new NoMissEntryFactory();
        _cacheOptions.EntryFactory = factory;
        var askedBeforeTheRead = -1;
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(_ =>
        {
            askedBeforeTheRead = factory.MissesAsked;
            return RedisValue.Null;
        });
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns((TimeSpan?)null);

        var reading = () => Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken).AsTask();

        (await reading.Should().ThrowAsync<InvalidOperationException>()).WithMessage(NoMissEntryFactory.Message);
        askedBeforeTheRead.Should().Be(0, "the read went to Redis before the factory was asked for a miss entry");
        factory.MissesAsked.Should().Be(1);
    }

    [Fact]
    public async Task GetCacheEntry_the_caller_cancels_ends_cancelled_and_unreported_with_an_entry_factory_that_throws()
    {
        var factory = new NoMissEntryFactory();
        _cacheOptions.EntryFactory = factory;
        var pending = new TaskCompletionSource<RedisValue>(TaskCreationOptions.RunContinuationsAsynchronously);
        _database.StringGetAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(pending.Task);
        using var cts = new CancellationTokenSource();

        var reading = Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: cts.Token).AsTask();
        await cts.CancelAsync();
        pending.TrySetException(new OperationCanceledException(cts.Token));

        await reading.Invoking(r => r).Should().ThrowAsync<OperationCanceledException>("the read's own exception reaches the caller, not the factory's");
        factory.MissesAsked.Should().Be(0);
        MissCount.Should().Be(0, "a cancelled read is neither a hit nor a miss");
        HitCount.Should().Be(0);
    }

    [Fact]
    public async Task GetCacheEntry_that_hits_asks_the_entry_factory_for_no_miss_entry()
    {
        var factory = new NoMissEntryFactory();
        _cacheOptions.EntryFactory = factory;
        var expectedValue = _fixture.Create<string>();
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(_serializer.Serialize(expectedValue));
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns(TimeSpan.FromMinutes(5));

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Value.Should().Be(expectedValue);
        factory.MissesAsked.Should().Be(0);
        HitCount.Should().Be(1);
    }

    [Fact]
    public async Task GetCacheEntry_whose_read_fails_is_a_miss_the_server_did_not_confirm()
    {
        _database.StringGetAsync(_redisKey, Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisTimeoutException(CommandFlags.None, "timed out", CommandStatus.Sent));

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Found.Should().BeFalse();
        entry.Should().BeAssignableTo<IUnconfirmedMiss>();
    }

    [Fact]
    public async Task GetCacheEntry_the_pipeline_refuses_is_a_miss_the_server_did_not_confirm()
    {
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Read).Returns(new RefusingPipeline());

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Found.Should().BeFalse();
        entry.Should().BeAssignableTo<IUnconfirmedMiss>();
        await _database.DidNotReceive().StringGetAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetCacheEntries_whose_read_fails_are_misses_the_server_did_not_confirm()
    {
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisTimeoutException(CommandFlags.None, "timed out", CommandStatus.Sent));

        var entries = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        entries.Select(e => e.Key).Should().Equal(_cacheKey, _multiKey);
        entries.Should().AllSatisfy(e =>
        {
            e.Value.Found.Should().BeFalse();
            e.Value.Should().BeAssignableTo<IUnconfirmedMiss>();
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetCacheEntry_whose_anchored_re_read_of_a_windowed_frame_fails_is_a_miss_the_server_did_not_confirm(bool refused)
    {
        var frame = EntryFrame.Write(_serializer.Serialize("winner"), Now.AddMinutes(1), TimeSpan.FromMinutes(1), null);
        var pipeline = new RefusingOnceToldPipeline();
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Read).Returns(pipeline);
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(frame);
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns(_ =>
        {
            // The late read answered; the anchored read that follows is the one that is refused.
            pipeline.Refusing = refused;
            return TimeSpan.FromMinutes(2);
        });
        var failed = Substitute.For<ITransaction>();
        failed.ExecuteAsync(CommandFlags.DemandMaster).Returns(Task.FromException<bool>(new RedisException("injected")));
        _database.CreateTransaction().Returns(failed);

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Found.Should().BeFalse();
        entry.Should().BeAssignableTo<IUnconfirmedMiss>("the frame has a window, so only the anchored read could say whether the key holds a value");
        _database.Received(refused ? 0 : 1).CreateTransaction();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetCacheEntry_whose_anchored_read_fails_is_a_miss_the_server_did_not_confirm(bool refused)
    {
        _cacheOptions.EntryMetadataEnabled = true;
        var frameWrites = Substitute.For<UiPath.Caching.Negotiation.IEntryFrameWrites>();
        frameWrites.Configured.Returns(true);
        frameWrites.Allowed.Returns(true);
        typeof(RedisCache).GetProperty(nameof(RedisCache.FrameWrites), BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(Sut, frameWrites);
        var windowed = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, FailSafeDistributedMaxStaleAge = TimeSpan.FromMinutes(1) };
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Read).Returns(new RefusingOnceToldPipeline { Refusing = refused });
        var failed = Substitute.For<ITransaction>();
        failed.ExecuteAsync(CommandFlags.DemandMaster).Returns(Task.FromException<bool>(new RedisException("injected")));
        _database.CreateTransaction().Returns(failed);

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, windowed, token: testContextAccessor.Current.CancellationToken);

        entry.Found.Should().BeFalse();
        entry.Should().BeAssignableTo<IUnconfirmedMiss>("the anchored read is the only read of a windowed format");
    }

    [Fact]
    public async Task GetCacheEntries_whose_anchored_re_read_of_windowed_frames_fails_are_misses_the_server_did_not_confirm()
    {
        var frame = EntryFrame.Write(_serializer.Serialize("winner"), Now.AddMinutes(1), TimeSpan.FromMinutes(1), null);
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), CommandFlags.PreferMaster).Returns([frame, frame]);
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster).Returns(TimeSpan.FromMinutes(2));
        var failed = Substitute.For<ITransaction>();
        failed.ExecuteAsync(CommandFlags.DemandMaster).Returns(Task.FromException<bool>(new RedisException("injected")));
        _database.CreateTransaction().Returns(failed);

        var entries = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        entries.Select(e => e.Key).Should().Equal(_cacheKey, _multiKey);
        entries.Should().AllSatisfy(e =>
        {
            e.Value.Found.Should().BeFalse();
            e.Value.Should().BeAssignableTo<IUnconfirmedMiss>("the frames have a window, so only the anchored read could say whether the keys hold a value");
        });
    }

    [Fact]
    public async Task GetCacheEntries_whose_anchored_re_read_answers_but_a_value_fails_to_decode_are_misses_the_server_confirmed()
    {
        var frame = EntryFrame.Write(_serializer.Serialize("winner"), Now.AddMinutes(1), TimeSpan.FromMinutes(1), null);
        var broken = EntryFrame.Write("{\"broken"u8, Now.AddMinutes(1), TimeSpan.FromMinutes(1), null);
        var ttl = TimeSpan.FromMinutes(2);
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), CommandFlags.PreferMaster).Returns([frame, frame]);
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster).Returns(ttl);
        _transaction.ExecuteAsync(CommandFlags.DemandMaster).Returns(true);
        _transaction.StringGetAsync(Arg.Any<RedisKey[]>(), CommandFlags.DemandMaster).Returns([RedisValue.Null, broken]);
        _transaction.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.DemandMaster).Returns(ttl);
        _database.CreateTransaction().Returns(_transaction);

        var entries = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        entries.Select(e => e.Key).Should().Equal(_cacheKey, _multiKey);
        entries.Should().AllSatisfy(e =>
        {
            e.Value.Found.Should().BeFalse();
            e.Value.Should().NotBeAssignableTo<IUnconfirmedMiss>("the anchored read answered, so a value that fails to decode says nothing about the server");
        });
    }

    [Fact]
    public async Task GetCacheEntries_marks_as_unconfirmed_only_the_keys_of_the_slot_whose_read_failed()
    {
        GiveKeysDifferentSlots();
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisKey })), CommandFlags.PreferMaster)
            .ThrowsAsync(new RedisTimeoutException(CommandFlags.None, "timed out", CommandStatus.Sent));
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k.SequenceEqual(new[] { _redisMultiKey })), CommandFlags.PreferMaster)
            .Returns([RedisValue.Null]);
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster).Returns((TimeSpan?)null);

        var entries = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        entries.Select(e => e.Key).Should().Equal(_cacheKey, _multiKey);
        entries.Select(e => e.Value.Found).Should().AllBeEquivalentTo(false);
        entries[0].Value.Should().BeAssignableTo<IUnconfirmedMiss>("its slot's read failed");
        entries[1].Value.Should().NotBeAssignableTo<IUnconfirmedMiss>("its slot's read answered that the key is absent");
    }

    [Fact]
    public async Task GetCacheEntries_of_missing_keys_are_misses_the_server_confirmed()
    {
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>())
            .Returns([RedisValue.Null, RedisValue.Null]);
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns((TimeSpan?)null);

        var entries = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        entries.Should().AllSatisfy(e =>
        {
            e.Value.Found.Should().BeFalse();
            e.Value.Should().NotBeAssignableTo<IUnconfirmedMiss>();
        });
    }

    [Fact]
    public async Task GetCacheEntry_of_a_missing_key_is_not_found_on_the_get_and_pttl_read()
    {
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(RedisValue.Null);
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns((TimeSpan?)null);

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Found.Should().BeFalse();
    }

    [Fact]
    public async Task ReadSnapshot_takes_the_value_and_its_remaining_ttl_from_one_transaction()
    {
        var snapshot = _fixture.Create<string>();
        var ttl = TimeSpan.FromMinutes(9);
        _transaction.StringGetAsync(_redisKey, CommandFlags.DemandMaster).Returns(_serializer.Serialize(snapshot));
        _transaction.KeyTimeToLiveAsync(_redisKey, CommandFlags.DemandMaster).Returns(ttl);
        _transaction.ExecuteAsync(CommandFlags.DemandMaster).Returns(true);
        // Two separate commands could pair the value before a replacement with the lifetime after it.
        _database.StringGetAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(_serializer.Serialize("replaced"));
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(ttl);

        var entry = (await Sut.ReadSnapshotAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken)).Entry!;

        entry.Value.Should().Be(snapshot);
        entry.Expiration.Should().Be(_clock.UtcNow.Add(ttl));
        await _transaction.Received(1).ExecuteAsync(CommandFlags.DemandMaster);
        await _database.DidNotReceive().StringGetAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().KeyTimeToLiveAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task ReadSnapshot_without_a_ttl_reads_as_no_deadline()
    {
        _transaction.StringGetAsync(_redisKey, CommandFlags.DemandMaster).Returns(_serializer.Serialize(_fixture.Create<string>()));
        _transaction.KeyTimeToLiveAsync(_redisKey, CommandFlags.DemandMaster).Returns((TimeSpan?)null);
        _transaction.ExecuteAsync(CommandFlags.DemandMaster).Returns(true);

        var entry = (await Sut.ReadSnapshotAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken)).Entry!;

        entry.Expiration.Should().Be(DateTimeOffset.MaxValue);
    }

    [Fact]
    public async Task ReadSnapshot_reports_a_failed_read_as_failed_where_a_plain_read_answers_a_miss()
    {
        _transaction.StringGetAsync(_redisKey, CommandFlags.DemandMaster).Returns(_serializer.Serialize(_fixture.Create<string>()));
        _transaction.KeyTimeToLiveAsync(_redisKey, CommandFlags.DemandMaster).Returns(TimeSpan.FromMinutes(9));
        _transaction.ExecuteAsync(CommandFlags.DemandMaster).Returns(Task.FromException<bool>(new RedisException("lost")));
        _database.StringGetAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(Task.FromException<RedisValue>(new RedisException("lost")));
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(Task.FromException<TimeSpan?>(new RedisException("lost")));

        var plain = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        var snapshot = await Sut.ReadSnapshotAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        plain.Found.Should().BeFalse();
        snapshot.Should().Be(new SnapshotRead<string>(SnapshotOutcome.Failed, null));
    }

    [Fact]
    public async Task ReadSnapshot_takes_the_value_and_its_remaining_ttl_from_one_script_on_the_primary_v7()
    {
        _version = new(7, 0);
        var snapshot = _fixture.Create<string>();
        var ttl = TimeSpan.FromMinutes(9);
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Is<RedisKey[]?>(k => k != null && k.Length == 1 && k[0] == _redisKey), Arg.Any<RedisValue[]?>(), CommandFlags.DemandMaster)
            .Returns(RedisResult.Create([RedisResult.Create((RedisValue)_serializer.Serialize(snapshot)), RedisResult.Create((RedisValue)(long)ttl.TotalMilliseconds)]));

        var entry = (await Sut.ReadSnapshotAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken)).Entry!;

        entry.Value.Should().Be(snapshot);
        entry.Expiration.Should().Be(_clock.UtcNow.Add(ttl));
        await _database.Received(1).ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), CommandFlags.DemandMaster);
        _database.DidNotReceive().CreateTransaction(Arg.Any<object?>());
    }

    [Fact]
    public async Task ReadSnapshot_falls_back_to_the_transaction_when_the_server_refuses_the_script_v7()
    {
        _version = new(7, 0);
        var snapshot = _fixture.Create<string>();
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'eval_ro' command"));
        _transaction.StringGetAsync(_redisKey, CommandFlags.DemandMaster).Returns(_serializer.Serialize(snapshot));
        _transaction.KeyTimeToLiveAsync(_redisKey, CommandFlags.DemandMaster).Returns(TimeSpan.FromMinutes(9));
        _transaction.ExecuteAsync(CommandFlags.DemandMaster).Returns(true);

        var entry = (await Sut.ReadSnapshotAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken)).Entry!;

        entry.Value.Should().Be(snapshot);
        await _database.Received(1).ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), CommandFlags.DemandMaster);
        await _transaction.Received(1).ExecuteAsync(CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task ReadSnapshot_sends_no_script_on_v7_when_read_scripts_are_off()
    {
        _version = new(7, 0);
        _cacheOptions.ReadScriptsEnabled = false;
        var snapshot = _fixture.Create<string>();
        _transaction.StringGetAsync(_redisKey, CommandFlags.DemandMaster).Returns(_serializer.Serialize(snapshot));
        _transaction.KeyTimeToLiveAsync(_redisKey, CommandFlags.DemandMaster).Returns(TimeSpan.FromMinutes(9));
        _transaction.ExecuteAsync(CommandFlags.DemandMaster).Returns(true);

        var entry = (await Sut.ReadSnapshotAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken)).Entry!;

        entry.Value.Should().Be(snapshot);
        await _transaction.Received(1).ExecuteAsync(CommandFlags.DemandMaster);
        await _database.DidNotReceive().ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task ReadSnapshot_reads_a_null_script_reply_as_a_missing_key_v7()
    {
        _version = new(7, 0);
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), CommandFlags.DemandMaster)
            .Returns(RedisResult.Create(RedisValue.Null));

        var snapshot = await Sut.ReadSnapshotAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        snapshot.Should().Be(new SnapshotRead<string>(SnapshotOutcome.Absent, null));
        _database.DidNotReceive().CreateTransaction(Arg.Any<object?>());
    }

    [Fact]
    public async Task GetCacheEntry_reads_with_a_get_and_a_pttl_and_no_transaction()
    {
        var expectedValue = _fixture.Create<string>();
        var expectedTtl = TimeSpan.FromMinutes(15);
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_serializer.Serialize(expectedValue));
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(expectedTtl);

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Value.Should().Be(expectedValue);
        entry.Expiration.Should().Be(_clock.UtcNow.Add(expectedTtl));
        await _database.Received(1).StringGetAsync(_redisKey, CommandFlags.PreferMaster);
        await _database.Received(1).KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster);
        await _database.DidNotReceive().KeyExpireTimeAsync(_redisKey, Arg.Any<CommandFlags>());
        _database.DidNotReceive().CreateTransaction();
        await _database.DidNotReceive().ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetCacheEntry_sends_the_pair_again_when_the_read_is_retried()
    {
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Read).Returns(new RetryOnceResiliencePipeline());
        var expected = _fixture.Create<string>();
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(Task.FromException<RedisValue>(new RedisException("lost")), Task.FromResult((RedisValue)_serializer.Serialize(expected)));
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns(Task.FromException<TimeSpan?>(new RedisException("lost")), Task.FromResult<TimeSpan?>(TimeSpan.FromMinutes(15)));

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Value.Should().Be(expected);
    }

    [Fact]
    public async Task Reads_run_the_read_pipeline_as_bool()
    {
        // One breaker per result type, so any other type would trip on its own.
        var pipeline = new RecordingResiliencePipeline();
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Read).Returns(pipeline);

        await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        pipeline.ResultTypes.Should().OnlyContain(t => t == typeof(bool)).And.HaveCount(2);
    }

    [Fact]
    public async Task A_failed_pair_leaves_no_unobserved_result()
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
            await ReadThroughAFailingPairAsync(marker);
#pragma warning disable S1215 // The test needs the unobserved task exception to surface now.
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
    public async Task GetCacheEntries_sends_the_reads_again_when_the_read_is_retried()
    {
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Read).Returns(new RetryOnceResiliencePipeline());
        var expected = _fixture.Create<string>();
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), CommandFlags.PreferMaster).Returns(Task.FromException<RedisValue[]>(new RedisException("lost")), Task.FromResult(new RedisValue[] { _serializer.Serialize(expected), RedisValue.Null }));
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster).Returns(Task.FromException<TimeSpan?>(new RedisException("lost")), Task.FromResult<TimeSpan?>(TimeSpan.FromMinutes(15)));

        var entries = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        entries[0].Value.Value.Should().Be(expected);
    }

    [Fact]
    public async Task GetCacheEntry_reads_value_and_expire_time_in_one_script_on_redis_v7()
    {
        _version = new(7, 0);
        var expectedValue = _fixture.Create<string>();
        var expectedExpiration = Now.AddMinutes(15);
        StubReadScript(_serializer.Serialize(expectedValue), expectedExpiration.ToUnixTimeMilliseconds());

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Value.Should().Be(expectedValue);
        entry.Expiration.Should().BeCloseTo(expectedExpiration, TimeSpan.FromMilliseconds(1));
    }

    [Fact]
    public async Task GetCacheEntry_misses_when_the_script_finds_no_key_v7()
    {
        _version = new(7, 0);
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .Returns(RedisResult.Create(RedisValue.Null));

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Found.Should().BeFalse();
        MissCount.Should().Be(1);
    }

    [Fact]
    public async Task GetCacheEntry_falls_back_to_the_pair_for_good_when_scripts_are_denied_v7()
    {
        _version = new(7, 0);
        var expectedValue = _fixture.Create<string>();
        var expectedExpiration = Now.AddMinutes(15);
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'eval_ro' command"));
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_serializer.Serialize(expectedValue));
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(TimeSpan.FromMinutes(15));

        var first = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        var second = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        first.Value.Should().Be(expectedValue);
        second.Value.Should().Be(expectedValue);
        first.Expiration.Should().Be(expectedExpiration);
        await _database.Received(1).ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetCacheEntry_keeps_the_read_script_when_the_acl_refuses_only_the_key_v7()
    {
        _version = new(7, 0);
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM No permissions to access a key"));

        _ = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        _ = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        await _database.Received(2).ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().StringGetAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetCacheEntry_keeps_the_read_script_when_the_acl_refuses_only_the_key_after_a_script_worked_v7()
    {
        _version = new(7, 0);
        var keyRefused = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM No permissions to access a key");
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .Returns(
                _ => Task.FromResult(RedisResult.Create(RedisValue.Null)),
                _ => Task.FromException<RedisResult>(keyRefused),
                _ => Task.FromResult(RedisResult.Create(RedisValue.Null)));

        _ = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        _ = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        _ = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        await _database.Received(3).ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().StringGetAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    /// <summary>The server's deadline is on the server's clock, so a v7 server is asked for the time left, as any other is.</summary>
    [Fact]
    public async Task ExpireTime_on_a_v7_server_is_the_TTL_added_to_the_node_clock_not_the_server_deadline()
    {
        _version = new(7, 2, 4);
        _database.KeyExpireTimeAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns((DateTime?)Now.AddHours(1).UtcDateTime);
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(TimeSpan.FromMinutes(15));

        (await Sut.ExpireTimeAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken)).Should().Be(Now.AddMinutes(15));

        await _database.DidNotReceive().KeyExpireTimeAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public void Read_scripts_are_on_by_default() => new RedisCacheOptions().ReadScriptsEnabled.Should().BeTrue();

    /// <summary>The default never sends a script to a server without EVAL_RO, so it is safe before Redis 7.</summary>
    [Fact]
    public async Task GetCacheEntry_reads_without_a_script_before_redis_v7_by_default()
    {
        _version = new(6, 2);
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(RedisValue.Null);

        (await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken)).Found.Should().BeFalse();

        await _database.DidNotReceive().ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task GetOrAddResult_records_its_reads_under_its_own_operation_name(bool readScripts)
    {
        _version = new(7, 0);
        _cacheOptions.ReadScriptsEnabled = readScripts;
        _cacheOptions.KeyReadTelemetryEnabled = true;
        var payload = _serializer.Serialize("cached");
        _database.StringGetWithExpiryAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(new RedisValueWithExpiry(payload, TimeSpan.FromMinutes(5)));
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .Returns(RedisResult.Create([payload, (RedisValue)(Now.AddMinutes(5).ToUnixTimeMilliseconds())]));
        _database.StringGetAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(payload);
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(TimeSpan.FromMinutes(5));

        var hit = await ((ICache)Sut).GetOrAddResultAsync<string>(_cacheKey, static _ => throw new InvalidOperationException("ran on a hit"), TimeSpan.FromMinutes(5), null, testContextAccessor.Current.CancellationToken);

        hit.WasGenerated.Should().BeFalse();
        ReadDeps.Should().Contain(d => d.Data == _redisKey.ToString() && d.Name == nameof(ICache.GetOrAddResultAsync));
    }

    [Fact]
    public async Task GetCacheEntry_sends_the_script_on_v7_with_the_default_options()
    {
        _version = new(7, 0);
        _cacheOptions.ReadScriptsEnabled = new RedisCacheOptions().ReadScriptsEnabled;
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .Returns(RedisResult.Create(RedisValue.Null));

        (await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken)).Found.Should().BeFalse();

        await _database.Received().ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().StringGetAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetCacheEntry_sends_no_script_on_v7_when_read_scripts_are_off()
    {
        _version = new(7, 0);
        _cacheOptions.ReadScriptsEnabled = false;
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(RedisValue.Null);

        (await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken)).Found.Should().BeFalse();

        await _database.DidNotReceive().ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetCacheEntry_keeps_scripts_after_a_timeout_once_a_script_has_worked_v7()
    {
        _version = new(7, 0);
        var expectedValue = _fixture.Create<string>();
        var hit = RedisResult.Create([RedisResult.Create((RedisValue)_serializer.Serialize(expectedValue)), RedisResult.Create((RedisValue)(-1))]);
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .Returns(
                Task.FromResult(hit),
                Task.FromException<RedisResult>(new RedisTimeoutException(CommandFlags.None, "timed out", CommandStatus.Sent)),
                Task.FromResult(hit));

        var first = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        var second = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        var third = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        first.Value.Should().Be(expectedValue);
        second.Found.Should().BeFalse();
        third.Value.Should().Be(expectedValue);
    }

    [Fact]
    public async Task GetCacheEntry_falls_back_to_the_pair_for_good_when_the_server_replies_to_the_first_script_with_an_error_v7()
    {
        _version = new(7, 0);
        var expectedValue = _fixture.Create<string>();
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "ERR unsupported by this proxy"));
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(_serializer.Serialize(expectedValue));
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns(TimeSpan.FromMinutes(5));

        var first = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        var second = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        first.Value.Should().Be(expectedValue);
        second.Value.Should().Be(expectedValue);
        await _database.Received(1).ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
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
    public async Task GetCacheEntry_keeps_scripts_when_the_first_script_gets_no_reply_or_a_transient_one_v7(string failure)
    {
        _version = new(7, 0);
        var expectedValue = _fixture.Create<string>();
        var hit = RedisResult.Create([RedisResult.Create((RedisValue)_serializer.Serialize(expectedValue)), RedisResult.Create((RedisValue)(-1))]);
        Exception error = failure switch
        {
            "timeout" => new RedisTimeoutException(CommandFlags.None, "timed out", CommandStatus.Sent),
            "connection" => new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost"),
            "disposed" => new ObjectDisposedException("multiplexer"),
            _ => new RedisServerException(RedisErrorKind.None, CommandFlags.None, failure),
        };
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .Returns(Task.FromException<RedisResult>(error), Task.FromResult(hit));

        var first = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        var second = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        first.Found.Should().BeFalse();
        second.Value.Should().Be(expectedValue);
        await _database.Received(2).ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().StringGetAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetCacheEntry_falls_back_to_the_pair_when_the_script_command_is_unknown_v7()
    {
        _version = new(7, 0);
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisCommandException("This operation has been disabled in the command-map and cannot be used: EVAL_RO"));
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(RedisValue.Null);

        (await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken)).Found.Should().BeFalse();
    }

    [Fact]
    public async Task GetCacheEntry_returns_default_when_disconnected()
    {
        _isConnected = false;
        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        entry.Should().NotBeNull();
        entry.Value.Should().BeNull();
    }

    [Fact]
    public async Task GetCacheEntries_reads_an_mget_and_a_pttl_per_key_without_a_transaction()
    {
        var expected = _fixture.Create<string>();
        var expectedTtl = TimeSpan.FromMinutes(15);
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k != null && k.Contains(_redisKey) && k.Contains(_redisMultiKey)), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(expected), _serializer.Serialize(expected)]);
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster)
            .Returns(expectedTtl);

        var entries = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        entries.Should().HaveCount(2);
        entries[0].Value.Value.Should().Be(expected);
        entries[1].Value.Value.Should().Be(expected);
        entries[0].Value.Expiration.Should().Be(_clock.UtcNow.Add(expectedTtl));
        await _database.Received(1).StringGetAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>());
        await _database.Received(2).KeyTimeToLiveAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        _database.DidNotReceive().CreateTransaction();
    }

    [Fact]
    public async Task GetCacheEntries_returns_defaults_when_disconnected()
    {
        _isConnected = false;
        var entries = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);
        entries.Should().HaveCount(2);
        entries.Should().AllSatisfy(kv => kv.Value.Value.Should().BeNull());
    }

    [Fact]
    public async Task GetCacheEntry_validates_null_key_when_disconnected()
    {
        _isConnected = false;
        Func<Task> act = async () => await Sut.GetCacheEntryAsync<string>((string?)null!, policy: null, token: testContextAccessor.Current.CancellationToken);
        await act.Should().ThrowAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task GetCacheEntries_validates_null_key_when_disconnected()
    {
        _isConnected = false;
        Func<Task> act = async () => await Sut.GetCacheEntriesAsync<string>([(string?)null!], policy: null, token: testContextAccessor.Current.CancellationToken);
        await act.Should().ThrowAsync<ArgumentNullException>();
    }

    /// <summary>A read reports what storage holds; a default is a write-side rule, and <c>ExpireTimeAsync</c> agrees.</summary>
    [Fact]
    public async Task GetCacheEntry_reports_no_ttl_as_MaxValue_even_when_a_default_is_configured_v7()
    {
        _version = new(7, 0);
        var expectedValue = _fixture.Create<string>();
        _cacheOptions.DefaultExpiration = TimeSpan.FromHours(1);
        StubReadScript(_serializer.Serialize(expectedValue), -1);

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Value.Should().Be(expectedValue);
        entry.Expiration.Should().Be(DateTimeOffset.MaxValue);
    }

    [Fact]
    public async Task GetCacheEntry_returns_max_value_when_remote_has_no_ttl_and_no_default_v7()
    {
        _version = new(7, 0);
        var expectedValue = _fixture.Create<string>();
        _cacheOptions.DefaultExpiration = null;
        StubReadScript(_serializer.Serialize(expectedValue), -1);

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Value.Should().Be(expectedValue);
        entry.Expiration.Should().Be(DateTimeOffset.MaxValue);
    }

    [Fact]
    public async Task GetCacheEntries_returns_defaults_on_redis_exception()
    {
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisException("test"));
        var entries = await Sut.GetCacheEntriesAsync<int?>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);
        entries.Should().HaveCount(2);
        entries.Should().AllSatisfy(kv => kv.Value.Value.Should().BeNull());
    }

    [Fact]
    public async Task GetCacheEntries_returns_defaults_and_records_miss_when_a_per_key_subtask_throws()
    {
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k != null && k.Contains(_redisKey) && k.Contains(_redisMultiKey)), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(_fixture.Create<string>()), _serializer.Serialize(_fixture.Create<string>())]);
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns(TimeSpan.FromMinutes(5));
        _database.KeyTimeToLiveAsync(_redisMultiKey, CommandFlags.PreferMaster).ThrowsAsync(new RedisException("ttl boom"));

        var entries = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        entries.Should().HaveCount(2);
        entries.Should().AllSatisfy(kv => kv.Value.Value.Should().BeNull());
        HitCount.Should().Be(0);
        MissCount.Should().Be(1);
    }

    [Fact]
    public async Task GetCacheEntry_returns_default_on_redis_exception()
    {
        _database.StringGetAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisException("test"));
        var entry = await Sut.GetCacheEntryAsync<int?>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        entry.Should().NotBeNull();
        entry.Value.Should().BeNull();
    }

    [Fact]
    public async Task GetCacheEntry_reads_the_pair_from_master_by_default()
    {
        var expectedValue = _fixture.Create<string>();
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_serializer.Serialize(expectedValue));
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(TimeSpan.FromMinutes(15));

        await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        await _database.Received(1).StringGetAsync(_redisKey, CommandFlags.PreferMaster);
        await _database.Received(1).KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster);
    }

    [Fact]
    public async Task GetCacheEntries_reads_from_master_by_default()
    {
        _database.StringGetAsync(Arg.Any<RedisKey[]>(), CommandFlags.PreferMaster)
            .Returns([RedisValue.Null, RedisValue.Null]);
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster)
            .Returns(TimeSpan.FromMinutes(15));

        await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        await _database.Received(1).StringGetAsync(Arg.Any<RedisKey[]>(), CommandFlags.PreferMaster);
        await _database.Received(2).KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster);
    }

    [Fact]
    public async Task GetCacheEntries_reads_values_and_expirations_with_one_script_v7()
    {
        _version = new(7, 0);
        var expected = _fixture.Create<string>();
        var expectedExpiration = Now.AddMinutes(15);
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Is<RedisKey[]?>(k => k != null && k.Length == 2), Arg.Any<RedisValue[]?>(), CommandFlags.PreferMaster)
            .Returns(RedisResult.Create(
            [
                RedisResult.Create((RedisValue)_serializer.Serialize(expected)),
                RedisResult.Create((RedisValue)expectedExpiration.ToUnixTimeMilliseconds()),
                RedisResult.Create(RedisValue.Null, ResultType.BulkString),
                RedisResult.Create((RedisValue)(-2)),
            ]));

        var entries = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        entries.Should().HaveCount(2);
        entries[0].Value.Value.Should().Be(expected);
        entries[0].Value.Expiration.Should().BeCloseTo(expectedExpiration, TimeSpan.FromMilliseconds(1));
        entries[1].Value.Found.Should().BeFalse();
        _database.DidNotReceive().CreateTransaction();
    }

    [Fact]
    public async Task GetCacheEntries_falls_back_to_the_pair_when_scripts_are_denied_v7()
    {
        _version = new(7, 0);
        var expected = _fixture.Create<string>();
        var expectedExpiration = Now.AddMinutes(15);
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Any<RedisKey[]?>(), Arg.Any<RedisValue[]?>(), Arg.Any<CommandFlags>())
            .ThrowsAsync(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'eval_ro' command"));
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k != null && k.Contains(_redisKey) && k.Contains(_redisMultiKey)), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(expected), _serializer.Serialize(expected)]);
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster)
            .Returns(TimeSpan.FromMinutes(15));

        var entries = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        entries.Should().AllSatisfy(kv => kv.Value.Value.Should().Be(expected));
        entries[0].Value.Expiration.Should().Be(expectedExpiration);
        await _database.Received(1).KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetCacheEntries_returns_empty_array_for_empty_keys()
    {
        var entries = await Sut.GetCacheEntriesAsync<string>([], policy: null, token: testContextAccessor.Current.CancellationToken);

        entries.Should().BeEmpty();
        await _transaction.DidNotReceive().ExecuteAsync(Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetCacheEntry_returns_default_when_transaction_fails()
    {
        _transaction.StringGetAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(_serializer.Serialize(_fixture.Create<string>()));
        _transaction.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(TimeSpan.FromMinutes(15));
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(false);

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Should().NotBeNull();
        entry.Value.Should().BeNull();
    }

    [Fact]
    public async Task GetCacheEntries_returns_defaults_when_transaction_fails()
    {
        _transaction.StringGetAsync(Arg.Any<RedisKey[]>(), CommandFlags.PreferMaster)
            .Returns([_serializer.Serialize(_fixture.Create<string>()), _serializer.Serialize(_fixture.Create<string>())]);
        _transaction.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster)
            .Returns(TimeSpan.FromMinutes(15));
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(false);

        var entries = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        entries.Should().HaveCount(2);
        entries.Should().AllSatisfy(kv => kv.Value.Value.Should().BeNull());
    }

    [Theory]
    [InlineData(null, null, true, 0)]
    [InlineData("v1", null, false, 0)]
    [InlineData(null, "myValue", true, 1)]
    public Task GetOrAdd_works_as_expected_timespan_expiration(string? redisReturn, string? generatorReturn, bool expectedGeneratorCall, int stringSetCalls) =>
        GetOrAdd_works_as_expected(redisReturn, generatorReturn, expectedGeneratorCall, stringSetCalls, typeof(TimeSpan));

    [Theory]
    [InlineData(null, null, true, 0)]
    [InlineData("v1", null, false, 0)]
    [InlineData(null, "myValue", true, 1)]
    public Task GetOrAdd_works_as_expected_datetime_expiration(string? redisReturn, string? generatorReturn, bool expectedGeneratorCall, int stringSetCalls) =>
        GetOrAdd_works_as_expected(redisReturn, generatorReturn, expectedGeneratorCall, stringSetCalls, typeof(DateTimeOffset));

    [Theory]
    [InlineData(null, null, true, 0)]
    [InlineData("v1", null, false, 0)]
    [InlineData(null, "myValue", true, 1)]
    public Task GetOrAdd_works_as_expected_no_expiration(string? redisReturn, string? generatorReturn, bool expectedGeneratorCall, int stringSetCalls) =>
        GetOrAdd_works_as_expected(redisReturn, generatorReturn, expectedGeneratorCall, stringSetCalls, typeof(object));

    [Fact]
    public async Task GetOrAdd_null_generator()
    {
        Func<CancellationToken, Task<string?>> generator = default!;
        Func<Task> act = async () => await Sut.GetOrAddAsync(_fixture.Create<string>(), generator, (CachePolicy?)null, testContextAccessor.Current.CancellationToken);
        await act.Should().ThrowAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task GetOrAdd_generator()
    {
        var expectedValue = _fixture.Create<string?>();
        Task<string?> Generator(CancellationToken _) => Task.FromResult(expectedValue);
        var actual = await Sut.GetOrAddAsync(_fixture.Create<string>(), (Func<CancellationToken, Task<string?>>)Generator, TimeSpan.FromSeconds(5), token: testContextAccessor.Current.CancellationToken);
        actual.Should().Be(expectedValue);
    }

    [Fact]
    public async Task GetOrAdd_stateful_generator_receives_its_state_on_a_miss_and_is_stored()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var calls = 0;

        var actual = await ((ICache)Sut).GetOrAddAsync<string, string>(_cacheKey, "state", (state, _) => { calls++; return Task.FromResult<string?>(state + "!"); }, TimeSpan.FromSeconds(5), policy: null, token);

        actual.Should().Be("state!");
        calls.Should().Be(1);
        await _database.Received(1).StringSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetOrAdd_stateful_generator_does_not_run_on_a_hit()
    {
        var token = testContextAccessor.Current.CancellationToken;
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(_serializer.Serialize("cached"));

        var actual = await ((ICache)Sut).GetOrAddAsync<string, string>(_cacheKey, "state", static (_, _) => throw new InvalidOperationException("the generator ran on a hit"), policy: null, token);

        actual.Should().Be("cached");
    }

    [Fact]
    public async Task GetOrAdd_stateful_policy_FactoryTimeout_cancels_slow_generator()
    {
        using var caller = new CancellationTokenSource();
        var policy = new CachePolicy { FactoryTimeout = TimeSpan.FromMilliseconds(50) };

        async Task<string?> Act() => await ((ICache)Sut).GetOrAddAsync<string, int>(_cacheKey, 1, SlowGenerator, policy, caller.Token);

        var running = Act();
        await _time.WaitForTimerAsync(testContextAccessor.Current.CancellationToken);
        _time.Advance(TimeSpan.FromMilliseconds(50));
        await ((Func<Task>)(() => running)).Should().ThrowAsync<TimeoutException>();

        async Task<string?> SlowGenerator(int state, CancellationToken ct)
        {
            await new TaskCompletionSource().Task.WaitAsync(ct);
            return "never";
        }
    }

    [Fact]
    public async Task A_write_sent_late_carries_the_life_left_to_the_deadline_of_its_call()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var late = TimeSpan.FromMinutes(2);
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new LateSendPipeline(_time, late));
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);
        _database.KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>()).Returns(true);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var life = TimeSpan.FromMinutes(10);
        var left = life - late;

        (await Sut.SetAsync(_cacheKey, "a", life, policy: null, token)).Should().BeTrue();
        (await Sut.SetAsync(_cacheKey, "b", Now + life, policy: null, token)).Should().BeTrue();
        (await Sut.TryAddAsync(_cacheKey, "c", life, policy: null, token)).Should().BeTrue();
        (await Sut.SetAsync([new KeyValuePair<CacheKey, string?>(_cacheKey, "d")], life, policy: null, token)).Should().BeTrue();
        await Sut.RefreshAsync<string>(_cacheKey, life, policy: null, token);

        await _database.Received(2).StringSetAsync(_redisKey, Arg.Any<RedisValue>(), left, When.Always, CommandFlags.DemandMaster);
        await _database.Received(1).StringSetAsync(_redisKey, Arg.Any<RedisValue>(), left, When.NotExists, CommandFlags.DemandMaster);
        await _transaction.Received(1).StringSetAsync(_redisKey, Arg.Any<RedisValue>(), left, When.Always, CommandFlags.DemandMaster);
        await _database.Received(1).KeyExpireAsync(_redisKey, left, Arg.Any<CommandFlags>());
        await _database.DidNotReceive().StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), life, Arg.Any<When>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task A_null_written_without_cached_nulls_answers_false_when_the_pipeline_gives_its_removal_up()
    {
        var token = testContextAccessor.Current.CancellationToken;
        _cacheOptions.CacheNullValues = false;
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new RefusingPipeline());

        (await Sut.SetAsync<string>(_cacheKey, null, TimeSpan.FromMinutes(1), policy: null, token)).Should().BeFalse("the old value is still there");
    }

    [Fact]
    public async Task A_write_whose_life_runs_out_before_its_send_sends_nothing()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var life = TimeSpan.FromMinutes(10);
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new LateSendPipeline(_time, life));
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        (await Sut.SetAsync(_cacheKey, "a", life, policy: null, token)).Should().BeFalse();
        (await Sut.TryAddAsync(_cacheKey, "b", life, policy: null, token)).Should().BeFalse();
        (await Sut.SetAsync([new KeyValuePair<CacheKey, string?>(_cacheKey, "c")], life, policy: null, token)).Should().BeFalse();

        await _database.DidNotReceive().StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
        await _transaction.DidNotReceive().StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetOrAddWithExpiration_stores_for_the_time_left_until_the_returned_expiration()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var deadline = Now.AddMinutes(10);

        var actual = await ((ICache)Sut).GetOrAddWithExpirationAsync<string>(_cacheKey, _ => Task.FromResult(new GeneratedValue<string>("jwt", deadline)), policy: null, token);

        actual.Should().Be("jwt");
        await _database.Received(1).StringSetAsync(_redisKey, Arg.Any<RedisValue>(), TimeSpan.FromMinutes(10), When.Always, CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task GetOrAddWithExpiration_without_an_expiration_stores_for_the_policy_lifetime()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var policy = new CachePolicy { DistributedExpiration = TimeSpan.FromMinutes(30) };

        await ((ICache)Sut).GetOrAddWithExpirationAsync<string>(_cacheKey, _ => Task.FromResult(new GeneratedValue<string>("jwt")), policy, token);

        await _database.Received(1).StringSetAsync(_redisKey, Arg.Any<RedisValue>(), TimeSpan.FromMinutes(30), When.Always, CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task GetOrAddWithExpiration_does_not_store_a_value_that_has_already_expired()
    {
        var token = testContextAccessor.Current.CancellationToken;

        var actual = await ((ICache)Sut).GetOrAddWithExpirationAsync<string>(_cacheKey, _ => Task.FromResult(new GeneratedValue<string>("jwt", Now.AddMinutes(-1))), policy: null, token);

        actual.Should().Be("jwt");
        await _database.DidNotReceiveWithAnyArgs().StringSetAsync(default, default, (TimeSpan?)null, default, default);
    }

    [Fact]
    public async Task GetOrAddWithExpiration_stateful_generator_receives_its_state_on_a_miss_and_is_stored()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var deadline = Now.AddMinutes(10);

        var actual = await ((ICache)Sut).GetOrAddWithExpirationAsync<string, DateTimeOffset>(_cacheKey, deadline, static (expiration, _) => Task.FromResult(new GeneratedValue<string>("jwt", expiration)), policy: null, token);

        actual.Should().Be("jwt");
        await _database.Received(1).StringSetAsync(_redisKey, Arg.Any<RedisValue>(), TimeSpan.FromMinutes(10), When.Always, CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task GetOrAddWithExpiration_stateful_does_not_run_the_generator_on_a_hit()
    {
        var token = testContextAccessor.Current.CancellationToken;
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(_serializer.Serialize("cached"));

        var actual = await ((ICache)Sut).GetOrAddWithExpirationAsync<string, int>(_cacheKey, 1, static (_, _) => throw new InvalidOperationException("the generator ran on a hit"), policy: null, token);

        actual.Should().Be("cached");
    }

    [Fact]
    public async Task GetOrAddWithExpiration_does_not_run_the_generator_on_a_hit()
    {
        var token = testContextAccessor.Current.CancellationToken;
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(_serializer.Serialize("cached"));

        var actual = await ((ICache)Sut).GetOrAddWithExpirationAsync<string>(_cacheKey, _ => throw new InvalidOperationException("the generator ran on a hit"), policy: null, token);

        actual.Should().Be("cached");
    }

    [Fact]
    public async Task GetOrAdd_concurrent_misses_on_one_key_share_one_generator_run_and_one_write()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        async Task<string?> Generate(CancellationToken _)
        {
            Interlocked.Increment(ref calls);
            started.TrySetResult();
            await release.Task;
            return "loaded";
        }

        var firstRead = Sut.GetOrAddAsync(_cacheKey, Generate, TimeSpan.FromSeconds(5), policy: null, token);
        var first = firstRead.AsTask();
        await started.Task.WaitAsync(token);
        var others = Enumerable.Range(0, 9).Select(_ => Sut.GetOrAddAsync(_cacheKey, Generate, TimeSpan.FromSeconds(5), policy: null, token).AsTask()).ToArray();
        release.SetResult();

        (await Task.WhenAll(others.Append(first))).Should().AllBe("loaded");
        calls.Should().Be(1);
        await _database.Received(1).StringGetAsync(_redisKey, Arg.Any<CommandFlags>());
        await _database.Received(1).StringSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetOrAdd_calls_whose_redis_keys_differ_for_one_cache_key_do_not_share_a_run()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var tenant = new AsyncLocal<string?>();
        RedisKey tenantA = "tenant-a:" + _cacheKey;
        RedisKey tenantB = "tenant-b:" + _cacheKey;
        _redisKeyStrategy.GetRedisKey(_cacheKey).Returns(_ => tenant.Value == "a" ? tenantA : tenantB);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        Func<CancellationToken, Task<string?>> Generate(string value) => async _ =>
        {
            Interlocked.Increment(ref calls);
            started.TrySetResult();
            await release.Task;
            return value;
        };

        tenant.Value = "a";
        var firstRead = Sut.GetOrAddAsync(_cacheKey, Generate("from-a"), TimeSpan.FromSeconds(5), policy: null, token);
        var first = firstRead.AsTask();
        await started.Task.WaitAsync(token);
        tenant.Value = "b";
        var second = Sut.GetOrAddAsync(_cacheKey, Generate("from-b"), TimeSpan.FromSeconds(5), policy: null, token).AsTask();
        release.SetResult();

        (await first).Should().Be("from-a");
        (await second).Should().Be("from-b");
        calls.Should().Be(2);
        await _database.Received(1).StringGetAsync(tenantA, Arg.Any<CommandFlags>());
        await _database.Received(1).StringGetAsync(tenantB, Arg.Any<CommandFlags>());
        await _database.Received(1).StringSetAsync(tenantA, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
        await _database.Received(1).StringSetAsync(tenantB, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetOrAdd_callers_whose_strategy_builds_a_fresh_equal_key_each_time_share_one_run()
    {
        var token = testContextAccessor.Current.CancellationToken;
        // As PrefixRedisKeyStrategy does: a new key per call, a byte prefix over the caller's text, so sharing rests on value equality.
        var prefix = System.Text.Encoding.UTF8.GetBytes(_prefix + ":");
        var suffix = ((string)_redisKey!)[(_prefix.Length + 1)..];
        _redisKeyStrategy.GetRedisKey(_cacheKey).Returns(_ => new RedisKey(suffix).Prepend(prefix));
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        async Task<string?> Generate(CancellationToken _)
        {
            Interlocked.Increment(ref calls);
            started.TrySetResult();
            await release.Task;
            return "shared";
        }

        var firstRead = Sut.GetOrAddAsync(_cacheKey, Generate, TimeSpan.FromSeconds(5), policy: null, token);
        var first = firstRead.AsTask();
        await started.Task.WaitAsync(token);
        var second = Sut.GetOrAddAsync(_cacheKey, Generate, TimeSpan.FromSeconds(5), policy: null, token).AsTask();
        release.SetResult();

        (await first).Should().Be("shared");
        (await second).Should().Be("shared");
        calls.Should().Be(1);
        await _database.Received(1).StringGetAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetOrAdd_calls_for_one_redis_key_with_different_value_types_do_not_share_a_run()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        async Task<string?> GenerateText(CancellationToken _)
        {
            Interlocked.Increment(ref calls);
            started.TrySetResult();
            await release.Task;
            return "text";
        }

        async Task<int?> GenerateNumber(CancellationToken _)
        {
            Interlocked.Increment(ref calls);
            await release.Task;
            return 42;
        }

        var textRead = Sut.GetOrAddAsync(_cacheKey, GenerateText, TimeSpan.FromSeconds(5), policy: null, token);
        var text = textRead.AsTask();
        await started.Task.WaitAsync(token);
        var number = Sut.GetOrAddAsync<int?>(_cacheKey, GenerateNumber, TimeSpan.FromSeconds(5), policy: null, token).AsTask();
        release.SetResult();

        (await text).Should().Be("text");
        (await number).Should().Be(42);
        calls.Should().Be(2);
    }

    [Fact]
    public async Task GetOrAdd_concurrent_callers_on_a_cached_key_share_one_read_and_run_no_generator()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var release = new TaskCompletionSource<RedisValue>(TaskCreationOptions.RunContinuationsAsynchronously);
        var reads = 0;
        _database.StringGetAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(_ =>
        {
            Interlocked.Increment(ref reads);
            return release.Task;
        });
        var generated = 0;
        Task<string?> Generate(CancellationToken _)
        {
            Interlocked.Increment(ref generated);
            return Task.FromResult<string?>("generated");
        }

        var callers = Enumerable.Range(0, 10).Select(_ => Sut.GetOrAddAsync(_cacheKey, Generate, TimeSpan.FromSeconds(5), policy: null, token).AsTask()).ToArray();
        release.SetResult(_serializer.Serialize("cached"));

        (await Task.WhenAll(callers)).Should().AllBe("cached");
        reads.Should().Be(1);
        generated.Should().Be(0);
    }

    [Fact]
    public async Task GetOrAdd_sequential_callers_read_once_each()
    {
        var token = testContextAccessor.Current.CancellationToken;
        _database.StringGetAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(_serializer.Serialize("cached"));

        static Task<string?> Generate(CancellationToken _) => throw new InvalidOperationException("the generator ran on a hit");

        for (var i = 0; i < 3; i++)
        {
            (await Sut.GetOrAddAsync(_cacheKey, Generate, TimeSpan.FromSeconds(5), policy: null, token)).Should().Be("cached");
        }

        await _database.Received(3).StringGetAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetOrAdd_a_caller_after_a_run_ended_reads_once_and_finds_the_written_value()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var reads = 0;
        _database.StringGetAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(_ =>
            Interlocked.Increment(ref reads) == 1 ? RedisValue.Null : (RedisValue)_serializer.Serialize("written"));
        var calls = 0;
        Task<string?> Generate(CancellationToken _)
        {
            calls++;
            return Task.FromResult<string?>("written");
        }

        (await Sut.GetOrAddAsync(_cacheKey, Generate, TimeSpan.FromSeconds(5), policy: null, token)).Should().Be("written");
        (await Sut.GetOrAddAsync(_cacheKey, Generate, TimeSpan.FromSeconds(5), policy: null, token)).Should().Be("written");

        calls.Should().Be(1);
        reads.Should().Be(2);
    }

    [Fact]
    public async Task GetOrAdd_a_failed_read_is_one_read_and_one_generator_run_for_every_joiner()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var release = new TaskCompletionSource<RedisValue>(TaskCreationOptions.RunContinuationsAsynchronously);
        var reads = 0;
        _database.StringGetAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(_ =>
        {
            Interlocked.Increment(ref reads);
            return release.Task;
        });
        var generated = 0;
        Task<string?> Generate(CancellationToken _)
        {
            Interlocked.Increment(ref generated);
            return Task.FromResult<string?>("generated");
        }

        var callers = Enumerable.Range(0, 5).Select(_ => Sut.GetOrAddAsync(_cacheKey, Generate, TimeSpan.FromSeconds(5), policy: null, token).AsTask()).ToArray();
        release.SetException(new InvalidOperationException("read failed"));

        (await Task.WhenAll(callers)).Should().AllBe("generated");
        reads.Should().Be(1);
        generated.Should().Be(1);
    }

    [Fact]
    public async Task GetOrAdd_the_expiring_generator_shares_one_read_between_concurrent_callers()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var release = new TaskCompletionSource<RedisValue>(TaskCreationOptions.RunContinuationsAsynchronously);
        var reads = 0;
        _database.StringGetAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(_ =>
        {
            Interlocked.Increment(ref reads);
            return release.Task;
        });

        var callers = Enumerable.Range(0, 10)
            .Select(_ => ((ICache)Sut).GetOrAddWithExpirationAsync<string>(_cacheKey, _ => throw new InvalidOperationException("the generator ran on a hit"), policy: null, token).AsTask())
            .ToArray();
        release.SetResult(_serializer.Serialize("cached"));

        (await Task.WhenAll(callers)).Should().AllBe("cached");
        reads.Should().Be(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetOrAddResult_joining_a_plain_run_on_a_warm_key_reports_the_entry_deadline(bool expiringGenerator)
    {
        var token = testContextAccessor.Current.CancellationToken;
        var release = new TaskCompletionSource<RedisValue>(TaskCreationOptions.RunContinuationsAsynchronously);
        _database.StringGetAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(_ => release.Task);
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(TimeSpan.FromMinutes(3));

        var plain = expiringGenerator
            ? ((ICache)Sut).GetOrAddWithExpirationAsync<string>(_cacheKey, _ => throw new InvalidOperationException("the generator ran on a hit"), policy: null, token).AsTask()
            : ((ICache)Sut).GetOrAddAsync<string>(_cacheKey, _ => throw new InvalidOperationException("the generator ran on a hit"), TimeSpan.FromMinutes(5), policy: null, token).AsTask();
        var result = ((ICache)Sut).GetOrAddResultAsync<string>(_cacheKey, _ => throw new InvalidOperationException("the generator ran on a hit"), TimeSpan.FromMinutes(5), null, token).AsTask();
        result.IsCompleted.Should().BeFalse("it joins the plain call's read");
        release.SetResult(_serializer.Serialize("cached"));

        (await plain).Should().Be("cached");
        (await result).Should().Be(new CacheResult<string>("cached", Now.AddMinutes(3), WasGenerated: false));
        await _database.Received(1).StringGetAsync(_redisKey, Arg.Any<CommandFlags>());
        await _database.DidNotReceive().StringGetWithExpiryAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetOrAddResult_joining_a_plain_run_on_a_cold_key_reports_what_the_run_stored_without_a_ttl_read()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var release = new TaskCompletionSource<RedisValue>(TaskCreationOptions.RunContinuationsAsynchronously);
        _database.StringGetAsync(_redisKey, Arg.Any<CommandFlags>()).Returns(_ => release.Task);
        _database.StringSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);

        var plain = ((ICache)Sut).GetOrAddAsync<string>(_cacheKey, _ => Task.FromResult<string?>("generated"), TimeSpan.FromMinutes(5), policy: null, token).AsTask();
        var result = ((ICache)Sut).GetOrAddResultAsync<string>(_cacheKey, _ => throw new InvalidOperationException("the joiner's generator ran"), TimeSpan.FromMinutes(5), null, token).AsTask();
        release.SetResult(RedisValue.Null);

        (await plain).Should().Be("generated");
        (await result).Should().Be(new CacheResult<string>("generated", Now.AddMinutes(5), WasGenerated: false));
        await _database.DidNotReceive().KeyTimeToLiveAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetOrAdd_misses_on_different_keys_do_not_share_a_run()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var calls = 0;
        Task<string?> Generate(CancellationToken _)
        {
            Interlocked.Increment(ref calls);
            return Task.FromResult<string?>("loaded");
        }

        var firstAdd = Sut.GetOrAddAsync(_cacheKey, Generate, TimeSpan.FromSeconds(5), policy: null, token);
        await Task.WhenAll(
            firstAdd.AsTask(),
            Sut.GetOrAddAsync(_multiKey, Generate, TimeSpan.FromSeconds(5), policy: null, token).AsTask());

        calls.Should().Be(2);
    }

    [Fact]
    public async Task GetOrAdd_a_caller_that_cancels_stops_waiting_and_the_run_is_cancelled_once_all_have()
    {
        var token = testContextAccessor.Current.CancellationToken;
        using var firstCancellation = CancellationTokenSource.CreateLinkedTokenSource(token);
        using var secondCancellation = CancellationTokenSource.CreateLinkedTokenSource(token);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<string?> Generate(CancellationToken ct)
        {
            started.TrySetResult();
            var waiting = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var registration = ct.Register(() =>
            {
                cancelled.TrySetResult();
                waiting.TrySetCanceled(ct);
            });
            return await waiting.Task;
        }

        var firstRead = Sut.GetOrAddAsync(_cacheKey, Generate, TimeSpan.FromSeconds(5), policy: null, firstCancellation.Token);
        var first = firstRead.AsTask();
        await started.Task.WaitAsync(token);
        var second = Sut.GetOrAddAsync(_cacheKey, Generate, TimeSpan.FromSeconds(5), policy: null, secondCancellation.Token).AsTask();

        await firstCancellation.CancelAsync();
        await ((Func<Task>)(() => first)).Should().ThrowAsync<OperationCanceledException>();
        cancelled.Task.IsCompleted.Should().BeFalse("a caller still waits for the run");
        await secondCancellation.CancelAsync();
        await ((Func<Task>)(() => second)).Should().ThrowAsync<OperationCanceledException>();
        await cancelled.Task.WaitAsync(token);
    }

    [Fact]
    public async Task GetOrAdd_a_failed_run_fails_the_callers_that_joined_it_and_the_next_call_starts_a_new_one()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<string?> Failing(CancellationToken _)
        {
            started.TrySetResult();
            await release.Task;
            throw new InvalidOperationException("the load failed");
        }

        var firstRead = Sut.GetOrAddAsync(_cacheKey, Failing, TimeSpan.FromSeconds(5), policy: null, token);
        var first = firstRead.AsTask();
        await started.Task.WaitAsync(token);
        var second = Sut.GetOrAddAsync(_cacheKey, Failing, TimeSpan.FromSeconds(5), policy: null, token).AsTask();
        release.SetResult();

        await ((Func<Task>)(() => first)).Should().ThrowAsync<InvalidOperationException>();
        await ((Func<Task>)(() => second)).Should().ThrowAsync<InvalidOperationException>();
        (await Sut.GetOrAddAsync(_cacheKey, _ => Task.FromResult<string?>("again"), TimeSpan.FromSeconds(5), policy: null, token)).Should().Be("again");
    }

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
        _database.StringGetAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(_ => (RedisValue)_serializer.Serialize("v"));
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);
        _database.KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        CacheKey[] keys = [_cacheKey, _multiKey];
        KeyValuePair<CacheKey, string?>[] pairs = [new(_cacheKey, "a"), new(_multiKey, "b")];

        static Task Started<T>(ValueTask<T> call) => call.AsTask();
        var calls = new Task[]
        {
            Started(Sut.GetAsync<string>(_cacheKey, policy: null, token)),
            Started(Sut.GetAsync<string>(keys, policy: null, token)),
            Started(Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token)),
            Started(Sut.GetCacheEntriesAsync<string>(keys, policy: null, token)),
            Started(Sut.GetOrAddAsync(_cacheKey, _ => Task.FromResult<string?>("g"), TimeSpan.FromMinutes(1), policy: null, token)),
            Started(Sut.SetAsync<string>(_cacheKey, "a", TimeSpan.FromMinutes(1), policy: null, token)),
            Started(Sut.SetAsync(pairs, TimeSpan.FromMinutes(1), policy: null, token)),
            Started(Sut.TryAddAsync<string>(_cacheKey, "a", TimeSpan.FromMinutes(1), policy: null, token)),
            Started(Sut.RemoveAsync<string>(_cacheKey, token)),
            Started(Sut.RemoveAsync<string>(keys, token)),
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
    public async Task A_multi_key_command_gives_up_on_a_pending_first_connect_when_the_pipeline_does()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var never = new TaskCompletionSource();
        ValueTaskStubs.Returns(_connector.ConnectAsync(Arg.Any<CancellationToken>()), _ => new ValueTask(never.Task));
        var givingUp = new GivingUpPipeline(TimeSpan.FromMilliseconds(50), _time);
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Read).Returns(givingUp);
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Write).Returns(givingUp);
        CacheKey[] keys = [_cacheKey, _multiKey];
        KeyValuePair<CacheKey, string?>[] pairs = [new(_cacheKey, "a"), new(_multiKey, "b")];

        // A wait outside the pipeline would hold every call for as long as the connect takes, here forever.
        static Task<T> Capped<T>(ValueTask<T> call, CancellationToken token) => call.AsTask().WaitAsync(token);
        var reads = Capped(Sut.GetAsync<string>(keys, policy: null, token), token);
        var entries = Capped(Sut.GetCacheEntriesAsync<string>(keys, policy: null, token), token);
        var set = Capped(Sut.SetAsync(pairs, TimeSpan.FromMinutes(1), policy: null, token), token);
        var removed = Capped(Sut.RemoveAsync<string>(keys, token), token);

        (await reads).Should().OnlyContain(kv => kv.Value == null);
        (await entries).Should().OnlyContain(kv => !kv.Value.Found);
        (await set).Should().BeFalse();
        (await removed).Should().BeFalse();
    }

    [Theory]
    [InlineData("set")]
    [InlineData("remove")]
    public async Task A_write_the_applications_pipeline_gave_up_during_the_first_connect_is_never_sent(string write)
    {
        var token = testContextAccessor.Current.CancellationToken;
        var connected = new TaskCompletionSource();
        ValueTaskStubs.Returns(_connector.ConnectAsync(Arg.Any<CancellationToken>()), _ => new ValueTask(connected.Task));
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Write).Returns(new GivingUpPipeline(TimeSpan.FromSeconds(1), _time));

        var given = write == "set"
            ? Sut.SetAsync<string>(_cacheKey, "a", TimeSpan.FromMinutes(1), policy: null, token).AsTask()
            : Sut.RemoveAsync<string>(_cacheKey, token).AsTask();
        (await given).Should().BeFalse();
        _database.ClearReceivedCalls();
        connected.SetResult();

        _database.ReceivedCalls().Select(call => call.GetMethodInfo().Name).Should().BeEmpty("the caller was told that the write failed, and its buffer is in use again");
    }

    [Fact]
    public async Task GetOrAdd_when_disconnected_runs_generator_without_redis_probe()
    {
        _isConnected = false;
        var expected = _fixture.Create<string>();
        var generatorCalled = false;
        Task<string?> Generator(CancellationToken _)
        {
            generatorCalled = true;
            return Task.FromResult<string?>(expected);
        }

        var actual = await Sut.GetOrAddAsync(_cacheKey, (Func<CancellationToken, Task<string?>>)Generator, TimeSpan.FromSeconds(5), token: testContextAccessor.Current.CancellationToken);

        actual.Should().Be(expected);
        generatorCalled.Should().BeTrue();
        await _database.DidNotReceive().StringGetAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Refresh_timespan_works_as_expected()
    {
        var expiration =  _clock.UtcNow.AddDays(1);
        bool called = false;
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>())
            .Returns(ci =>
            {
                called = true;
                return Task.FromResult(_fixture.Create<bool>());
            });
        await Sut.RefreshAsync<string>(_cacheKey, expiration, token: testContextAccessor.Current.CancellationToken);
        called.Should().BeTrue();
    }

    [Fact]
    public async Task Refresh_datetime_works_as_expected()
    {
        var expiration = _fixture.Create<TimeSpan>();
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>())
            .Returns(ci =>
            {
                return _fixture.Create<bool>();
            });
        await Sut.RefreshAsync<string>(_cacheKey, expiration, token: testContextAccessor.Current.CancellationToken);
        await _database.Received(1).KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task Refresh_no_expiration_works_as_expected()
    {
        TimeSpan? actualExpiration = default;
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>())
            .Returns(ci =>
            {
                actualExpiration = ci.Arg<TimeSpan?>();
                return _fixture.Create<bool>();
            });
        await Sut.RefreshAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
        await _database.Received(1).KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>());
        actualExpiration.Should().NotBeNull();
        actualExpiration.Should().Be(_cacheOptions.DefaultExpiration.GetValueOrDefault());
    }

    [Fact]
    public async Task Refresh_with_no_expiration_and_no_default_takes_the_library_default()
    {
        _cacheOptions.DefaultExpiration = null;
        TimeSpan? actualExpiration = default;
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>())
            .Returns(ci =>
            {
                actualExpiration = ci.Arg<TimeSpan?>();
                return true;
            });

        await Sut.RefreshAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        await _database.DidNotReceive().KeyPersistAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        actualExpiration.Should().Be(CachePolicy.DefaultDistributedExpiration);
    }

    /// <summary>Unbounded is still reachable — it just has to be asked for.</summary>
    [Fact]
    public async Task Refresh_persists_the_key_when_the_default_is_configured_unbounded()
    {
        _cacheOptions.DefaultExpiration = TimeSpan.MaxValue;

        await Sut.RefreshAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        await _database.DidNotReceive().KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>());
        await _database.Received(1).KeyPersistAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
    }

    /// <summary>The per-call spelling of unbounded lands on the same PERSIST as the configured one.</summary>
    [Fact]
    public async Task Refresh_persists_the_key_for_a_per_call_unbounded_duration()
    {
        await Sut.RefreshAsync<string>(_cacheKey, TimeSpan.MaxValue, policy: null, token: testContextAccessor.Current.CancellationToken);

        await _database.DidNotReceive().KeyExpireAsync(Arg.Any<RedisKey>(), Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>());
        await _database.Received(1).KeyPersistAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task GetOrAdd_default_key_expiration()
    {
        TimeSpan? actualExpiration = default;
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>())
            .Returns(ci =>
            {
                actualExpiration = ci.Arg<TimeSpan?>();
                return _fixture.Create<bool>();
            });
        await Sut.GetOrAddAsync(_cacheKey, _ => Task.FromResult(_fixture.Create<string?>()), token: testContextAccessor.Current.CancellationToken);
        var expectedExpiration = _clock.UtcNow.Add(_cacheOptions.DefaultExpiration!.Value).Subtract(_clock.UtcNow);

        await _database.Received(1).StringSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Is<TimeSpan?>(t => expectedExpiration == t), When.Always, CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task GetOrAdd_policy_DistributedExpiration_overrides_default_when_caller_omits_expiration()
    {
        var policyTtl = TimeSpan.FromMinutes(7);
        var policy = new CachePolicy { DistributedExpiration = policyTtl };
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>())
            .Returns(_fixture.Create<bool>());

        await Sut.GetOrAddAsync(_cacheKey, _ => Task.FromResult(_fixture.Create<string?>()), policy: policy, token: testContextAccessor.Current.CancellationToken);

        await _database.Received(1).StringSetAsync(
            _redisKey,
            Arg.Any<RedisValue>(),
            Arg.Is<TimeSpan?>(t => t.HasValue && t.Value > policyTtl - TimeSpan.FromSeconds(5) && t.Value < policyTtl + TimeSpan.FromSeconds(5)),
            When.Always,
            CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task GetOrAdd_CacheOptions_DefaultCachePolicy_DistributedExpiration_drives_TTL_when_caller_omits_policy()
    {
        // Provider's DefaultExpiration is null so user DefaultCachePolicy.DistributedExpiration
        // fills the gap and drives TTL (provider wins per "specific over generic" otherwise).
        var defaultTtl = TimeSpan.FromMinutes(9);
        _cacheOptions.DefaultExpiration = null;
        _fixture.Inject(new CacheOptions
        {
            KeyNamespace = "test",
            ConnectionMonitorEnabled = true,
            DefaultCachePolicy = new CachePolicy { DistributedExpiration = defaultTtl },
        });
        Sut = null;
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>())
            .Returns(_fixture.Create<bool>());

        await Sut.GetOrAddAsync(_cacheKey, _ => Task.FromResult(_fixture.Create<string?>()), policy: null, token: testContextAccessor.Current.CancellationToken);

        await _database.Received(1).StringSetAsync(
            _redisKey,
            Arg.Any<RedisValue>(),
            Arg.Is<TimeSpan?>(t => t.HasValue && t.Value > defaultTtl - TimeSpan.FromSeconds(5) && t.Value < defaultTtl + TimeSpan.FromSeconds(5)),
            When.Always,
            CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task GetOrAdd_policy_FactoryTimeout_cancels_slow_generator()
    {
        // FactoryTimeout only surfaces as TimeoutException while the caller's own token is
        // uncancelled — see the catch filter in FactoryTimeout.RunAsync. Pass a token this test
        // owns rather than the ambient one the runner may cancel under load; the 50ms budget is
        // what bounds the call, so nothing here can hang.
        using var caller = new CancellationTokenSource();
        var policy = new CachePolicy { FactoryTimeout = TimeSpan.FromMilliseconds(50) };
        static async Task<string?> GenerateAsync(CancellationToken ct)
        {
            await new TaskCompletionSource().Task.WaitAsync(ct);
            return "never";
        }

        Task<string?>? generator = null;
        async Task<string?> Act() => await Sut.GetOrAddAsync(_cacheKey, ct => generator = GenerateAsync(ct), policy: policy, token: caller.Token);

        var running = Act();
        await _time.WaitForTimerAsync(testContextAccessor.Current.CancellationToken);
        _time.Advance(TimeSpan.FromMilliseconds(50));
        await ((Func<Task>)(() => running)).Should().ThrowAsync<TimeoutException>();
        generator.Should().NotBeNull();
        generator!.IsCanceled.Should().BeTrue();
    }

    [Fact]
    public async Task Batch_GetOrAdd_policy_FactoryTimeout_cancels_slow_generator()
    {
        var token = testContextAccessor.Current.CancellationToken;
        // FactoryTimeout only surfaces as TimeoutException while the caller's own token is
        // uncancelled — see the catch filter in FactoryTimeout.RunAsync. Pass a token this test
        // owns rather than the ambient one the runner may cancel under load; the 50ms budget is
        // what bounds the call, so nothing here can hang. The ambient token still guards the race
        // below.
        using var caller = new CancellationTokenSource();
        var policy = new CachePolicy { FactoryTimeout = TimeSpan.FromMilliseconds(50) };
        var entries = new KeyValuePair<CacheKey, string>[] { new(_cacheKey, "one"), new(_multiKey, "two") };
        static async Task<KeyValuePair<string, string?>[]> Generator(string[] _, CancellationToken ct)
        {
            await new TaskCompletionSource().Task.WaitAsync(ct);
            return [];
        }

        var call = ((ICache)Sut).GetOrAddAsync<string, string>(entries, Generator, policy, caller.Token).AsTask();

        await _time.WaitForTimerAsync(token);
        _time.Advance(TimeSpan.FromMilliseconds(50));
        var act = async () => await call;
        await act.Should().ThrowAsync<TimeoutException>();
    }

    [Fact]
    public async Task Batch_GetOrAdd_without_FactoryTimeout_returns_generator_values()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var policy = new CachePolicy { FactoryTimeout = null };
        var entries = new KeyValuePair<CacheKey, string>[] { new(_cacheKey, "one"), new(_multiKey, "two") };
        var calls = 0;
        Task<KeyValuePair<string, string?>[]> Generator(string[] states, CancellationToken _)
        {
            Interlocked.Increment(ref calls);
            return Task.FromResult(Array.ConvertAll(states, s => new KeyValuePair<string, string?>(s, s + "-value")));
        }

        var call = ((ICache)Sut).GetOrAddAsync<string, string>(entries, Generator, policy, token).AsTask();

        call.IsCompleted.Should().BeTrue("an untimed batch generator must not be cut short");
        var actual = await call;

        calls.Should().Be(1);
        actual.Should().Equal(
            new[] { new KeyValuePair<string, string?>("one", "one-value"), new KeyValuePair<string, string?>("two", "two-value") },
            "the untimed path still projects the generator's values onto the caller's states");
    }

    [Fact]
    public async Task Batch_GetOrAdd_argument_members_pass_the_argument_to_a_static_generator()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var entries = new KeyValuePair<CacheKey, string>[] { new(_cacheKey, "one"), new(_multiKey, "two") };
        var suffix = new Suffix("-value");

        var actual = new[]
        {
            await ((ICache)Sut).GetOrAddAsync<string, string, Suffix>(entries, suffix, static (s, states, _) => s.Apply(states), policy: null, token),
            await ((ICache)Sut).GetOrAddAsync<string, string, Suffix>(entries, suffix, static (s, states, _) => s.Apply(states), TimeSpan.FromMinutes(1), policy: null, token),
            await ((ICache)Sut).GetOrAddAsync<string, string, Suffix>(entries, suffix, static (s, states, _) => s.Apply(states), Now.AddMinutes(10), policy: null, token),
        };

        actual.Should().AllSatisfy(result => result.Should().Equal(new KeyValuePair<string, string?>("one", "one-value"), new KeyValuePair<string, string?>("two", "two-value")));
        suffix.Runs.Should().Be(3, "each call missed and ran the generator once for both keys");
    }

    [Fact]
    public async Task Batch_GetOrAdd_argument_member_under_FactoryTimeout_passes_the_argument()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var policy = new CachePolicy { FactoryTimeout = TimeSpan.FromMinutes(1) };
        var entries = new KeyValuePair<CacheKey, string>[] { new(_cacheKey, "one") };
        var suffix = new Suffix("-timed");

        var actual = await ((ICache)Sut).GetOrAddAsync<string, string, Suffix>(entries, suffix, static (s, states, _) => s.Apply(states), policy, token);

        actual.Should().Equal(new[] { new KeyValuePair<string, string?>("one", "one-timed") });
        suffix.Runs.Should().Be(1);
    }

    [Fact]
    public async Task GetOrAdd_key_expiration_no_default_expiration()
    {
        _cacheOptions.DefaultExpiration = null;
        TimeSpan? actualExpiration = default;
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), Arg.Any<CommandFlags>())
            .Returns(ci =>
            {
                actualExpiration = ci.Arg<TimeSpan?>();
                return _fixture.Create<bool>();
            });
        var expiration = _clock.UtcNow.AddMinutes(5);
        await Sut.GetOrAddAsync(_cacheKey, _ => Task.FromResult(_fixture.Create<string?>()), expiration: expiration, policy: null, token: testContextAccessor.Current.CancellationToken);
        var expectedExpiration = expiration.Subtract(_clock.UtcNow);
        await _database.Received(1).StringSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Is<TimeSpan?>(t => expectedExpiration == t), When.Always, CommandFlags.DemandMaster);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(5)]
    public async Task Refresh_redis_exception(int? expirationMinutes)
    {
        var expectedExpiration = expirationMinutes.HasValue
            ? TimeSpan.FromMinutes(expirationMinutes.Value)
            : _cacheOptions.DefaultExpiration ?? TimeSpan.MinValue;

        TimeSpan? actualExpiration = default;
        _database.KeyExpireAsync(_redisKey, Arg.Any<TimeSpan?>(), CommandFlags.DemandMaster| CommandFlags.FireAndForget)
                .ThrowsAsync(ci =>
                {
                    actualExpiration = ci.Arg<TimeSpan?>();
                    return new RedisException("test");
                });
        // No expiration minutes means the caller omits the argument entirely, which is now the
        // only way to ask for the policy default.
        await (expirationMinutes.HasValue
            ? Sut.RefreshAsync<string>(_cacheKey, TimeSpan.FromMinutes(expirationMinutes.Value), policy: null, testContextAccessor.Current.CancellationToken)
            : Sut.RefreshAsync<string>(_cacheKey, policy: null, testContextAccessor.Current.CancellationToken));
        actualExpiration.Should().Be(expectedExpiration);
    }

    [Fact]
    public async Task Remove_redis_exception()
    {
        _database.KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster)
                .ThrowsAsync(ci =>
                {
                    return new RedisException("test");
                });
        var actualResponse = await Sut.RemoveAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        actualResponse.Should().BeFalse();
    }

    [Fact]
    public async Task Remove_works_as_expected()
    {
        var apiResponse = _fixture.Create<bool>();
        _database.KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster)
                .Returns(apiResponse);
        var actualResponse = await Sut.RemoveAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        actualResponse.Should().Be(true);
    }

    [Fact]
    public async Task Multi_remove_redis_exception()
    {
        _database.KeyDeleteAsync(Arg.Is<RedisKey[]>(keys => keys != null && keys.Contains(_redisKey )), CommandFlags.DemandMaster)
                .ThrowsAsync(ci =>
                {
                    return new RedisException("test");
                });
        var actualResponse = await Sut.RemoveAsync<string>([_cacheKey], testContextAccessor.Current.CancellationToken);
        actualResponse.Should().BeFalse();
    }

    [Fact]
    public async Task Multi_remove_works_as_expected()
    {
        var keyDeleteResponse = _fixture.Create<bool>();
        _database.KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster)
                .Returns(keyDeleteResponse);
        var actualResponse = await Sut.RemoveAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        actualResponse.Should().Be(true);
    }

    [Fact]
    public Task Set_works_as_expected_timespan_expiration() =>
        Set_works_as_expected(typeof(TimeSpan));

    [Fact]
    public Task Set_works_as_expected_datetime_expiration() =>
        Set_works_as_expected(typeof(DateTimeOffset));

    [Fact]
    public Task Set_works_as_expected_no_expiration() =>
        Set_works_as_expected(typeof(object));

    [Fact]
    public Task Multi_set_works_as_expected_timespan_expiration() =>
        Multi_set_works_as_expected(typeof(TimeSpan));

    [Fact]
    public Task Multi_set_works_as_expected_datetime_expiration() =>
        Multi_set_works_as_expected(typeof(DateTimeOffset));

    [Fact]
    public Task Multi_set_works_as_expected_no_expiration() =>
        Multi_set_works_as_expected(typeof(object));

    [Fact]
    public async Task Multi_set_when_no_connection()
    {
        _isConnected = false;
        var value = _fixture.Create<string>();
        var actualResponse = await Sut.SetAsync(new KeyValuePair<CacheKey, string?>[] { new(_cacheKey, value), new(_multiKey, value) }, _fixture.Create<TimeSpan>(), policy: null, token: testContextAccessor.Current.CancellationToken);
        actualResponse.Should().BeFalse();
    }

    [Fact]
    public async Task Multi_set_when_defaultValue()
    {
        string? value = default;
        await Sut.SetAsync(new KeyValuePair<CacheKey, string?>[] { new(_cacheKey, value), new(_multiKey, value) }, _fixture.Create<TimeSpan>(), policy: null, token: testContextAccessor.Current.CancellationToken);
        await _transaction.Received().KeyDeleteAsync(Arg.Any<RedisKey>(),Arg.Is<CommandFlags>(f => f.HasFlag(CommandFlags.DemandMaster)));
    }

    [Fact]
    public async Task Multi_set_when_redis_exceptions()
    {
        var value = _fixture.Create<string>();
        _database.CreateTransaction(Arg.Any<object?>()).Throws(new RedisException("test"));
        var actualResponse = await Sut.SetAsync(new KeyValuePair<CacheKey, string?>[] { new(_cacheKey, value), new(_multiKey, value) }, _fixture.Create<TimeSpan>(), policy: null, token: testContextAccessor.Current.CancellationToken);
        actualResponse.Should().BeFalse();
    }

    [Theory]
    [InlineData("")]
    [InlineData("    ")]
    public async Task Set_invalid_key(string key)
    {
        CacheKey cacheKey = key;
        Func<Task> act = async () => { await Sut.SetAsync(cacheKey, _fixture.Create<string>(), _fixture.Create<TimeSpan>()); };
        await act.Should().ThrowAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task Set_redis_exception()
    {
        var value = _fixture.Create<string>();
        var expiration = _fixture.Create<TimeSpan>();
        _database.StringSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), CommandFlags.DemandMaster)
                .ThrowsAsync(ci =>
                {
                    return new RedisException("test");
                });
        var actualResponse = await Sut.SetAsync(_cacheKey, value, expiration, token: testContextAccessor.Current.CancellationToken);
        actualResponse.Should().BeFalse();
    }

    [Fact]
    public async Task Set_default_key()
    {
        var value = default(string);
        var expiration = _fixture.Create<TimeSpan>();
        var apiResponse = _fixture.Create<bool>();
        _database.KeyDeleteAsync(_redisKey, CommandFlags.DemandMaster)
                .Returns(ci =>
                {
                    return Task.FromResult(apiResponse);
                });
        var actualResponse = await Sut.SetAsync(_cacheKey, value, expiration, token: testContextAccessor.Current.CancellationToken);
        actualResponse.Should().Be(true);
    }

    [Fact]
    public async Task Contains_works_as_expected()
    {
        var cacheKeyCalled = false;
        _database.KeyExistsAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(ci =>
            {
                cacheKeyCalled = true;
                return Task.FromResult(true);
            });

        var actual = await Sut.ContainsAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        cacheKeyCalled.Should().BeTrue();
        actual.Should().BeTrue();
    }

    [Fact]
    public async Task Contains_redis_exception()
    {
        _database.KeyExistsAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster)
            .ThrowsAsync(new Exception());

        var actual = await Sut.ContainsAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        actual.Should().BeFalse();
    }

    [Fact]
    public async Task Read_ExpireTime_For_Unknown_Key_v7()
    {
        var wasCalled = false;
        _version = new(7,0);
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>())
            .Returns(ci =>
            {
                wasCalled = true;
                return Task.FromResult(default(TimeSpan?));
            });
        var actual = await Sut.ExpireTimeAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        wasCalled.Should().BeTrue();
        actual.Should().BeNull();
    }

    [Fact]
    public async Task Read_ExpireTime_For_Unknown_Key()
    {
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>())
            .Returns(default(TimeSpan?));
        var actual = await Sut.ExpireTimeAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        await _database.Received(1).KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>());
        actual.Should().BeNull();
    }

    [Fact]
    public async Task Read_ExpireTime_For_Known_Key_v7()
    {
        _version = new(7, 0);
        TimeSpan? expected = _fixture.Create<TimeSpan>();
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>())
            .Returns(expected);
        var actual = await Sut.ExpireTimeAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        await _database.Received(1).KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>());
        await _database.DidNotReceive().KeyExpireTimeAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        actual.Should().Be(_clock.UtcNow.Add(expected.Value));
    }

    [Fact]
    public async Task Read_ExpireTime_For_Known_Key()
    {
        TimeSpan? expected = _fixture.Create<TimeSpan>();
        _database.KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>())
            .Returns(expected);
        var actual = await Sut.ExpireTimeAsync<string>(_cacheKey, testContextAccessor.Current.CancellationToken);
        await _database.Received(1).KeyTimeToLiveAsync(_redisKey, Arg.Any<CommandFlags>());
        actual.Should().Be(_clock.UtcNow.Add(expected.Value));
    }

    [Fact]
    public async Task Read_TimeToLive_For_Unknown_Key()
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
        MissCount.Should().Be(1);
    }

    [Fact]
    public async Task ExpireTime_with_a_cancelled_token_is_answered_as_a_miss()
    {
        var actual = await Sut.ExpireTimeAsync<string>(_cacheKey, new CancellationToken(canceled: true));

        actual.Should().BeNull();
        await _database.DidNotReceive().KeyTimeToLiveAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        await _database.DidNotReceive().KeyExpireTimeAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>());
        MissCount.Should().Be(1);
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
    public void Dispose_can_be_called()
    {
        Action act = () => Sut.Dispose();
        act.Should().NotThrow();
    }

    [Fact]
    public async Task GetCacheEntryAsync_returns_miss_for_RedisValue_Null()
    {
        _cacheOptions.CacheNullValues = true;
        _transaction.StringGetAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(RedisValue.Null);
        _transaction.KeyExpireTimeAsync(_redisKey, CommandFlags.PreferMaster).Returns((DateTime?)null);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Found.Should().BeFalse();
    }

    [Fact]
    public async Task GetCacheEntryAsync_returns_cached_null_when_CacheNullValues_true_and_value_is_empty()
    {
        _cacheOptions.CacheNullValues = true;
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(RedisValue.EmptyString);
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns(TimeSpan.FromMinutes(5));

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Found.Should().BeTrue("Length==0 with CacheNullValues=true is the explicit cached-null sentinel");
        entry.Value.Should().BeNull();
    }

    [Fact]
    public async Task GetCacheEntryAsync_returns_miss_for_empty_value_when_CacheNullValues_false()
    {
        _cacheOptions.CacheNullValues = false;
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster)
            .Returns(RedisValue.EmptyString);
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns(TimeSpan.FromMinutes(5));

        var entry = await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);

        entry.Found.Should().BeFalse();
    }

    [Fact]
    public async Task GetCacheEntriesAsync_returns_cached_null_when_CacheNullValues_true_and_value_is_empty()
    {
        _cacheOptions.CacheNullValues = true;
        var expectedValue = _fixture.Create<string>();
        var expectedTtl = TimeSpan.FromMinutes(15);
        _database.StringGetAsync(Arg.Is<RedisKey[]>(k => k != null && k.Contains(_redisKey) && k.Contains(_redisMultiKey)), CommandFlags.PreferMaster)
            .Returns([RedisValue.EmptyString, _serializer.Serialize(expectedValue)]);
        _database.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster).Returns(expectedTtl);

        var entries = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        entries.Should().HaveCount(2);
        entries[0].Value.Found.Should().BeTrue("Length==0 with CacheNullValues=true is the explicit cached-null sentinel in the batched path");
        entries[0].Value.Value.Should().BeNull();
        entries[0].Value.Expiration.Should().Be(_clock.UtcNow.Add(expectedTtl));
        entries[1].Value.Found.Should().BeTrue();
        entries[1].Value.Value.Should().Be(expectedValue);
    }

    [Fact]
    public async Task GetCacheEntriesAsync_returns_miss_for_empty_value_when_CacheNullValues_false()
    {
        _cacheOptions.CacheNullValues = false;
        _transaction.StringGetAsync(Arg.Is<RedisKey[]>(k => k != null && k.Contains(_redisKey) && k.Contains(_redisMultiKey)), CommandFlags.PreferMaster)
            .Returns([RedisValue.EmptyString, RedisValue.EmptyString]);
        _transaction.KeyTimeToLiveAsync(Arg.Any<RedisKey>(), CommandFlags.PreferMaster).Returns(TimeSpan.FromMinutes(15));
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);

        var entries = await Sut.GetCacheEntriesAsync<string>([_cacheKey, _multiKey], policy: null, token: testContextAccessor.Current.CancellationToken);

        entries.Should().HaveCount(2);
        entries.Should().AllSatisfy(kv => kv.Value.Found.Should().BeFalse("the empty-value sentinel must be ignored when the opt-in is off"));
    }

    [Fact]
    public async Task SetAsync_asks_a_memory_serializer_for_memory_instead_of_an_array()
    {
        var serializer = new RecordingRawSerializer();
        _fixture.Inject<ISerializerProxy<byte[]>>(serializer);
        RedisValue? captured = null;
        _database.StringSetAsync(_redisKey, Arg.Do<RedisValue>(v => captured = v), Arg.Any<TimeSpan?>(), When.Always, Arg.Any<CommandFlags>())
            .Returns(true);
        ReadOnlyMemory<byte> payload = new byte[] { 1, 2, 3 };

        var ok = await Sut.SetAsync(_cacheKey, payload, TimeSpan.FromMinutes(1), policy: null, token: testContextAccessor.Current.CancellationToken);

        ok.Should().BeTrue();
        serializer.MemoryCalls.Should().Be(1);
        serializer.ArrayCalls.Should().Be(0);
        ((byte[]?)captured!.Value).Should().Equal(1, 2, 3);
    }

    [Fact]
    public async Task SetAsync_writes_empty_value_when_CacheNullValues_true_and_value_is_null()
    {
        _cacheOptions.CacheNullValues = true;
        RedisValue? captured = null;
        _database.StringSetAsync(_redisKey, Arg.Do<RedisValue>(v => captured = v), Arg.Any<TimeSpan?>(), When.Always, Arg.Any<CommandFlags>())
            .Returns(true);

        var ok = await Sut.SetAsync<string>(_cacheKey, value: null, policy: null, token: testContextAccessor.Current.CancellationToken);

        ok.Should().BeTrue();
        captured.HasValue.Should().BeTrue();
        captured!.Value.Length().Should().Be(0, "explicit null caching writes Redis EmptyString (Length==0), not a JSON 'null' literal");
        await _database.DidNotReceive().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
    }

    [Fact]
    public async Task SetAsync_deletes_key_when_CacheNullValues_false_and_value_is_null()
    {
        _cacheOptions.CacheNullValues = false;
        var ok = await Sut.SetAsync<string>(_cacheKey, value: null, policy: null, token: testContextAccessor.Current.CancellationToken);

        ok.Should().BeTrue();
        await _database.Received().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
        await _database.DidNotReceive().StringSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
    }

    /// <summary>A past deadline is a bad argument rejected before the key is touched, not a shorthand for a delete; <c>SetInternalAsync</c> still guards a non-positive resolved duration, reachable only from a misconfigured provider default.</summary>
    [Fact]
    public async Task SetAsync_rejects_a_past_expiration_even_when_CacheNullValues_true()
    {
        _cacheOptions.CacheNullValues = true;
        var pastExpiration = _clock.UtcNow.AddMinutes(-5);

        var act = async () => await Sut.SetAsync<string>(_cacheKey, value: null, pastExpiration, token: testContextAccessor.Current.CancellationToken);

        (await act.Should().ThrowAsync<ArgumentOutOfRangeException>()).And.ParamName.Should().Be("expiration");
        await _database.DidNotReceive().KeyDeleteAsync(_redisKey, Arg.Any<CommandFlags>());
        await _database.DidNotReceive().StringSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetOrAddAsync_with_a_cancelled_token_neither_reads_nor_generates(bool generatedExpiration)
    {
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        var generatorCalled = false;

        Func<Task> act = generatedExpiration
            ? async () => await Sut.GetOrAddWithExpirationAsync<string>(_cacheKey, _ => { generatorCalled = true; return Task.FromResult(new GeneratedValue<string>("fresh")); }, (CachePolicy?)null, cancelled.Token)
            : async () => await Sut.GetOrAddAsync<string>(_cacheKey, _ => { generatorCalled = true; return Task.FromResult<string?>("fresh"); }, (CachePolicy?)null, cancelled.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        generatorCalled.Should().BeFalse();
        await _database.DidNotReceiveWithAnyArgs().StringGetAsync(default(RedisKey), default);
    }

    [Fact]
    public async Task GetOrAddAsync_returns_cached_null_without_invoking_generator_when_CacheNullValues_true()
    {
        _cacheOptions.CacheNullValues = true;
        _database.StringGetAsync(_redisKey, Arg.Is<CommandFlags>(f => f.HasFlag(CommandFlags.PreferMaster)))
            .Returns(RedisValue.EmptyString);
        var generatorCalled = false;

        var ret = await Sut.GetOrAddAsync<string>(
            _cacheKey,
            _ => { generatorCalled = true; return Task.FromResult<string?>("fresh"); },
            (CachePolicy?)null,
            testContextAccessor.Current.CancellationToken);

        ret.Should().BeNull();
        generatorCalled.Should().BeFalse("an explicit cached null must short-circuit the generator");
    }

    [Fact]
    public async Task GetOrAddAsync_stores_null_when_generator_yields_null_and_CacheNullValues_true()
    {
        _cacheOptions.CacheNullValues = true;
        _database.StringGetAsync(_redisKey, Arg.Is<CommandFlags>(f => f.HasFlag(CommandFlags.PreferMaster)))
            .Returns(RedisValue.Null);
        RedisValue? captured = null;
        _database.StringSetAsync(_redisKey, Arg.Do<RedisValue>(v => captured = v), Arg.Any<TimeSpan?>(), When.Always, Arg.Any<CommandFlags>())
            .Returns(true);

        var ret = await Sut.GetOrAddAsync<string>(
            _cacheKey,
            _ => Task.FromResult<string?>(null),
            (CachePolicy?)null,
            testContextAccessor.Current.CancellationToken);

        ret.Should().BeNull();
        captured.HasValue.Should().BeTrue("a null generator result must be persisted when CacheNullValues=true");
        captured!.Value.Length().Should().Be(0);
    }

    [Fact]
    public async Task GetOrAddAsync_does_not_store_null_when_generator_yields_null_and_CacheNullValues_false()
    {
        _cacheOptions.CacheNullValues = false;
        _database.StringGetAsync(_redisKey, Arg.Is<CommandFlags>(f => f.HasFlag(CommandFlags.PreferMaster)))
            .Returns(RedisValue.Null);

        var ret = await Sut.GetOrAddAsync<string>(
            _cacheKey,
            _ => Task.FromResult<string?>(null),
            (CachePolicy?)null,
            testContextAccessor.Current.CancellationToken);

        ret.Should().BeNull();
        await _database.DidNotReceiveWithAnyArgs().StringSetAsync(default, default, default, default, default);
    }

    public ValueTask DisposeAsync()
    {
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    [Fact]
    public async Task A_clear_with_no_primary_throws()
    {
        _connector.GetPrimaries().Returns([]);
        _database.Multiplexer.GetServers().Returns([]);

        var act = async () => await ((IPrefixClearCache)(ICache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        await act.Should().ThrowAsync<RedisConnectionException>();
    }

    [Fact]
    public async Task A_clear_whose_remove_fails_throws_after_the_scan_ends()
    {
        _cacheOptions.RedisKeyStrategyFactory = null;
        var primary = Substitute.For<IServer>();
        var scans = 0;
        primary.ExecuteAsync(Arg.Any<int?>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
            .Returns(_ => ScanReply(++scans == 1 ? "7" : "0", "test:s:roles:a"));
        _connector.GetPrimaries().Returns([primary]);
        AnswerThePrefixProbe();
        _database.KeyDeleteAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>()).Returns(_ => Task.FromException<long>(new RedisException("refused")));

        var act = async () => await ((IPrefixClearCache)(ICache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*'roles:'*");
        scans.Should().Be(2);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_clear_whose_primaries_do_not_hold_every_slot_throws_before_any_scan(bool ownerListed)
    {
        _cacheOptions.RedisKeyStrategyFactory = null;
        var primary = ClearPrimary(7000);
        _connector.GetPrimaries().Returns([primary]);
        SlotRangeOwner[] held = [new(Node(7000), 0, 8191)];
        Topology(primary, ownerListed ? [.. held, new(Node(7001), 8192, 16383)] : held);
        AnswerThePrefixProbe();

        var act = async () => await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        await act.Should().ThrowAsync<RedisConnectionException>().WithMessage("*do not hold every slot*");
        primary.ReceivedCalls().Should().NotContain(call => call.GetMethodInfo().Name == nameof(IServer.ExecuteAsync));
    }

    [Fact]
    public async Task A_clear_on_a_cluster_node_that_gave_no_slot_map_throws_before_any_scan()
    {
        _cacheOptions.RedisKeyStrategyFactory = null;
        var primary = ClearPrimary(7000);
        primary.IsConnected.Returns(true);
        _connector.GetPrimaries().Returns([primary]);
        AnswerThePrefixProbe();

        var act = async () => await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        await act.Should().ThrowAsync<RedisConnectionException>().WithMessage("*gave no slot map*");
        Scans(primary).Should().Be(0);
    }

    [Fact]
    public async Task A_clear_throws_when_a_primary_lost_its_slot_map_during_the_scan()
    {
        _cacheOptions.RedisKeyStrategyFactory = null;
        var first = ClearPrimary(7000);
        var second = ClearPrimary(7001);
        first.IsConnected.Returns(true);
        second.IsConnected.Returns(true);
        _connector.GetPrimaries().Returns([first, second]);
        SlotRangeOwner[] map = [new(Node(7000), 0, 8191), new(Node(7001), 8192, 16383)];
        Topology(first, map);
        Topology(second, map);
        var configuration = new object();
        Sut.TopologyReader!.GetConfiguration(second).Returns(configuration, (object?)null);
        Sut.TopologyReader.GetSlotRanges(configuration).Returns(map);
        AnswerThePrefixProbe();

        var act = async () => await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        await act.Should().ThrowAsync<RedisConnectionException>().WithMessage("*changed during the clear*");
        Scans(second).Should().Be(1);
    }

    [Fact]
    public async Task A_clear_on_an_unchanged_cluster_that_holds_every_slot_returns()
    {
        _cacheOptions.RedisKeyStrategyFactory = null;
        var primary = ClearPrimary(7000);
        _connector.GetPrimaries().Returns([primary]);
        Topology(primary, [new(Node(7000), 0, 16383)], [new(Node(7000), 0, 16383)]);
        AnswerThePrefixProbe();

        await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        Scans(primary).Should().Be(1);
    }

    [Fact]
    public async Task A_clear_throws_when_a_slot_range_moved_during_the_scan()
    {
        _cacheOptions.RedisKeyStrategyFactory = null;
        var first = ClearPrimary(7000);
        var second = ClearPrimary(7001);
        _connector.GetPrimaries().Returns([first, second]);
        SlotRangeOwner[] before = [new(Node(7000), 0, 8191), new(Node(7001), 8192, 16383)];
        SlotRangeOwner[] after = [new(Node(7000), 0, 8192), new(Node(7001), 8193, 16383)];
        Topology(first, before, after);
        Topology(second, before, after);
        AnswerThePrefixProbe();

        var act = async () => await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        await act.Should().ThrowAsync<RedisConnectionException>().WithMessage("*changed during the clear*");
        Scans(second).Should().Be(1);
    }

    [Fact]
    public async Task A_clear_throws_when_a_primary_joined_during_the_scan()
    {
        _cacheOptions.RedisKeyStrategyFactory = null;
        var first = ClearPrimary(7000);
        var second = ClearPrimary(7001);
        _connector.GetPrimaries().Returns(_ => [first], _ => [first, second]);
        AnswerThePrefixProbe();

        var act = async () => await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        await act.Should().ThrowAsync<RedisConnectionException>().WithMessage("*changed during the clear*");
    }

    [Fact]
    public async Task A_clear_whose_prefix_probe_fails_throws_before_any_scan_or_remove()
    {
        _cacheOptions.RedisKeyStrategyFactory = null;
        var primary = ClearPrimary(7000, "test:s:roles:a");
        _connector.GetPrimaries().Returns([primary]);
        _database.ExecuteAsync("ECHO", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
            .Returns(_ => Task.FromException<RedisResult>(new RedisException("no answer")));

        var act = async () => await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        await act.Should().ThrowAsync<RedisConnectionException>().WithMessage("*key prefix*");
        Scans(primary).Should().Be(0);
        _database.ReceivedCalls().Should().NotContain(call => call.GetMethodInfo().Name == nameof(IDatabase.KeyDeleteAsync));
    }

    [Fact]
    public async Task A_clear_whose_prefix_probe_answers_empty_scans_behind_the_configured_prefix()
    {
        _cacheOptions.RedisKeyStrategyFactory = null;
        _cacheOptions.KeyPrefix = "app:";
        var primary = ClearPrimary(7000);
        _connector.GetPrimaries().Returns([primary]);
        AnswerThePrefixProbe();

        await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        primary.ReceivedCalls().Where(IsScan).Should().ContainSingle()
            .Which.GetArguments()[2].Should().BeAssignableTo<ICollection<object>>()
            .Which.Should().Contain(argument => argument.ToString()!.StartsWith("app:", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_scan_reply_larger_than_a_page_is_handed_over_in_pages_of_500()
    {
        _cacheOptions.RedisKeyStrategyFactory = null;
        var primary = ClearPrimary(7000, [.. Enumerable.Range(0, 501).Select(static i => $"test:s:roles:{i}")]);
        _connector.GetPrimaries().Returns([primary]);
        AnswerThePrefixProbe();

        var pages = new List<int>();
        await foreach (var page in Sut.ScanNamesAsync("roles:", testContextAccessor.Current.CancellationToken))
        {
            pages.Add(page.Length);
        }

        pages.Should().Equal(500, 1);
    }

    [Fact]
    public async Task A_clear_cancelled_during_a_page_asks_for_no_further_one()
    {
        _cacheOptions.RedisKeyStrategyFactory = null;
        using var cancelled = new CancellationTokenSource();
        var primary = ClearPrimary(7000);
        primary.ExecuteAsync(Arg.Any<int?>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
            .Returns(
                _ =>
                {
                    cancelled.Cancel();
                    return ScanReply("7");
                },
                _ => ScanReply("0"));
        _connector.GetPrimaries().Returns([primary]);
        AnswerThePrefixProbe();

        var act = async () => await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", cancelled.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        Scans(primary).Should().Be(1);
    }

    [Fact]
    public async Task A_clear_scans_the_multiplexer_primaries_of_a_connector_that_lists_none()
    {
        _cacheOptions.RedisKeyStrategyFactory = null;
        var primary = Substitute.For<IServer>();
        primary.IsConnected.Returns(true);
        primary.ExecuteAsync(Arg.Any<int?>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).Returns(ScanReply("0"));
        _connector.GetPrimaries().Returns([]);
        _database.Multiplexer.GetServers().Returns([primary]);
        AnswerThePrefixProbe();

        await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        Scans(primary).Should().Be(1);
    }

    [Fact]
    public async Task A_clear_of_an_empty_prefix_is_refused_before_any_scan_or_remove()
    {
        _cacheOptions.RedisKeyStrategyFactory = null;
        var primary = Substitute.For<IServer>();
        _connector.GetPrimaries().Returns([primary]);
        var sut = Sut;

        var clear = async () => await sut.ClearAsync<string>(string.Empty, testContextAccessor.Current.CancellationToken);
        var scan = async () => await sut.ScanNamesAsync(string.Empty, testContextAccessor.Current.CancellationToken).GetAsyncEnumerator(testContextAccessor.Current.CancellationToken).MoveNextAsync();

        await clear.Should().ThrowExactlyAsync<ArgumentException>();
        await scan.Should().ThrowExactlyAsync<ArgumentException>();
        primary.ReceivedCalls().Should().BeEmpty();
        _database.ReceivedCalls().Should().NotContain(call => call.GetMethodInfo().Name == nameof(IDatabase.KeyDeleteAsync));
    }

    [Fact]
    public async Task A_clear_under_a_custom_redis_key_format_says_the_keys_cannot_be_found_by_prefix()
    {
        var primary = Substitute.For<IServer>();
        _connector.GetPrimaries().Returns([primary]);
        AnswerThePrefixProbe();

        var act = async () => await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        (await act.Should().ThrowAsync<NotSupportedException>()).Which.Message.Should()
            .Be("The cache cannot be cleared: its Redis key format does not let its keys be found by prefix.");
        primary.ReceivedCalls().Should().NotContain(call => call.GetMethodInfo().Name == nameof(IServer.ExecuteAsync));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_clear_refused_by_a_stale_slot_map_scans_after_a_refresh_reads_a_full_one(bool everyMapRefreshed)
    {
        var cluster = new RefreshableCluster(this, Node(7000), Node(7001));
        cluster.Topology.Install(Node(7000), new SlotRangeOwner(Node(7000), 0, 8191));
        cluster.Topology.Install(Node(7001), new SlotRangeOwner(Node(7000), 0, 8191));
        cluster.OnRefresh = () =>
        {
            SlotRangeOwner[] full = [new(Node(7000), 0, 8191), new(Node(7001), 8192, 16383)];
            cluster.Topology.Install(Node(7000), full);
            if (everyMapRefreshed)
            {
                cluster.Topology.Install(Node(7001), full);
            }
        };

        await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        cluster.Servers.Select(Scans).Should().Equal(1, 1);
        await cluster.Multiplexer.Received(1).ConfigureAsync(Arg.Any<TextWriter?>());
    }

    [Fact]
    public async Task A_clear_whose_slot_maps_hold_every_slot_does_not_refresh_them()
    {
        var cluster = new RefreshableCluster(this, Node(7000));
        cluster.Topology.Install(Node(7000), new SlotRangeOwner(Node(7000), 0, 16383));

        await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        Scans(cluster.Servers[0]).Should().Be(1);
        await cluster.Multiplexer.DidNotReceive().ConfigureAsync(Arg.Any<TextWriter?>());
    }

    [Theory]
    [InlineData(false, 16383)] // the refresh could not run
    [InlineData(true, 16382)] // the fresh map still has a slot with no primary
    [InlineData(true, null)] // the refresh read nothing new
    public async Task A_clear_that_a_refresh_does_not_clear_up_is_refused_before_any_scan(bool refreshed, int? lastSlotRead)
    {
        var cluster = new RefreshableCluster(this, Node(7000)) { Refreshed = refreshed };
        cluster.Topology.Install(Node(7000), new SlotRangeOwner(Node(7000), 0, 8191));
        cluster.OnRefresh = () =>
        {
            if (lastSlotRead is { } last)
            {
                cluster.Topology.Install(Node(7000), new SlotRangeOwner(Node(7000), 0, last));
            }
        };

        var act = async () => await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        await act.Should().ThrowAsync<RedisConnectionException>().WithMessage("*do not hold every slot*");
        Scans(cluster.Servers[0]).Should().Be(0);
        await cluster.Multiplexer.Received(1).ConfigureAsync(Arg.Any<TextWriter?>());
    }

    [Fact]
    public async Task A_clear_on_a_node_with_no_slot_map_scans_after_a_refresh_reads_one()
    {
        var cluster = new RefreshableCluster(this, Node(7000), Node(7001));
        SlotRangeOwner[] full = [new(Node(7000), 0, 8191), new(Node(7001), 8192, 16383)];
        cluster.Topology.Install(Node(7000), full);
        cluster.OnRefresh = () =>
        {
            cluster.Topology.Install(Node(7000), full);
            cluster.Topology.Install(Node(7001), full);
        };

        await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        cluster.Servers.Select(Scans).Should().Equal(1, 1);
        await cluster.Multiplexer.Received(1).ConfigureAsync(Arg.Any<TextWriter?>());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_clear_on_a_node_that_gives_no_slot_map_after_a_refresh_is_refused_before_any_scan(bool anotherReadAgain)
    {
        var cluster = new RefreshableCluster(this, Node(7000), Node(7001));
        SlotRangeOwner[] full = [new(Node(7000), 0, 8191), new(Node(7001), 8192, 16383)];
        cluster.Topology.Install(Node(7000), full);
        cluster.OnRefresh = () =>
        {
            if (anotherReadAgain)
            {
                cluster.Topology.Install(Node(7000), full);
            }
        };

        var act = async () => await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        await act.Should().ThrowAsync<RedisConnectionException>().WithMessage("*gave no slot map*");
        cluster.Servers.Select(Scans).Should().Equal(0, 0);
        await cluster.Multiplexer.Received(1).ConfigureAsync(Arg.Any<TextWriter?>());
    }

    [Fact]
    public async Task A_clear_scans_a_primary_that_the_refresh_connected()
    {
        var cluster = new RefreshableCluster(this, Node(7000));
        var joined = ClearPrimary(7001);
        joined.IsConnected.Returns(true);
        cluster.Topology.Install(Node(7000), new SlotRangeOwner(Node(7000), 0, 8191));
        cluster.OnRefresh = () =>
        {
            cluster.Servers.Add(joined);
            SlotRangeOwner[] full = [new(Node(7000), 0, 8191), new(Node(7001), 8192, 16383)];
            cluster.Topology.Install(Node(7000), full);
            cluster.Topology.Install(Node(7001), full);
        };

        await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        cluster.Servers.Select(Scans).Should().Equal(1, 1);
    }

    [Fact]
    public async Task A_clear_cancelled_during_the_refresh_does_not_wait_for_it()
    {
        using var cancelled = new CancellationTokenSource();
        var pending = new TaskCompletionSource<bool>();
        var cluster = new RefreshableCluster(this, Node(7000));
        cluster.Topology.Install(Node(7000), new SlotRangeOwner(Node(7000), 0, 8191));
        cluster.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(_ =>
        {
            cancelled.Cancel();
            return pending.Task;
        });

        await cluster.Connector.ConnectAsync(testContextAccessor.Current.CancellationToken);

        var clearing = ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", cancelled.Token).AsTask();

        clearing.IsCompleted.Should().BeTrue("the refresh never answers, so only the token can end the clear");
        var act = async () => await clearing;
        await act.Should().ThrowAsync<OperationCanceledException>();
        Scans(cluster.Servers[0]).Should().Be(0);
    }

    [Fact]
    public async Task Clears_that_are_refused_at_the_same_time_share_one_refresh()
    {
        var token = testContextAccessor.Current.CancellationToken;
        var pending = new TaskCompletionSource<bool>();
        var cluster = new RefreshableCluster(this, Node(7000));
        cluster.Topology.Install(Node(7000), new SlotRangeOwner(Node(7000), 0, 8191));
        cluster.Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(pending.Task);
        await cluster.Connector.ConnectAsync(token);

        var first = ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", token).AsTask();
        var second = ((IPrefixClearCache)Sut).ClearAsync<string>("users:", token).AsTask();
        cluster.Topology.Install(Node(7000), new SlotRangeOwner(Node(7000), 0, 16383));
        pending.SetResult(true);
        await Task.WhenAll(first, second);

        Scans(cluster.Servers[0]).Should().Be(2);
        await cluster.Multiplexer.Received(1).ConfigureAsync(Arg.Any<TextWriter?>());
    }

    [Theory]
    [InlineData(typeof(ObjectDisposedException))]
    [InlineData(typeof(TaskCanceledException))] // not the caller's cancellation
    public async Task A_clear_whose_refresh_throws_is_refused_with_the_cause(Type thrown)
    {
        var cause = thrown == typeof(TaskCanceledException) ? (Exception)new TaskCanceledException() : new ObjectDisposedException("multiplexer");
        var cluster = new RefreshableCluster(this, Node(7000));
        cluster.Topology.Install(Node(7000), new SlotRangeOwner(Node(7000), 0, 8191));
        cluster.OnRefresh = () => throw cause;

        var act = async () => await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        (await act.Should().ThrowAsync<RedisConnectionException>().WithMessage("*do not hold every slot*")).Which.InnerException.Should().BeSameAs(cause);
        Scans(cluster.Servers[0]).Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_clear_is_refused_when_the_refreshed_layout_is_replaced_before_it_is_read(bool wholeMultiplexer)
    {
        var cluster = new RefreshableCluster(this, Node(7000));
        var read = new InterruptedTopology(cluster.Topology);
        Sut.TopologyReader = read;
        cluster.Topology.Install(Node(7000), new SlotRangeOwner(Node(7000), 0, 8191));
        cluster.OnRefresh = () =>
        {
            cluster.Topology.Install(Node(7000), new SlotRangeOwner(Node(7000), 0, 16383));
            read.BeforeNextRead = () =>
            {
                if (wholeMultiplexer)
                {
                    _database.Multiplexer.Returns(Substitute.For<IConnectionMultiplexer>());
                }
                else
                {
                    // A newer map than the refresh read, giving slots to a primary that is not connected.
                    cluster.Topology.Install(Node(7000), new(Node(7000), 0, 8191), new(Node(7002), 8192, 16383));
                }
            };
        };

        var act = async () => await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        await act.Should().ThrowAsync<RedisConnectionException>().WithMessage("*do not hold every slot*");
        Scans(cluster.Servers[0]).Should().Be(0);
        await cluster.Multiplexer.Received(1).ConfigureAsync(Arg.Any<TextWriter?>());
    }

    [Fact]
    public async Task A_clear_is_refused_when_a_server_the_refresh_did_not_read_installs_a_new_map_before_it_is_read()
    {
        var cluster = new RefreshableCluster(this, Node(7000), Node(7001));
        var read = new InterruptedTopology(cluster.Topology);
        Sut.TopologyReader = read;
        cluster.Topology.Install(Node(7000), new SlotRangeOwner(Node(7000), 0, 8191));
        cluster.Topology.Install(Node(7001), new SlotRangeOwner(Node(7000), 0, 8191));
        cluster.OnRefresh = () =>
        {
            cluster.Topology.Install(Node(7000), new(Node(7000), 0, 8191), new(Node(7001), 8192, 16383));
            read.BeforeNextRead = () => cluster.Topology.Install(Node(7001), new(Node(7000), 0, 8191), new(Node(7002), 8192, 16383));
        };

        var act = async () => await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        await act.Should().ThrowAsync<RedisConnectionException>().WithMessage("*do not hold every slot*");
        cluster.Servers.Select(Scans).Should().Equal(0, 0);
    }

    [Fact]
    public async Task A_clear_through_a_custom_connector_is_refused_without_a_refresh()
    {
        _cacheOptions.RedisKeyStrategyFactory = null;
        var primary = ClearPrimary(7000);
        _connector.GetPrimaries().Returns([primary]);
        SlotRangeOwner[] half = [new(Node(7000), 0, 8191)];
        Topology(primary, half);
        AnswerThePrefixProbe();

        var act = async () => await ((IPrefixClearCache)Sut).ClearAsync<string>("roles:", testContextAccessor.Current.CancellationToken);

        await act.Should().ThrowAsync<RedisConnectionException>().WithMessage("*do not hold every slot*");
        await _database.Multiplexer.DidNotReceive().ConfigureAsync(Arg.Any<TextWriter?>());
    }

    public ValueTask InitializeAsync()
    {
        // A lifetime of whole seconds, as a caller gives: a generated TimeSpan of a few ticks is under the 1 ms a write can send.
        _fixture.Customize<TimeSpan>(c => c.FromFactory<byte>(static seconds => TimeSpan.FromSeconds(60 + seconds)));
        _prefix = "test";
        _cacheKey = _fixture.Create<string>();
        _redisKey = string.Join(':', _prefix, RedisKeyspaces.String, _cacheKey).ToLowerInvariant();
        _multiKey = _fixture.Create<string>();
        _redisMultiKey = string.Join(':', _prefix, RedisKeyspaces.String, _multiKey).ToLowerInvariant();
        _clock = _fixture.Freeze<ISystemClock>();
        _fixture.Inject<TimeProvider>(_time);
        _clock.UtcNow.Returns(c => Now);
        _resiliencePipelineProvider = _fixture.Freeze<IResiliencePipelineProvider>();
        var noOpExecutor = new EmptyResiliencePipeline();
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Read).Returns(noOpExecutor);
        _resiliencePipelineProvider.Get(ResiliencePipelineNames.Write).Returns(noOpExecutor);
        _cacheKeyStrategy = _fixture.Create<ICacheKeyStrategy>();
        var redisKeyStrategyFactory = _fixture.Create<IRedisKeyStrategyFactory>();
        _redisKeyStrategy = _fixture.Create<IRedisKeyStrategy>();
        _redisKeyStrategy.GetRedisKey(_cacheKey).Returns(_redisKey);
        _redisKeyStrategy.GetRedisKey(_multiKey).Returns(_redisMultiKey);
        redisKeyStrategyFactory.Create(Arg.Any<CacheOptions>(), Arg.Any<Type>())
            .Returns(_redisKeyStrategy);
        _cacheKeyStrategy.GetCacheKey<string>(_cacheKey).Returns(_cacheKey);
        _cacheOptions = new RedisCacheOptions
        {
            ReadScriptsEnabled = true,
            CacheKeyStrategy = _cacheKeyStrategy,
            RedisKeyStrategyFactory = redisKeyStrategyFactory,
        };

        _database = _fixture.Freeze<IDatabase>();
        // A non-clustered server answers every key with the same slot; the fixture's auto-values would hand each one a random slot.
        _database.Multiplexer.GetHashSlot(Arg.Any<RedisKey>()).Returns(0);
        _transaction = _fixture.Freeze<ITransaction>();
        _database.CreateTransaction().Returns(_transaction);
        _serializer = new SystemJsonByteSerializerProxy();
        _fixture.Inject<ISerializerProxy<byte[]>>(_serializer);
        var opt = Options.Create(_cacheOptions);
        _fixture.Inject(opt);
        _fixture.Inject(_cacheOptions);
        _fixture.Inject<ICachingTelemetryProvider>(_telemetry);
        // Wires real ConnectionStateMonitor so disconnected-path tests can flip _isConnected.
        _fixture.Inject(new CacheOptions { KeyNamespace = "test", ConnectionMonitorEnabled = true });
        _connector = _fixture.Freeze<IRedisConnector>();
        _connector.Database.Returns(_ => _database);
        _connector.Version.Returns(_ => _version);
        _connector.IsConnected.Returns(ctx => _isConnected);
        return ValueTask.CompletedTask;
    }

    private static IPEndPoint Node(int port) => new(IPAddress.Loopback, port);

    private static IServer ClearPrimary(int port, params string[] keys)
    {
        var primary = Substitute.For<IServer>();
        primary.ServerType.Returns(ServerType.Cluster);
        primary.EndPoint.Returns(Node(port));
        primary.ExecuteAsync(Arg.Any<int?>(), "SCAN", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).Returns(ScanReply("0", keys));
        return primary;
    }

    private static bool IsScan(NSubstitute.Core.ICall call) => call.GetArguments() is [_, "SCAN", ..];

    private static int Scans(IServer primary) => primary.ReceivedCalls().Count(IsScan);

    private static RedisResult ScanReply(string cursor, params string[] keys) =>
        RedisResult.Create([RedisResult.Create((RedisValue)cursor), RedisResult.Create([.. keys.Select(static key => (RedisValue)key)])]);

    // Each read of the server's configuration answers with the next of the slot maps, then with the last one.
    private void Topology(IServer server, params SlotRangeOwner[][] maps)
    {
        var topology = Sut.TopologyReader ??= Substitute.For<IClusterTopologyReader>();
        var configuration = new object();
        topology.GetConfiguration(server).Returns(configuration);
        topology.GetSlotRanges(configuration).Returns(maps[0], [.. maps[Math.Min(1, maps.Length - 1)..]]);
    }

    private void AnswerThePrefixProbe() =>
        _database.ExecuteAsync("ECHO", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>())
            .Returns(RedisResult.Create((RedisValue)ConnectorKeyPrefix.ProbeMarker));

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private async Task ReadThroughAFailingPairAsync(string marker)
    {
        _version = new(6, 0);
        _database.StringGetAsync(_redisKey, CommandFlags.PreferMaster).Returns(_ => Task.FromException<RedisValue>(new RedisException(marker)));
        _database.KeyTimeToLiveAsync(_redisKey, CommandFlags.PreferMaster).Returns(_ => Task.FromException<TimeSpan?>(new RedisException(marker)));

        await Sut.GetCacheEntryAsync<string>(_cacheKey, policy: null, token: testContextAccessor.Current.CancellationToken);
    }

    private void StubReads(out List<CommandFlags> flags)
    {
        var seen = new List<CommandFlags>();
        flags = seen;
        _database.StringGetAsync(Arg.Any<RedisKey>(), Arg.Do<CommandFlags>(seen.Add)).Returns(_ => (RedisValue)_serializer.Serialize("a"));
    }

    private int LargeValueWarnings() => LargeValueMessages().Length;

    private string[] LargeValueMessages() =>
        [.. _logger.ReceivedCalls()
            .Where(c => c.GetMethodInfo().Name == nameof(ILogger.Log) && (LogLevel)c.GetArguments()[0]! == LogLevel.Warning)
            .Select(c => c.GetArguments()[2]?.ToString() ?? string.Empty)
            .Where(m => m.Contains("large value", StringComparison.Ordinal))];

    private void AuditLargeValues(bool enabled = true)
    {
        _fixture.Inject(new CacheOptions { KeyNamespace = "test", ConnectionMonitorEnabled = true, AuditEnabled = enabled, LargeValueThreshold = 1000 });
        _logger = _fixture.Freeze<ILogger<RedisCache>>();
        _logger.IsEnabled(Arg.Any<LogLevel>()).Returns(true);
    }

    private async Task WriteLargeAsync(string write)
    {
        StubWrites();
        _database.StringGetAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(RedisValue.Null);
        _transaction.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(true);
        var large = new string('x', 2000);
        var token = testContextAccessor.Current.CancellationToken;

        _ = write switch
        {
            "set" => await Sut.SetAsync(_cacheKey, large, TimeSpan.FromMinutes(1), policy: null, token),
            "set many" => await Sut.SetAsync(new KeyValuePair<CacheKey, string?>[] { new(_cacheKey, large), new(_multiKey, "a") }, TimeSpan.FromMinutes(1), policy: null, token),
            "try add" => await Sut.TryAddAsync<string>(_cacheKey, large, TimeSpan.FromMinutes(1), policy: null, token),
            _ => await Sut.GetOrAddAsync<string>(_cacheKey, _ => Task.FromResult<string?>(large), policy: null, token) is not null,
        };
    }

    private void StubWrites()
    {
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);
        _database.KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(true);
        _database.KeyDeleteAsync(Arg.Any<RedisKey[]>(), Arg.Any<CommandFlags>()).Returns(1L);
    }

    private void StubReadScript(RedisValue value, long expireAtMilliseconds) =>
        _database.ScriptEvaluateReadOnlyAsync(Arg.Any<string>(), Arg.Is<RedisKey[]?>(k => k != null && k.Length == 1 && k[0] == _redisKey), Arg.Any<RedisValue[]?>(), CommandFlags.PreferMaster)
            .Returns(RedisResult.Create([RedisResult.Create(value), RedisResult.Create((RedisValue)expireAtMilliseconds)]));

    private void GiveKeysDifferentSlots()
    {
        _database.Multiplexer.GetHashSlot(_redisKey).Returns(1);
        _database.Multiplexer.GetHashSlot(_redisMultiKey).Returns(2);
    }

    private async Task GetOrAdd_works_as_expected(string? redisReturn, string? generatorReturn, bool expectedGeneratorCall, int stringSetCalls, Type expirationType)
    {
        var generatorWasCalled = false;
        _database.StringGetAsync(_redisKey, Arg.Is<CommandFlags>(f => f.HasFlag(CommandFlags.PreferMaster)))
            .Returns(_ => (RedisValue)_serializer.Serialize(redisReturn));

        string? actualValue = default;
        if (expirationType == typeof(TimeSpan))
        {
            actualValue = await Sut.GetOrAddAsync(_cacheKey, _ => { generatorWasCalled = true; return Task.FromResult(generatorReturn); }, _fixture.Create<TimeSpan>(), token: testContextAccessor.Current.CancellationToken);
        }
        else if (expirationType == typeof(DateTimeOffset))
        {
            actualValue = await Sut.GetOrAddAsync(_cacheKey, _ => { generatorWasCalled = true; return Task.FromResult(generatorReturn); }, expiration: _clock.UtcNow.Add(TimeSpan.FromSeconds(2)), token: testContextAccessor.Current.CancellationToken);
        }
        else
        {
            actualValue = await Sut.GetOrAddAsync(_cacheKey, _ => { generatorWasCalled = true; return Task.FromResult(generatorReturn); }, (CachePolicy?)null, testContextAccessor.Current.CancellationToken);
        }
        actualValue.Should().Be(redisReturn ?? generatorReturn);
        generatorWasCalled.Should().Be(expectedGeneratorCall);
        await _database.Received(stringSetCalls).StringSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>());
    }

    private async Task Set_works_as_expected(Type expirationType)
    {
        var value = _fixture.Create<string>();
        var expectedResponse = _fixture.Create<bool>();
        _database.StringSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Is<CommandFlags>(f => f.HasFlag(CommandFlags.DemandMaster)))
                .Returns(_ => Task.FromResult(expectedResponse));
        bool? actualResponse = default;
        if (expirationType == typeof(TimeSpan))
        {
            actualResponse = await Sut.SetAsync(_cacheKey, value, _fixture.Create<TimeSpan>(), token: testContextAccessor.Current.CancellationToken);
        }
        else if (expirationType == typeof(DateTimeOffset))
        {
            actualResponse = await Sut.SetAsync(_cacheKey, value, Now.AddMinutes(5), token: testContextAccessor.Current.CancellationToken);
        }
        else
        {
            actualResponse = await Sut.SetAsync(_cacheKey, value, policy: null, token: testContextAccessor.Current.CancellationToken);
        }

        actualResponse.Should().Be(expectedResponse);
        await _database.Received(1).StringSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Is<CommandFlags>(f => f.HasFlag(CommandFlags.DemandMaster)));
    }

    private async Task Multi_set_works_as_expected(Type expirationType)
    {
        var value = _fixture.Create<string?>();
        var expectedResponse = _fixture.Create<bool>();
        _transaction.StringSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Is<CommandFlags>(f => f.HasFlag(CommandFlags.DemandMaster)))
                .Returns(_ => Task.FromResult(expectedResponse));
        _transaction.StringSetAsync(_redisMultiKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Is<CommandFlags>(f => f.HasFlag(CommandFlags.DemandMaster)))
                .Returns(_ => Task.FromResult(expectedResponse));
        _transaction.ExecuteAsync(Arg.Any<CommandFlags>()).Returns(_ => Task.FromResult(expectedResponse));
        bool? actualResponse = default;
        if (expirationType == typeof(TimeSpan))
        {
            actualResponse = await Sut.SetAsync(new KeyValuePair<CacheKey, string?>[] { new(_cacheKey, value), new(_multiKey, value) }, _fixture.Create<TimeSpan>(), policy: null, token: testContextAccessor.Current.CancellationToken);
        }
        else if (expirationType == typeof(DateTimeOffset))
        {
            actualResponse = await Sut.SetAsync(new KeyValuePair<CacheKey, string?>[] { new(_cacheKey, value), new(_multiKey, value) }, Now.AddMinutes(5), policy: null, token: testContextAccessor.Current.CancellationToken);
        }
        else
        {
            actualResponse = await Sut.SetAsync(new KeyValuePair<CacheKey, string?>[] { new(_cacheKey, value), new(_multiKey, value) }, policy: null, token: testContextAccessor.Current.CancellationToken);
        }

        actualResponse.Should().Be(expectedResponse);
        await _transaction.Received(1).StringSetAsync(_redisKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Is<CommandFlags>(f => f.HasFlag(CommandFlags.DemandMaster)));
        await _transaction.Received(1).StringSetAsync(_redisMultiKey, Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Is<CommandFlags>(f => f.HasFlag(CommandFlags.DemandMaster)));
    }

    // The library's own connector over a fake multiplexer, whose servers and cached configurations a refresh can change.
    private sealed class RefreshableCluster
    {
        public RefreshableCluster(RedisCacheTests tests, params IPEndPoint[] nodes)
        {
            Servers = [.. nodes.Select(static node => ClearPrimary(node.Port))];
            foreach (var server in Servers)
            {
                server.IsConnected.Returns(true);
            }

            Multiplexer.IsConnected.Returns(true);
            Multiplexer.GetDatabase(Arg.Any<int>(), Arg.Any<object?>()).Returns(tests._database);
            Multiplexer.GetServers().Returns(_ => [.. Servers]);
            Multiplexer.ConfigureAsync(Arg.Any<TextWriter?>()).Returns(_ =>
            {
                OnRefresh();
                return Task.FromResult(Refreshed);
            });
            tests._database.Multiplexer.Returns(Multiplexer);

            var options = Options.Create(new RedisConnectionOptions
            {
                ConnectionString = "localhost:7000",
                EnableHangDetection = false,
                EnableStaleEndpointDetection = false,
            });
            Connector = new RedisConnector(tests._telemetry, new RedisConfigurationOptionsProvider(NullLoggerFactory.Instance, options), new SingleFactory(Multiplexer), options, configurators: null, clock: tests._time, topologyReader: Topology);
            tests._fixture.Inject<IRedisConnector>(Connector);
            tests._cacheOptions.RedisKeyStrategyFactory = null;
            tests.Sut.TopologyReader = Topology;
            tests.AnswerThePrefixProbe();
        }

        public RedisConnector Connector { get; }
        public IConnectionMultiplexer Multiplexer { get; } = Substitute.For<IConnectionMultiplexer>();
        public List<IServer> Servers { get; }
        public InstalledTopology Topology { get; } = new();
        public Action OnRefresh { get; set; } = static () => { };
        public bool Refreshed { get; init; } = true;
    }

    private sealed class SingleFactory(IConnectionMultiplexer multiplexer) : IConnectionMultiplexerFactory
    {
        public ValueTask<IConnectionMultiplexer> CreateAsync(ConfigurationOptions configuration, CancellationToken cancellationToken = default) => new(multiplexer);
    }

    // A server's configuration is the array installed for it, so installing again gives a new instance, as a landed re-read does.
    private sealed class InstalledTopology : IClusterTopologyReader
    {
        private readonly Dictionary<EndPoint, SlotRangeOwner[]> _configurations = [];

        public void Install(EndPoint node, params SlotRangeOwner[] map) => _configurations[node] = [.. map];

        public object? GetConfiguration(IServer server) => _configurations.GetValueOrDefault(server.EndPoint);

        public HashSet<EndPoint> GetMembers(object configuration) => [.. ((SlotRangeOwner[])configuration).Select(static range => range.Owner)];

        public IReadOnlyList<SlotRangeOwner> GetSlotRanges(object configuration) => (SlotRangeOwner[])configuration;
    }

    // Lets something happen between the refresh and the clear's own read of what it left.
    private sealed class InterruptedTopology(IClusterTopologyReader inner) : IClusterTopologyReader
    {
        public Action? BeforeNextRead { get; set; }

        public object? GetConfiguration(IServer server)
        {
            var interrupt = BeforeNextRead;
            BeforeNextRead = null;
            interrupt?.Invoke();
            return inner.GetConfiguration(server);
        }

        public HashSet<EndPoint> GetMembers(object configuration) => inner.GetMembers(configuration);

        public IReadOnlyList<SlotRangeOwner> GetSlotRanges(object configuration) => inner.GetSlotRanges(configuration);
    }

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

    /// <summary>Gives up on a callback that outlasts its timeout and returns the default, as a timeout behind a fallback does.</summary>
    private sealed class Suffix(string suffix)
    {
        public int Runs { get; private set; }

        public Task<KeyValuePair<string, string?>[]> Apply(string[] states)
        {
            Runs++;
            return Task.FromResult(Array.ConvertAll(states, s => new KeyValuePair<string, string?>(s, s + suffix)));
        }
    }

    /// <summary>Lets <paramref name="delay"/> pass on the clock before each command runs, as a retry after a backoff would.</summary>
    private sealed class LateSendPipeline(ManualTimeProvider clock, TimeSpan delay) : IResiliencePipeline
    {
        public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default)
        {
            clock.Advance(delay);
            return callback(cancellationToken);
        }
    }

    private sealed class GivingUpPipeline(TimeSpan timeout, ManualTimeProvider clock) : IResiliencePipeline
    {
        public async ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default)
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            using var timer = clock.CreateTimer(_ => cts.Cancel(), null, timeout, Timeout.InfiniteTimeSpan);
            try
            {
                var running = callback(cts.Token).AsTask();
                clock.Advance(timeout);
                return await running.WaitAsync(cts.Token);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                return defaultValue;
            }
        }
    }

    /// <summary>Runs the command, until <see cref="Refusing"/> is set: then it answers its default without running it, as a pipeline whose circuit has just opened.</summary>
    private sealed class RefusingOnceToldPipeline : IResiliencePipeline
    {
        public bool Refusing { get; set; }

        public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default) =>
            Refusing ? new(defaultValue) : callback(cancellationToken);
    }

    /// <summary>Answers its default without running the command, as a pipeline whose circuit is open.</summary>
    private sealed class RefusingPipeline : IResiliencePipeline
    {
        public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default) =>
            new(defaultValue);
    }
}
