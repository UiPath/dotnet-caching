using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Policies;
using UiPath.Caching.Redis;
using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

// The FrameClock option without a server: a substituted database answers each GET by the flags it carries, so the test can take the
// primary away and see which reads would have reached a replica. Only the fake clock moves.
public sealed class FrameClockOptionTests
{
    private const string Stored = "A";
    private const string Generated = "generated";
    private const string PrimaryDown = "no connection is available to the primary";
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan Life = TimeSpan.FromMinutes(5);
    private static readonly DateTimeOffset Start = new(2026, 12, 6, 10, 0, 0, TimeSpan.Zero);
    private static readonly CacheKey Key = "k";
    private static readonly CachePolicy Windowed = FrameWriteRig.Windowed();

    private readonly ManualTimeProvider _clock = new(Start);
    private readonly IDatabase _database = Substitute.For<IDatabase>();
    private readonly List<CommandFlags> _reads = [];
    private readonly WarningLog _log = new();
    private RedisValue _primary = RedisValue.Null;
    private RedisValue _replica = RedisValue.Null;
    private bool _primaryUp = true;

    public enum Probe
    {
        Get,
        GetOrAdd,
        GetOrAddWithExpiration,
    }

    public static TheoryData<Probe> Probes => [.. Enum.GetValues<Probe>()];

    public static TheoryData<FrameClock, RedisReadFrom, int> WarningCombinations => new()
    {
        { FrameClock.Client, RedisReadFrom.Replica, 1 },
        { FrameClock.Client, RedisReadFrom.Master, 0 },
        { FrameClock.Server, RedisReadFrom.Replica, 0 },
        { FrameClock.Server, RedisReadFrom.Master, 0 },
    };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Probes))]
    public async Task A_Client_read_never_goes_to_a_replica_when_the_primary_is_unreachable(Probe probe)
    {
        var cache = Cache(FrameClock.Client);
        _replica = Frame(cache, Start + Life, Window);
        _primaryUp = false;

        var got = await ReadAsync(cache, probe);

        got.Should().Be(probe == Probe.Get ? null : Generated, "the frame on the replica was not judged by the primary");
        _reads.Should().NotBeEmpty().And.OnlyContain(flags => flags.HasFlag(CommandFlags.DemandMaster));
    }

    [Theory]
    [MemberData(nameof(Probes))]
    public async Task A_Client_read_with_the_primary_up_is_one_GET_to_the_primary(Probe probe)
    {
        var cache = Cache(FrameClock.Client);
        _primary = Frame(cache, Start + Life, Window);

        var got = await ReadAsync(cache, probe);

        got.Should().Be(Stored);
        _reads.Should().Equal(CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task The_server_clock_keeps_the_flags_of_a_plain_GET()
    {
        var cache = Cache(FrameClock.Server);
        _primary = (RedisValue)((IByteCodecCache)cache).Encode(Stored, null);

        var got = await cache.GetAsync<string>(Key, null, Ct);

        got.Should().Be(Stored);
        _reads.Should().Equal(CommandFlags.PreferMaster);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Client_judges_a_windowed_frame_by_its_own_expiration_whether_or_not_this_node_writes_frames(bool entryMetadata)
    {
        var cache = Cache(FrameClock.Client, entryMetadata: entryMetadata);
        _primary = Frame(cache, Start + Life, Window);

        var before = await cache.GetAsync<string>(Key, null, Ct);
        _clock.Advance(Life + TimeSpan.FromSeconds(1));
        var after = await cache.GetAsync<string>(Key, null, Ct);

        before.Should().Be(Stored);
        after.Should().BeNull();
        _reads.Should().Equal(CommandFlags.DemandMaster, CommandFlags.DemandMaster);
    }

    [Fact]
    public async Task Client_misses_a_windowed_frame_whose_expiration_is_the_Never_sentinel()
    {
        var cache = Cache(FrameClock.Client);
        _primary = Frame(cache, DateTimeOffset.MaxValue, Window);

        var got = await cache.GetAsync<string>(Key, null, Ct);

        got.Should().BeNull();
    }

    [Theory]
    [InlineData(FrameClock.Server)]
    [InlineData(FrameClock.Client)]
    public async Task A_framed_point_read_keeps_a_windowed_frame_with_the_Never_sentinel_whatever_the_option(FrameClock clock)
    {
        var cache = Cache(clock);
        _primary = Frame(cache, DateTimeOffset.MaxValue, Window);

        var read = await cache.ReadSnapshotAsync<string>(Key, null, SnapshotReadForm.FramedPoint, Ct);

        read.Outcome.Should().Be(SnapshotOutcome.Found);
        read.Entry!.Value.Should().Be(Stored);
    }

    [Fact]
    public void An_undefined_value_is_refused_when_the_cache_is_built()
    {
        var build = () => Cache((FrameClock)7);

        build.Should().Throw<InvalidOperationException>().WithMessage("*FrameClock must be Server or Client*");
    }

    [Theory]
    [MemberData(nameof(WarningCombinations))]
    public void Client_with_replica_reads_is_logged_once_as_ignored(FrameClock clock, RedisReadFrom readFrom, int warnings)
    {
        _ = Cache(clock, readFrom);

        _log.Warnings.Count(warning => warning.Contains("FrameClock", StringComparison.Ordinal)).Should().Be(warnings);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_get_or_add_and_a_result_call_share_one_run_under_either_clock(bool resultFirst)
    {
        foreach (var clock in Enum.GetValues<FrameClock>())
        {
            var cache = Cache(clock);
            var generated = 0;
            var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            async Task<string?> GenerateAsync(string value)
            {
                Interlocked.Increment(ref generated);
                started.SetResult();
                await release.Task;
                return value;
            }

            Task<string?> Joined(string value)
            {
                Interlocked.Increment(ref generated);
                return Task.FromResult<string?>(value);
            }

            ValueTask<CacheResult<string>> result;
            ValueTask<string?> plain;
            if (resultFirst)
            {
                result = cache.GetOrAddResultAsync<string>(Key, _ => GenerateAsync("result-generated"), Windowed, Ct);
                await started.Task;
                plain = cache.GetOrAddAsync<string>(Key, _ => Joined("plain-generated"), Windowed, Ct);
            }
            else
            {
                plain = cache.GetOrAddAsync<string>(Key, _ => GenerateAsync("plain-generated"), Windowed, Ct);
                await started.Task;
                result = cache.GetOrAddResultAsync<string>(Key, _ => Joined("result-generated"), Windowed, Ct);
            }

            release.SetResult();
            var plainValue = await plain;
            var resultValue = await result;

            var winner = resultFirst ? "result-generated" : "plain-generated";
            generated.Should().Be(1, "one generator runs for the key under {0}", clock);
            plainValue.Should().Be(winner);
            resultValue.Value.Should().Be(winner);
            resultValue.WasGenerated.Should().Be(resultFirst, "only the call that started the run reports a generated value, under {0}", clock);
        }
    }

    private static RedisValue Frame(RedisCache cache, DateTimeOffset expiration, TimeSpan window) =>
        EntryFrame.Write(((IByteCodecCache)cache).Encode(Stored, null), expiration, window, null);

    private static async Task<string?> ReadAsync(RedisCache cache, Probe probe) => probe switch
    {
        Probe.Get => await cache.GetAsync<string>(Key, Windowed, Ct),
        Probe.GetOrAdd => await cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>(Generated), Windowed, Ct),
        _ => await cache.GetOrAddWithExpirationAsync<string>(Key, _ => Task.FromResult(new GeneratedValue<string>(Generated)), Windowed, Ct),
    };

    // A GET carrying DemandMaster is the primary's alone. Any other GET is what SE.Redis may send to a replica once the primary is unreachable.
    private Task<RedisValue> Serve(CommandFlags flags)
    {
        lock (_reads)
        {
            _reads.Add(flags);
        }

        if (_primaryUp)
        {
            return Task.FromResult(_primary);
        }

        return flags.HasFlag(CommandFlags.DemandMaster)
            ? Task.FromException<RedisValue>(new RedisConnectionException(ConnectionFailureType.UnableToResolvePhysicalConnection, flags, PrimaryDown))
            : Task.FromResult(_replica);
    }

    private RedisCache Cache(FrameClock clock, RedisReadFrom readFrom = RedisReadFrom.Master, bool entryMetadata = true)
    {
        _database.StringGetAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(call => Serve(call.Arg<CommandFlags>()));
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(true);
        var connector = Substitute.For<IRedisConnector>();
        connector.IsConnected.Returns(true);
        connector.Version.Returns(new Version(6, 0));
        connector.Database.Returns(_database);
        var pipelines = Substitute.For<IResiliencePipelineProvider>();
        pipelines.Get(Arg.Any<string>()).Returns(EmptyResiliencePipeline.Instance);
        return new RedisCache(
            connector,
            new SystemJsonByteSerializerProxy(),
            pipelines,
            NullTelemetryProvider.Instance,
            new RedisCacheOptions { EntryMetadataEnabled = entryMetadata, FrameClock = clock, ReadFrom = readFrom },
            new CacheOptions { KeyNamespace = "test" },
            new DefaultCachePolicyFactory(null, null),
            _clock,
            _log.Logger);
    }

    private sealed class WarningLog
    {
        private readonly List<string> _warnings = [];

        public IReadOnlyList<string> Warnings => _warnings;

        public ILogger<RedisCache> Logger => new Recording(_warnings);

        private sealed class Recording(List<string> warnings) : ILogger<RedisCache>
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (logLevel == LogLevel.Warning)
                {
                    warnings.Add(formatter(state, exception));
                }
            }
        }
    }
}
