using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute.Extensions;
using StackExchange.Redis;
using UiPath.Caching;
using UiPath.Caching.Policies;
using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

/// <summary>Which writes of the Redis tier the built-in pipeline sends again after a connection is lost with the command already sent: one that leaves the same value when it runs twice, and no write whose answer depends on what the key held.</summary>
public class RedisWriteRepeatTests(ITestContextAccessor testContextAccessor) : IAsyncLifetime
{
    private static readonly TimeSpan Life = TimeSpan.FromMinutes(5);

    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private readonly DateTimeOffset _now = DateTimeOffset.UnixEpoch;
    private CacheKey _cacheKey = default!;
    private IDatabase _database = default!;
    private int _sent;
    private RedisCache? _sut;

    private RedisCache Sut => _sut ??= _fixture.Create<RedisCache>();

    private CancellationToken Ct => testContextAccessor.Current.CancellationToken;

    [Theory]
    [InlineData("set", 2)]
    [InlineData("remove", 2)]
    [InlineData("add", 1)]
    [InlineData("fill", 1)]
    [InlineData("stamped write", 1)]
    [InlineData("create", 1)]
    public async Task A_write_is_sent_again_after_a_lost_connection_only_when_it_leaves_the_same_value(string write, int sent)
    {
        try
        {
            switch (write)
            {
                case "set":
                    await Sut.SetAsync(_cacheKey, "v", Life, policy: null, Ct);
                    break;
                case "remove":
                    await Sut.RemoveAsync<string>(_cacheKey, Ct);
                    break;
                case "add":
                    await Sut.TryAddAsync(_cacheKey, "v", policy: null, token: Ct);
                    break;
                case "fill":
                    await Sut.TryFillAsync(_cacheKey, "v", Life, policy: null, Ct);
                    break;
                case "stamped write":
                    await Sut.WriteIfStampAsync(_cacheKey, "v", _now + Life, policy: null, stamp: null, Ct);
                    break;
                default:
                    await Sut.TryCreateAsync(_cacheKey, "v", _now + Life, policy: null, Ct);
                    break;
            }
        }
        catch (RedisConnectionException)
        {
            // Whether the failure reaches the caller is not what this test checks.
        }

        _sent.Should().Be(sent);
    }

    [Fact]
    public async Task A_create_the_server_refused_and_then_answered_reports_that_answer()
    {
        var answers = new Queue<Task<bool>>([Task.FromException<bool>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "READONLY You can't write against a read only replica.")), Task.FromResult(false)]);
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.NotExists, Arg.Any<CommandFlags>()).Returns(_ => answers.Dequeue());

        (await Sut.TryCreateAsync(_cacheKey, "v", _now + Life, policy: null, Ct)).Should().Be(AddOutcome.Exists, "the refused attempt never ran");
    }

    [Fact]
    public async Task A_create_the_client_refused_before_it_had_a_task_and_then_answered_reports_that_answer()
    {
        var calls = 0;
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.NotExists, Arg.Any<CommandFlags>()).Returns(_ => ++calls == 1 ? throw new RedisCommandException("refused") : Task.FromResult(false));

        (await Sut.TryCreateAsync(_cacheKey, "v", _now + Life, policy: null, Ct)).Should().Be(AddOutcome.Exists, "the refused attempt never ran");
        calls.Should().Be(2);
    }

    [Fact]
    public async Task A_write_and_a_delete_the_client_refused_before_they_had_a_task_were_not_sent()
    {
        _database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), When.Always, Arg.Any<CommandFlags>()).Returns<Task<bool>>(_ => throw new RedisCommandException("refused"));
        _database.KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns<Task<bool>>(_ => throw new RedisCommandException("refused"));

        (await ((IMigrationCache)Sut).WriteAsync(_cacheKey, "v", _now + Life, policy: null, Ct)).Should().Be(StoreOutcome.NotSent);
        (await Sut.DeleteAsync<string>(_cacheKey, Ct)).Should().Be(StoreOutcome.NotSent);
    }

    [Fact]
    public async Task A_delete_the_server_refused_each_time_was_not_sent()
    {
        _database.KeyDeleteAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(Task.FromException<bool>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "READONLY You can't write against a read only replica.")));

        (await Sut.DeleteAsync<string>(_cacheKey, Ct)).Should().Be(StoreOutcome.NotSent);
    }

    [Fact]
    public async Task A_format_rewrite_whose_reply_was_lost_is_not_sent_again()
    {
        var target = new JsonCacheValueSerializer(null);
        var registry = new ValueSerializerRegistry([RegistryEntry.Of("json-headered", target)]);
        var proxy = new SystemJsonByteSerializerProxy();
        using var migrator = new FormatMigrator(new RecordingTelemetryProvider(), new ManualTimeProvider(), NullLogger.Instance);
        var migration = new ValueMigration(migrator, new ValueRewriter(proxy, registry), registry, effective: null);

        var rewrite = async () => await Sut.RewriteStoredAsync<string>("test:key", "\"v\""u8.ToArray(), target, migration, Ct);

        await rewrite.Should().ThrowAsync<RedisConnectionException>("a second run would report the first one's change as another node's");
        _sent.Should().Be(1);
    }

    public ValueTask InitializeAsync()
    {
        _cacheKey = _fixture.Create<string>();
        var clock = _fixture.Freeze<ISystemClock>();
        clock.UtcNow.Returns(_ => _now);
        var time = new SystemClockTimeProvider(clock);
        _fixture.Inject<TimeProvider>(time);
        var telemetry = new RecordingTelemetryProvider();
        var builtIn = new DefaultResiliencePipelineProvider(new ResilienceOptions(), time, NullLoggerFactory.Instance, telemetry, disruptionState: null);
        _fixture.Inject<IResiliencePipelineProvider>(builtIn);
        var cacheKeyStrategy = _fixture.Create<ICacheKeyStrategy>();
        cacheKeyStrategy.GetCacheKey<string>(_cacheKey).Returns(_cacheKey);
        var redisKeyStrategyFactory = _fixture.Create<IRedisKeyStrategyFactory>();
        var redisKeyStrategy = _fixture.Create<IRedisKeyStrategy>();
        redisKeyStrategy.GetRedisKey(_cacheKey).Returns((RedisKey)$"test:{_cacheKey}");
        redisKeyStrategyFactory.Create(Arg.Any<CacheOptions>(), Arg.Any<Type>()).Returns(redisKeyStrategy);
        var options = new RedisCacheOptions { CacheKeyStrategy = cacheKeyStrategy, RedisKeyStrategyFactory = redisKeyStrategyFactory };

        // Every command that writes loses its connection after it was sent; a read finds nothing.
        _database = _fixture.Freeze<IDatabase>();
        _database.ReturnsForAll(_ => Lost<bool>());
        _database.ReturnsForAll(_ => Lost<RedisResult>());
        _database.ReturnsForAll(_ => Lost<long>());
        _fixture.Inject<ISerializerProxy<byte[]>>(new SystemJsonByteSerializerProxy());
        _fixture.Inject(Options.Create(options));
        _fixture.Inject(options);
        _fixture.Inject<ICachingTelemetryProvider>(telemetry);
        _fixture.Inject(new CacheOptions { KeyNamespace = "test" });
        var connector = _fixture.Freeze<IRedisConnector>();
        connector.Database.Returns(_ => _database);
        connector.Version.Returns(_ => new Version(7, 0));
        connector.IsConnected.Returns(true);
        return ValueTask.CompletedTask;
    }

    public ValueTask DisposeAsync()
    {
        _sut?.Dispose();
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    private Task<T> Lost<T>()
    {
        _sent++;
        return Task.FromException<T>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost", null, CommandStatus.Sent));
    }
}
