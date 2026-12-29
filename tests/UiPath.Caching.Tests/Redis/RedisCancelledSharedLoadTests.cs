using System.Collections.Concurrent;
using System.Reflection;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

/// <summary>The Redis cache over a substituted database that keeps what is stored.</summary>
public class RedisCancelledSharedLoadTests : CancelledSharedLoadContract
{
    private protected static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    private readonly ConcurrentDictionary<RedisKey, RedisValue> _stored = new();

    public RedisCancelledSharedLoadTests() => Cache = Build();

    private protected static TimeSpan Life { get; } = TimeSpan.FromMinutes(5);

    private protected RedisCache Cache { get; }

    protected override Task<string?> LoadAsync(Func<CancellationToken, Task<string?>> generator, CancellationToken token) =>
        Cache.GetOrAddAsync("k", generator, Life, policy: null, token).AsTask();

    private protected override RunTableHook HookLoads()
    {
        var hook = new RunTableHook();
        var tables = (ConcurrentDictionary<Type, object>)typeof(RedisCache).GetField("_generations", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(Cache)!;
        tables[typeof(string)] = new InFlight<HashedRedisKey, string?>(hook.Comparer<HashedRedisKey>());
        return hook;
    }

    private RedisCache Build()
    {
        var database = Substitute.For<IDatabase>();
        database.StringGetAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(call => _stored.GetValueOrDefault(call.Arg<RedisKey>()));
        database.StringGetWithExpiryAsync(Arg.Any<RedisKey>(), Arg.Any<CommandFlags>()).Returns(call => new RedisValueWithExpiry(_stored.GetValueOrDefault(call.Arg<RedisKey>()), Life));
        database.StringSetAsync(Arg.Any<RedisKey>(), Arg.Any<RedisValue>(), Arg.Any<TimeSpan?>(), Arg.Any<When>(), Arg.Any<CommandFlags>()).Returns(call =>
        {
            _stored[call.Arg<RedisKey>()] = call.Arg<RedisValue>();
            return true;
        });
        var connector = Substitute.For<IRedisConnector>();
        connector.IsConnected.Returns(true);
        connector.Version.Returns(new Version(6, 0));
        connector.Database.Returns(database);
        var pipelines = Substitute.For<IResiliencePipelineProvider>();
        pipelines.Get(Arg.Any<string>()).Returns(EmptyResiliencePipeline.Instance);
        return new RedisCache(
            connector,
            new SystemJsonByteSerializerProxy(),
            pipelines,
            NullTelemetryProvider.Instance,
            new RedisCacheOptions(),
            new CacheOptions { KeyNamespace = "test" },
            new DefaultCachePolicyFactory(null, null),
            new ManualTimeProvider(Start),
            NullLogger<RedisCache>.Instance);
    }
}

public sealed class RedisExpiringCancelledSharedLoadTests : RedisCancelledSharedLoadTests
{
    protected override Task<string?> LoadAsync(Func<CancellationToken, Task<string?>> generator, CancellationToken token) =>
        Cache.GetOrAddWithExpirationAsync("k", async ct => new GeneratedValue<string>(await generator(ct)), policy: null, token).AsTask();
}

public sealed class RedisResultCancelledSharedLoadTests : RedisCancelledSharedLoadTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_result_call_reports_the_load_that_answered_it(bool generates)
    {
        var hook = HookLoads();
        var shared = new GatedLoad(Cancelled());
        var next = new GatedLoad(value: "next");
        var first = Cache.GetOrAddAsync<string>("k", shared.RunAsync, Life, policy: null, CancellationToken.None).AsTask();
        var waiter = Cache.GetOrAddResultAsync<string>("k", new GatedLoad(value: "own", open: true).RunAsync, Life, policy: null, Ct).AsTask();
        Task<string?>? second = null;
        var joined = generates
            ? Task.CompletedTask
            : hook.TakeOver(() => second = Cache.GetOrAddAsync<string>("k", next.RunAsync, Life * 2, policy: null, CancellationToken.None).AsTask());
        shared.Open();
        await Task.WhenAny(joined, waiter).WaitAsync(Ct);
        next.Open();

        (await waiter).Should().Be(generates
            ? new CacheResult<string>("own", Start + Life, WasGenerated: true)
            : new CacheResult<string>("next", Start + (Life * 2), WasGenerated: false));
        await Throws<OperationCanceledException>(first);
        if (second is not null)
        {
            (await second).Should().Be("next");
        }
    }

    protected override async Task<string?> LoadAsync(Func<CancellationToken, Task<string?>> generator, CancellationToken token) =>
        (await Cache.GetOrAddResultAsync("k", generator, Life, policy: null, token)).Value;
}
