using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

/// <summary>Two nodes on one Redis: a node that was not told of a peer's refresh adopts the refreshed value instead of generating it again.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class RehydrateAdoptIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    private static readonly CachePolicy Policy = new()
    {
        DistributedExpiration = TimeSpan.FromSeconds(30),
        RehydrateEnabled = true,
        Rehydrate = new RehydrateOptions
        {
            Threshold = 0.1,
            BaseCooldown = TimeSpan.FromSeconds(1),
            MaxCooldown = TimeSpan.FromMinutes(1),
            TimeoutFraction = 0.5,
            Name = "adopt-test",
        },
    };

    // A copy is due once 3 s of its 30 s lifetime have passed, and a copy with more than 27 s left is fresh enough to adopt.
    // The node clock runs ServerLead behind the server; b reads a Redis copy with ReadLeft; Due then takes both local copies past the threshold;
    // the Redis copy a's run reads keeps StoredLeft, so a generates. Each margin is at least 1 s on either clock, so the steps before a's
    // refresh may take up to 1 s of real time.
    private static readonly TimeSpan ServerLead = TimeSpan.FromSeconds(1.5);
    private static readonly TimeSpan ReadLeft = TimeSpan.FromSeconds(28);
    private static readonly TimeSpan Due = TimeSpan.FromSeconds(3.5);
    private static readonly TimeSpan StoredLeft = TimeSpan.FromSeconds(25);

    private readonly ManualTimeProvider _time = new(fixture.TimeOrigin);
    private readonly RedisTestSignals _signals = new();
    private readonly string _app = $"ra{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_node_not_told_of_a_peer_refresh_adopts_it_instead_of_generating_again(bool readScripts)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var telemetryA = new RecordingTelemetryProvider();
        var telemetryB = new RecordingTelemetryProvider();
        var a = Node("a", broadcast: true, telemetryA, readScripts);
        var b = Node("b", broadcast: false, telemetryB, readScripts);
        var key = $"it-{Guid.NewGuid():N}";
        var generatedByA = 0;
        var generatedByB = 0;
        var versionOfA = "v1";
        Task<string?> GenerateA(CancellationToken _)
        {
            Interlocked.Increment(ref generatedByA);
            return Task.FromResult<string?>(versionOfA);
        }
        Task<string?> GenerateB(CancellationToken _)
        {
            Interlocked.Increment(ref generatedByB);
            return Task.FromResult<string?>("generated-by-b");
        }

        // A read script on Redis 7 answers the Redis deadline on the server's clock (PEXPIRETIME); GET and PTTL answer the time left,
        // which the node adds to its own clock. Setting the node clock against the server here keeps node start-up out of the margins.
        _time.StepUtc(fixture.TimeOrigin - ServerLead - _time.GetUtcNow());
        (await a.GetOrAddAsync(key, GenerateA, Policy, Ct)).Should().Be("v1");
        await ExpireAsync(key, ReadLeft);
        (await b.GetOrAddAsync(key, GenerateB, Policy, Ct)).Should().Be("v1");

        _time.Advance(Due);
        await ExpireAsync(key, StoredLeft);
        versionOfA = "v2";
        (await a.GetOrAddAsync(key, GenerateA, Policy, Ct)).Should().Be("v1");
        (await EventuallyAsync(() => Tracked(telemetryA, "uipath.caching.rehydrate.succeeded"))).Should().BeTrue("node a refreshed the key");
        generatedByA.Should().Be(2);
        (await LockGoneAsync(key)).Should().BeTrue("node a released the key's rehydrate lock, so node b can win it");

        var served = new List<string?>();
        (await EventuallyAsync(async () =>
        {
            var value = await b.GetOrAddAsync(key, GenerateB, Policy, Ct);
            served.Add(value);
            return value == "v2";
        })).Should().BeTrue("node b serves what a refreshed");

        generatedByB.Should().Be(0);
        served.Should().OnlyContain(v => v == "v1" || v == "v2");
        (await EventuallyAsync(() => Tracked(telemetryB, "uipath.caching.rehydrate.adopted"))).Should().BeTrue("the value is kept before the run reports it");
        Tracked(telemetryB, "uipath.caching.rehydrate.succeeded").Should().BeFalse();
        telemetryB.Metrics.Should().Contain(m => m.Name.Contains("ReadSnapshotAsync", StringComparison.Ordinal), "the adoption read is the snapshot read of the built-in Redis cache");
    }

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }

        GC.SuppressFinalize(this);
    }

    private static bool Tracked(RecordingTelemetryProvider telemetry, string name) => telemetry.Events.Any(e => e.Name == name);

    private Task<bool> EventuallyAsync(Func<bool> condition) => EventuallyAsync(() => Task.FromResult(condition()));

    private Task<bool> EventuallyAsync(Func<Task<bool>> condition) => _signals.UntilAsync(condition, Ct);

    private async Task ExpireAsync(string key, TimeSpan left)
    {
        await using var connection = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        foreach (var redisKey in RedisTestKeys.Keys(connection, $"*{key}"))
        {
            await connection.GetDatabase().KeyExpireAsync(redisKey, left);
        }
    }

    private async Task<bool> LockGoneAsync(string key)
    {
        await using var connection = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        return await EventuallyAsync(() => !RedisTestKeys.Keys(connection, $"*{key}*").Any(k => k.ToString().Contains("rehydrate", StringComparison.Ordinal)));
    }

    private ICache Node(string source, bool broadcast, ICachingTelemetryProvider telemetry, bool readScripts)
    {
        var provider = new ServiceCollection().AddSingleton<TimeProvider>(_time)
            .AddSingleton(telemetry)
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o => o.ReadScriptsEnabled = readScripts);
                    b.AddRedisDistributedLock();
                    b.AddBroadcast();
                    b.AddInMemoryRedis(o =>
                    {
                        o.LocalMaxExpiration = TimeSpan.FromMinutes(1);
                        o.BroadcastEnable = broadcast;
                        // The node's first connection reports a restore, which would drop the copy the test relies on.
                        o.ClearLocalOnReconnect = false;
                    });
                },
                o =>
                {
                    o.KeyNamespace = _app;
                    o.SourceUri = new Uri($"urn:{source}-{_app}");
                })
            .ObserveRedisSignals(_signals)
            .BuildServiceProvider();
        _nodes.Add(provider);
        StreamsReady.Await(provider);
        return provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemoryRedis);
    }
}
