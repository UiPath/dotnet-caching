using AwesomeAssertions.Execution;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

/// <summary>A layered read that misses the local tier and finds the value in Redis pays for the Redis read, the single flight and the local copy with its change token.</summary>
[Collection(RedisAllocationCollection.Name)]
[Trait("Category", "Integration")]
public sealed class LocalFillAllocationTests(RedisContainerFixture fixture, ITestOutputHelper output) : IDisposable
{
    private const int Rounds = 7;
    private const int PerRound = 200;

    // Measured by this test in Release against Redis 7.4, scripts off: the fewest over 7 rounds of 200 reads after one warm-up round, counted
    // process-wide so the local fill on the reply's thread is in it, whole bytes per read.
    // Measured on Microsoft.NETCore.App 10.0.15 (net10.0) and 11.0.0 (net11.0), with StackExchange.Redis 3.5.0, Microsoft.Extensions.Caching.Memory
    // 10.0.15 and 11.0.0, and Redis server 7.4.12. Another runtime or client version may allocate differently, so measure again before moving a pin.
    // Server clock, net10.0: 3848 B before the local copy was trimmed, 3440 B after. net11.0: 3440 B after.
    // The reader that starts the shared read runs it itself, and the key of the read is smaller: 3032 B on both.
    private const long ServerClockBytes = 3032;

    // The client clock reads the entry with one GET, whose command no longer costs a task. net10.0: 3512 B before, 2928 B after. net11.0: 2928 B after.
    // With the shared read as above: 2520 B on both.
    private const long ClientClockBytes = 2520;

    // The counter is process-wide, so background work of the Redis client adds a few bytes per read.
    private const long NoiseBytes = 48;
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(2);

    // 100 bytes as JSON, quotes included.
    private static readonly string Value = new('v', 98);

    private readonly string _app = $"lf{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_read_that_fills_the_local_tier_from_Redis_allocates_its_pinned_bytes()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
#if DEBUG
        Assert.Skip("Allocation pins are measured in Release.");
#endif
        Assert.SkipWhen(Environment.GetEnvironmentVariable("CORECLR_ENABLE_PROFILING") == "1", "A profiler is attached, so the allocation count is not the library's alone.");
        var server = await PerReadAsync(Node(FrameClock.Server));
        var client = await PerReadAsync(Node(FrameClock.Client));

        output.WriteLine($"{Environment.Version.Major}: read that fills the local tier, server clock {server} B, client clock {client} B");
        using var scope = new AssertionScope();
        server.Should().BeLessThanOrEqualTo(ServerClockBytes + NoiseBytes, $"under the server clock the read allocated {server} B");
        client.Should().BeLessThanOrEqualTo(ClientClockBytes + NoiseBytes, $"under the client clock the read allocated {client} B");
    }

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }

        GC.SuppressFinalize(this);
    }

    /// <summary>The fewest bytes per read of a key the local tier does not hold, over the rounds after the first, counted process-wide so the fill on the reply's thread is in it.</summary>
    private static async Task<long> PerReadAsync(ICacheFactory factory)
    {
        // Written through the Redis tier alone, so the local tier of the layered cache holds none of the keys.
        var writer = new Cache<string>(factory.CreateCache(KnownCacheProviderNames.Redis));
        var cache = new Cache<string>(factory.CreateCache(KnownCacheProviderNames.InMemoryRedis));
        var keys = Enumerable.Range(0, (Rounds + 1) * PerRound).Select(i => (CacheKey)$"alloc:{Guid.NewGuid():N}:{i}").ToArray();
        foreach (var key in keys)
        {
            (await writer.SetAsync(key, Value, Ttl, Ct)).Should().BeTrue();
        }

        for (var i = 0; i < PerRound; i++)
        {
            (await cache.GetAsync(keys[i], CancellationToken.None)).Should().Be(Value);
        }

        // The minimum filters allocations from Redis client background work. The token cannot cancel, as in a read with no token.
        var fewest = long.MaxValue;
        for (var round = 1; round <= Rounds; round++)
        {
            var before = GC.GetTotalAllocatedBytes(precise: true);
            for (var i = 0; i < PerRound; i++)
            {
                await cache.GetAsync(keys[(round * PerRound) + i], CancellationToken.None).ConfigureAwait(false);
            }

            fewest = Math.Min(fewest, (GC.GetTotalAllocatedBytes(precise: true) - before) / PerRound);
        }

        // A key read in a measured round is served again, so its read found the value.
        (await cache.GetAsync(keys[^1], CancellationToken.None)).Should().Be(Value);
        return fewest;
    }

    private ICacheFactory Node(FrameClock frameClock)
    {
        var node = new ServiceCollection()
            .AddSingleton<TimeProvider>(new ManualTimeProvider(DateTimeOffset.UnixEpoch))
            .AddLogging()
            .WithoutResilience()
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o =>
                    {
                        o.ReadScriptsEnabled = false;
                        o.EntryMetadataEnabled = true;
                        o.FormatNegotiation.Mode = FormatNegotiationMode.Force;
                        o.FrameClock = frameClock;
                    });
                    b.AddBroadcast();
                    b.AddInMemoryRedis(o => o.LocalMaxExpiration = TimeSpan.FromMinutes(1));
                },
                o =>
                {
                    o.KeyNamespace = _app;
                    o.SourceUri = new Uri($"urn:{_app}-{_nodes.Count}");
                })
            .BuildServiceProvider();
        _nodes.Add(node);
        return node.GetRequiredService<ICacheFactory>();
    }
}
