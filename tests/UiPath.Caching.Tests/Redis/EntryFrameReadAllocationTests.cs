using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Redis;

/// <summary>A value-only hit under a format with a window is one transaction of four commands where a plain hit is one GET; the two costs are pinned side by side.</summary>
[Collection(RedisAllocationCollection.Name)]
[Trait("Category", "Integration")]
public sealed class EntryFrameReadAllocationTests(RedisContainerFixture fixture, ITestOutputHelper output) : IDisposable
{
    private const int Rounds = 7;
    private const int PerRound = 200;

    // Measured by this test in Release against Redis 7.4, scripts off: the fewest over 7 rounds of 200 hits after one warm-up round, the bytes allocated
    // on the calling thread before the first await of the hit completes, whole bytes per call.
    // net8.0: plain GET hit 480 B, windowed hit 3968 B. net10.0: plain GET hit 480 B, windowed hit 3968 B.
    private const long PlainHitBytes = 480;
    private const long WindowedHitBytes = 3968;

    // The plain entry read also asks for the TTL. Count only calls whose entry read suspends.
    private const long PlainEntryHitBytes = 1344;

    // The same entry read under distributed fail-safe with stale reads off: net8.0 and net10.0 3832 B, as on the base without the option.
    private const long WindowedEntryHitBytes = 3832;
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(2);
    private static readonly CachePolicy Windowed = new()
    {
        FailSafeEnabled = true,
        FailSafeDistributedEnabled = true,
        FailSafeDistributedMaxStaleAge = TimeSpan.FromMinutes(1),
        DistributedExpiration = Ttl,
    };

    private readonly string _app = $"ra{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_windowed_hit_allocates_its_pinned_bytes_and_a_plain_hit_its_own()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
#if DEBUG
        Assert.Skip("Allocation pins are measured in Release.");
#endif
        Assert.SkipWhen(Environment.GetEnvironmentVariable("CORECLR_ENABLE_PROFILING") == "1", "A profiler is attached, so the allocation count is not the library's alone.");
        var cache = Node();
        var plain = await PerHitAsync(cache, null);
        var windowed = await PerHitAsync(cache, Windowed);

        output.WriteLine($"{RuntimeTfm()}: plain GET hit {plain} B, windowed hit {windowed} B");
        plain.Should().BeLessThanOrEqualTo(PlainHitBytes, $"a plain hit allocated {plain} B");
        windowed.Should().BeLessThanOrEqualTo(WindowedHitBytes, $"a windowed hit allocated {windowed} B");
    }

    [Fact]
    public async Task A_suspending_plain_entry_hit_allocates_its_pinned_bytes()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
#if DEBUG
        Assert.Skip("Allocation pins are measured in Release.");
#endif
        Assert.SkipWhen(Environment.GetEnvironmentVariable("CORECLR_ENABLE_PROFILING") == "1", "A profiler is attached, so the allocation count is not the library's alone.");
        var fewest = await PerSuspendingEntryHitAsync(Node(), null);

        output.WriteLine($"{RuntimeTfm()}: suspending plain entry hit {fewest} B");
        fewest.Should().BeLessThanOrEqualTo(PlainEntryHitBytes);
    }

    [Fact]
    public async Task A_suspending_windowed_entry_hit_without_stale_reads_allocates_its_pinned_bytes()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
#if DEBUG
        Assert.Skip("Allocation pins are measured in Release.");
#endif
        Assert.SkipWhen(Environment.GetEnvironmentVariable("CORECLR_ENABLE_PROFILING") == "1", "A profiler is attached, so the allocation count is not the library's alone.");
        var fewest = await PerSuspendingEntryHitAsync(Node(), Windowed);

        output.WriteLine($"{RuntimeTfm()}: suspending windowed entry hit {fewest} B");
        fewest.Should().BeLessThanOrEqualTo(WindowedEntryHitBytes);
    }

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }

        GC.SuppressFinalize(this);
    }

    private static string RuntimeTfm() => Environment.Version.Major.ToString(System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>The fewest bytes per entry hit whose read suspends, over the rounds after the first.</summary>
    private static async Task<long> PerSuspendingEntryHitAsync(ICache cache, CachePolicy? policy)
    {
        CacheKey key = $"alloc:{Guid.NewGuid():N}";
        (await cache.SetAsync(key, "v", Ttl, policy, Ct)).Should().BeTrue();

        var fewest = long.MaxValue;
        for (var round = 0; round <= Rounds; round++)
        {
            var allocated = 0L;
            var suspended = 0;
            for (var i = 0; i < PerRound; i++)
            {
                var before = GC.GetAllocatedBytesForCurrentThread();
                var pending = cache.GetCacheEntryAsync<string>(key, policy, Ct);
                var bytes = GC.GetAllocatedBytesForCurrentThread() - before;
                if (!pending.IsCompleted)
                {
                    allocated += bytes;
                    suspended++;
                }

                (await pending).Value.Should().Be("v");
            }

            if (round > 0 && suspended > 0)
            {
                fewest = Math.Min(fewest, allocated / suspended);
            }
        }

        return fewest;
    }

    private static async Task<long> PerHitAsync(ICache cache, CachePolicy? policy)
    {
        var keys = Enumerable.Range(0, (Rounds + 1) * PerRound).Select(i => (CacheKey)$"alloc:{Guid.NewGuid():N}:{i}").ToArray();
        foreach (var key in keys)
        {
            (await cache.SetAsync(key, "v", Ttl, policy, Ct)).Should().BeTrue();
        }

        for (var i = 0; i < PerRound; i++)
        {
            (await cache.GetAsync<string>(keys[i], policy, Ct)).Should().Be("v");
        }

        var fewest = long.MaxValue;
        for (var round = 1; round <= Rounds; round++)
        {
            var allocated = 0L;
            for (var i = 0; i < PerRound; i++)
            {
                var before = GC.GetAllocatedBytesForCurrentThread();
                var pending = cache.GetAsync<string>(keys[(round * PerRound) + i], policy, Ct);
                allocated += GC.GetAllocatedBytesForCurrentThread() - before;
                (await pending).Should().Be("v");
            }

            fewest = Math.Min(fewest, allocated / PerRound);
        }

        return fewest;
    }

    private ICache Node()
    {
        var node = new ServiceCollection()
            .AddSingleton<TimeProvider>(new ManualTimeProvider(DateTimeOffset.UnixEpoch))
            .AddLogging()
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o =>
                    {
                        o.ReadScriptsEnabled = false;
                        o.EntryMetadataEnabled = true;
                        o.FormatNegotiation.Mode = FormatNegotiationMode.Force;
                    });
                },
                o => o.AppShortName = _app)
            .BuildServiceProvider();
        _nodes.Add(node);
        return node.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
    }
}
