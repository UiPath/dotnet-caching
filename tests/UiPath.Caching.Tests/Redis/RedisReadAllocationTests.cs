using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

[Collection(RedisAllocationCollection.Name)]
[Trait("Category", "Integration")]
public sealed class RedisReadAllocationTests(RedisContainerFixture fixture)
{
    private const string RedisOff = "Set RUN_REDIS_INTEGRATION_TESTS=1 to run.";
    private const string ReleaseOnly = "Allocation pins require a 64-bit Release build.";
    private const string Profiling = "CORECLR_ENABLE_PROFILING";
    private const string ProfilerAttached = "A profiler changes allocation counts.";

    private const int Attempts = 64;
    private const int BatchSize = 32;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_plain_entry_miss_stays_within_its_allocation_budget()
    {
        using var provider = Node();
        var cache = provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
        CacheKey key = Guid.NewGuid().ToString("N");
        var bytes = await SuspendedBytesAsync(() => cache.GetCacheEntryAsync<string>(key, null, Ct), entry => entry.Found.Should().BeFalse());
        bytes.Should().BeLessThanOrEqualTo(880);
    }

    // A wide value makes the discarded result alone exceed this budget even with telemetry off.
    [Fact]
    public Task A_batch_read_allocates_one_result_buffer() => CheckBatchAsync<(Guid, Guid)?>(2_800);

    [Fact]
    public Task A_batch_without_telemetry_skips_per_key_tracking() => CheckBatchAsync<string>(2_304);

    // Count only the calling thread before suspension, excluding the reply and its decoding.
    private static async Task<long> SuspendedBytesAsync<T>(Func<ValueTask<T>> read, Action<T> verify)
    {
        var fewest = long.MaxValue;
        for (var i = 0; i < Attempts; i++)
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            var pending = read();
            var bytes = GC.GetAllocatedBytesForCurrentThread() - before;
            if (!pending.IsCompleted)
            {
                fewest = Math.Min(fewest, bytes);
            }

            verify(await pending);
        }

        return fewest;
    }

    private async Task CheckBatchAsync<T>(long limit)
    {
        using var provider = Node();
        var cache = provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
        CacheKey[] keys = [.. Enumerable.Range(0, BatchSize).Select(_ => new CacheKey(Guid.NewGuid().ToString("N")))];
        var bytes = await SuspendedBytesAsync(() => cache.GetAsync<T>(keys, null, Ct), pairs => pairs.Select(pair => pair.Key).Should().Equal(keys));
        bytes.Should().BeLessThanOrEqualTo(limit);
    }

    private ServiceProvider Node()
    {
        Assert.SkipUnless(fixture.Enabled, RedisOff);
#if DEBUG
        Assert.Skip(ReleaseOnly);
#endif
        Assert.SkipUnless(IntPtr.Size == 8, ReleaseOnly);
        Assert.SkipWhen(Environment.GetEnvironmentVariable(Profiling) == "1", ProfilerAttached);
        return new ServiceCollection()
            .AddSingleton<TimeProvider>(new ManualTimeProvider(DateTimeOffset.UnixEpoch))
            .AddLogging()
            .WithoutResilience()
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis();
                },
                o => o.KeyNamespace = $"rb{Guid.NewGuid():N}"[..10])
            .BuildServiceProvider();
    }
}
