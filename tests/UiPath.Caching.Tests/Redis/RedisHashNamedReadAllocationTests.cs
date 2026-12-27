using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

[Collection(RedisAllocationCollection.Name)]
[Trait("Category", "Integration")]
public sealed class RedisHashNamedReadAllocationTests(RedisContainerFixture fixture, ITestOutputHelper output)
{
    private const int Rounds = 7;
    private const int PerRound = 200;
    // Calling-thread bytes before a one-field HMGET suspends, capped at the pre-tag budget.
    private const long NamedReadBytes = 896;

    [Fact]
    public async Task A_suspending_named_hash_read_allocates_its_pinned_bytes()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
#if DEBUG
        Assert.Skip("Allocation pins are measured in Release.");
#endif
        Assert.SkipWhen(Environment.GetEnvironmentVariable("CORECLR_ENABLE_PROFILING") == "1", "A profiler is attached, so the allocation count is not the library's alone.");
        using var provider = new ServiceCollection()
            .AddSingleton<TimeProvider>(new ManualTimeProvider(fixture.TimeOrigin))
            .AddLogging()
            .WithoutResilience()
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o => o.ReadScriptsEnabled = false);
                },
                o => o.KeyNamespace = $"hn{Guid.NewGuid():N}"[..10])
            .BuildServiceProvider();
        var cache = provider.GetRequiredService<ICacheFactory>().CreateHashCache(KnownCacheProviderNames.Redis);
        var token = TestContext.Current.CancellationToken;
        CacheKey key = $"alloc:{Guid.NewGuid():N}";
        string[] fields = ["field"];
        (await cache.SetAsync<string>(key, new Dictionary<string, string?> { ["field"] = "value" }, TimeSpan.FromMinutes(2), token)).Should().BeTrue();

        var fewest = long.MaxValue;
        for (var round = 0; round <= Rounds; round++)
        {
            var allocated = 0L;
            var suspended = 0;
            for (var i = 0; i < PerRound; i++)
            {
                var before = GC.GetAllocatedBytesForCurrentThread();
                var pending = cache.GetAsync<string>(key, fields, token);
                var bytes = GC.GetAllocatedBytesForCurrentThread() - before;
                if (!pending.IsCompleted)
                {
                    allocated += bytes;
                    suspended++;
                }

                (await pending)["field"].Should().Be("value");
            }

            if (round > 0 && suspended > 0)
            {
                fewest = Math.Min(fewest, allocated / suspended);
            }
        }

        output.WriteLine($"Suspending named hash hit: {fewest} B");
        fewest.Should().BeLessThanOrEqualTo(NamedReadBytes);
    }
}
