using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

[Collection(RedisAllocationCollection.Name)]
[Trait("Category", "Integration")]
public sealed class RedisTypedBatchReadAllocationTests(RedisContainerFixture fixture, ITestOutputHelper output)
{
    private const int Rounds = 7;
    private const int PerRound = 200;
    // Calling-thread bytes before the MGET of two keys suspends.
    private const long BatchReadBytes = 512;

    [Fact]
    public async Task A_suspending_typed_batch_read_allocates_its_pinned_bytes()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipWhen(fixture.IsCluster, "A cluster hashes each key for its slot first.");
#if DEBUG
        Assert.Skip("Allocation pins are measured in Release.");
#endif
        Assert.SkipWhen(Environment.GetEnvironmentVariable("CORECLR_ENABLE_PROFILING") == "1", "A profiler is attached, so the allocation count is not the library's alone.");
        using var provider = Provider();
        var cache = Open(provider);
        var token = TestContext.Current.CancellationToken;
        string[] keys = ["first", "second"];
        (await cache.SetAsync([new(keys[0], "v1"), new(keys[1], "v2")], TimeSpan.FromMinutes(2), token)).Should().BeTrue();

        var fewest = long.MaxValue;
        for (var round = 0; round <= Rounds; round++)
        {
            var allocated = 0L;
            var suspended = 0;
            for (var i = 0; i < PerRound; i++)
            {
                var before = GC.GetAllocatedBytesForCurrentThread();
                var pending = cache.TryGetAsync(keys, token);
                var bytes = GC.GetAllocatedBytesForCurrentThread() - before;
                if (!pending.IsCompleted)
                {
                    allocated += bytes;
                    suspended++;
                }

                (await pending).Select(value => value.Value).Should().Equal("v1", "v2");
            }

            if (round > 0 && suspended > 0)
            {
                fewest = Math.Min(fewest, allocated / suspended);
            }
        }

        output.WriteLine($"Suspending typed batch hit: {fewest} B");
        fewest.Should().BeLessThanOrEqualTo(BatchReadBytes);
    }

    [Fact]
    public async Task A_typed_batch_read_answers_by_position_with_a_miss_and_a_repeated_key()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        using var provider = Provider();
        var cache = Open(provider);
        var token = TestContext.Current.CancellationToken;
        string[] keys = ["b", "missing", "a", "b"];
        (await cache.SetAsync([new("a", "1"), new("b", "2")], TimeSpan.FromMinutes(2), token)).Should().BeTrue();

        var values = await cache.TryGetAsync(keys, token);

        values.Should().Equal(new CacheValue<string>(true, "2"), default, new CacheValue<string>(true, "1"), new CacheValue<string>(true, "2"));
        keys.Should().Equal("b", "missing", "a", "b");
    }

    private static ICache<string, string> Open(ServiceProvider provider) =>
        provider.GetRequiredService<ICacheFactory>().CreateCacheFrom(CacheDefinition.Create<string, string>("typed", KnownCacheProviderNames.Redis, new PrefixCacheKeyStrategy("typed")));

    private ServiceProvider Provider() =>
        new ServiceCollection()
            .AddSingleton<TimeProvider>(new ManualTimeProvider(fixture.TimeOrigin))
            .AddLogging()
            .WithoutResilience()
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o => o.ReadScriptsEnabled = false);
                },
                o => o.KeyNamespace = $"tb{Guid.NewGuid():N}"[..10])
            .BuildServiceProvider();
}
