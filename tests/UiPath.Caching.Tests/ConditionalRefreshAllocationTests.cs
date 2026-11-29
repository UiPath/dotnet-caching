using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

[Collection(AllocationCollection.Name)]
public sealed class ConditionalRefreshAllocationTests
{
    private const int Hits = 1000;
    // Bytes per ordinary hit before the rehydrate threshold, measured on the base branch.
    private const long OrdinaryRehydrateHitBytes = 432;
    // Includes the conditional refresh run, validator metadata, suspended write frames, and fake inner-tier allocations up to the blocked write.
    private const long MissBytes = 4528;
    private static readonly CacheKey Key = new("k");
    private static readonly TimeSpan Lifetime = TimeSpan.FromHours(1);
    private static readonly Task<GeneratorResult<string>> Generated = Task.FromResult(default(GeneratorContext<string>).Modified("v", "tag"));
    private static readonly Func<int, GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> UnexpectedGenerator =
        static (_, _, _) => throw new InvalidOperationException("A hit must not call the generator.");

    [Fact]
    public Task A_hit_allocates_nothing() => AssertHitAllocationsAsync(rehydrate: false);

    [Fact]
    public Task A_hit_before_the_rehydrate_threshold_allocates_nothing() => AssertHitAllocationsAsync(rehydrate: true);

    [Fact]
    public async Task The_first_conditional_hit_on_an_ordinary_entry_allocates_nothing()
    {
        // Warm the hit path with an entry that already carries its lifetime.
        await AssertHitAllocationsAsync(rehydrate: true);
        var clock = new ManualTimeProvider();
        using var services = new ServiceCollection().AddSingleton<TimeProvider>(clock)
            .AddCaching(b => b.AddMemory(o => o.TrackStatistics = false), o => o.AppShortName = "alloc")
            .BuildServiceProvider();
        var cache = services.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemory);
        var policy = new CachePolicy
        {
            DistributedExpiration = Lifetime,
            RehydrateEnabled = true,
            Rehydrate = new RehydrateOptions { Threshold = 0.8 },
        };
        var token = TestContext.Current.CancellationToken;
        await cache.SetAsync(Key, "v", policy, token);

        var before = GC.GetAllocatedBytesForCurrentThread();
        var hit = cache.GetOrAddAsync(Key, 0, UnexpectedGenerator, policy, token);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        hit.IsCompletedSuccessfully.Should().BeTrue();
        (await hit).Should().Be("v");
        allocated.Should().Be(0);
    }

    [Fact]
    public async Task A_miss_stays_within_its_pinned_bytes()
    {
        using var peers = new CachePeers();
        var node = peers.Add("a");
        var policy = new CachePolicy();
        var token = TestContext.Current.CancellationToken;
        var written = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Inner.AfterWrite = written.Task;
        var pending = new List<Task>();
        var fewest = long.MaxValue;

        try
        {
            for (var round = 0; round < 200; round++)
            {
                CacheKey key = $"r:{round:D3}";
                var before = GC.GetAllocatedBytesForCurrentThread();
                var miss = ((ICache)node.Cache).GetOrAddAsync<string, int>(key, 0, static (_, _, _) => Generated, policy, token);
                var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
                miss.IsCompleted.Should().BeFalse();
                pending.Add(miss.AsTask());
                fewest = Math.Min(fewest, allocated);
            }
        }
        finally
        {
            written.SetResult();
            await Task.WhenAll(pending);
        }

        fewest.Should().BeLessThanOrEqualTo(MissBytes);
    }

    [Fact]
    public async Task An_ordinary_hit_before_the_rehydrate_threshold_stays_within_its_pinned_bytes()
    {
        var clock = new ManualTimeProvider();
        using var services = new ServiceCollection().AddSingleton<TimeProvider>(clock)
            .AddCaching(b => b.AddMemory(o => o.TrackStatistics = false), o => o.AppShortName = "alloc")
            .BuildServiceProvider();
        var cache = services.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemory);
        var policy = new CachePolicy
        {
            DistributedExpiration = Lifetime,
            RehydrateEnabled = true,
            Rehydrate = new RehydrateOptions { Threshold = 0.8 },
        };
        var token = TestContext.Current.CancellationToken;
        await cache.GetOrAddAsync<string>(Key, static _ => Task.FromResult<string?>("v"), policy, token);
        clock.Advance(TimeSpan.FromMinutes(47));

        MeasureHits();
        MeasureHits().Should().Be(Hits * OrdinaryRehydrateHitBytes);

        long MeasureHits()
        {
            var before = GC.GetAllocatedBytesForCurrentThread();
            for (var i = 0; i < Hits; i++)
            {
                var hit = cache.GetOrAddAsync<string>(Key, static _ => throw new InvalidOperationException("A hit must not call the generator."), policy, token);
                if (!hit.IsCompletedSuccessfully || hit.Result != "v")
                {
                    throw new InvalidOperationException("A local hit must return the kept value synchronously.");
                }
            }

            return GC.GetAllocatedBytesForCurrentThread() - before;
        }
    }

    private static async Task AssertHitAllocationsAsync(bool rehydrate)
    {
        var clock = new ManualTimeProvider();
        using var services = new ServiceCollection().AddSingleton<TimeProvider>(clock)
            .AddCaching(b => b.AddMemory(o => o.TrackStatistics = false), o => o.AppShortName = "alloc")
            .BuildServiceProvider();
        var cache = services.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemory);
        var policy = new CachePolicy
        {
            DistributedExpiration = Lifetime,
            RehydrateEnabled = rehydrate,
            Rehydrate = new RehydrateOptions { Threshold = 0.8 },
        };
        var token = TestContext.Current.CancellationToken;
        await cache.GetOrAddAsync<string, int>(Key, 0, static (_, _, _) => Generated, policy, token);
        clock.Advance(TimeSpan.FromMinutes(47));

        HitBytes(cache, policy, token);
        HitBytes(cache, policy, token).Should().Be(0);
    }

    private static long HitBytes(ICache cache, CachePolicy policy, CancellationToken token)
    {
        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < Hits; i++)
        {
            var hit = cache.GetOrAddAsync(Key, 0, UnexpectedGenerator, policy, token);
            if (!hit.IsCompletedSuccessfully || hit.Result != "v")
            {
                throw new InvalidOperationException("A local hit must return the kept value synchronously.");
            }
        }

        return GC.GetAllocatedBytesForCurrentThread() - before;
    }
}
