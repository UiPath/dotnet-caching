using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Redis;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests;

[Collection(AllocationCollection.Name)]
public sealed class ConditionalRefreshAllocationTests
{
    private const int Hits = 1000;
    // Bytes per ordinary hit before the rehydrate threshold, measured on the base branch.
#if NET11_0_OR_GREATER
    // The net11 runtime allocates 16 B less on this path.
    private const long OrdinaryRehydrateHitBytes = 416;
#else
    private const long OrdinaryRehydrateHitBytes = 432;
#endif
    // Includes the conditional refresh run, validator metadata, suspended write frames, and fake inner-tier allocations up to the blocked write.
    private const long MissBytes = 4528;
    private static readonly CacheKey Key = new("k");
    private static readonly TimeSpan Lifetime = TimeSpan.FromHours(1);
    private static readonly Task<GeneratorResult<string>> Generated = Task.FromResult(default(GeneratorContext<string>).Modified("v", "tag"));
    private static readonly Task<GeneratorResult<string>> GeneratedWithoutValidators = Task.FromResult(default(GeneratorContext<string>).Modified("v"));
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
            .AddCaching(b => b.AddMemory(o => o.TrackStatistics = false), o => o.KeyNamespace = "alloc")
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
    public Task A_miss_stays_within_its_pinned_bytes() => AssertMissAllocationsAsync(0);

    [Fact]
    public Task A_write_without_validators_allocates_what_it_did() =>
        AssertMissAllocationsAsync(1);

    [Fact]
    public async Task An_ordinary_hit_before_the_rehydrate_threshold_stays_within_its_pinned_bytes()
    {
        var clock = new ManualTimeProvider();
        using var services = new ServiceCollection().AddSingleton<TimeProvider>(clock)
            .AddCaching(b => b.AddMemory(o => o.TrackStatistics = false), o => o.KeyNamespace = "alloc")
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

    private static async Task AssertMissAllocationsAsync(int withoutValidators)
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
                var miss = ((ICache)node.Cache).GetOrAddAsync<string, int>(key, withoutValidators, static (plain, _, _) => plain == 0 ? Generated : GeneratedWithoutValidators, policy, token);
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

    private static async Task AssertHitAllocationsAsync(bool rehydrate)
    {
        var clock = new ManualTimeProvider();
        using var services = new ServiceCollection().AddSingleton<TimeProvider>(clock)
            .AddCaching(b => b.AddMemory(o => o.TrackStatistics = false), o => o.KeyNamespace = "alloc")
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

[Collection(RedisAllocationCollection.Name)]
[Trait("Category", "Integration")]
public sealed class ConditionalRefreshRedisAllocationTests(RedisContainerFixture fixture)
{
    // Measured from the completed generator result to the suspended Redis write.
    private const long UnvalidatedRedisMissBytes = 320;
    private static readonly Task<GeneratorResult<string>> Generated =
        Task.FromResult(default(GeneratorContext<string>).Modified("v"));

    [Fact]
    public async Task An_anchored_send_does_not_decode_the_ETag()
    {
        await using var rig = new FrameWriteRig(fixture);
        var node = await rig.NodeAsync();
        var tag = new string('é', 512);
        CacheKey key = $"alloc-frame:{Guid.NewGuid():N}";
        await node.Layered.GetOrAddAsync<string, string>(
            key,
            tag,
            static (etag, context, _) => Task.FromResult(context.Modified("v", etag)),
            new CachePolicy { DistributedExpiration = TimeSpan.FromMinutes(1) },
            TestContext.Current.CancellationToken);
        var raw = (await rig.ReadRawAsync(key.Name)).Bytes;
        EntryFrame.TryRead(raw, out var frame).Should().BeTrue();
        frame.ETag.Should().Be(tag);
        RedisValue stored = raw;
        var life = TimeSpan.FromMinutes(1);

        RedisCache.SendFormFor(stored, life, new RedisCache.SendGate(true, true));
        RedisCache.SendFormFor(stored, life, new RedisCache.SendGate(false, true));
        var before = GC.GetAllocatedBytesForCurrentThread();
        var (openBytes, openTtl) = RedisCache.SendFormFor(stored, life, new RedisCache.SendGate(true, true));
        var (closedBytes, closedTtl) = RedisCache.SendFormFor(stored, life, new RedisCache.SendGate(false, true));
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        openBytes.Should().Be(stored);
        openTtl.Should().Be(life);
        ((byte[])closedBytes!).Should().Equal(((IByteCodecCache)node.Redis).Encode("v", null).ToArray());
        closedTtl.Should().Be(life);
        allocated.Should().Be(0);
    }

    [Fact]
    public async Task A_Redis_write_without_validators_stays_within_its_pinned_bytes()
    {
        Assert.SkipWhen(Environment.GetEnvironmentVariable("CORECLR_ENABLE_PROFILING") == "1", "The allocation budget excludes profiler overhead.");
        await using var rig = new FrameWriteRig(fixture);
        var node = await rig.NodeAsync();
        var cache = node.Layered;
        var token = TestContext.Current.CancellationToken;
        var policy = new CachePolicy();
        var fewest = long.MaxValue;
        var prefix = Guid.NewGuid().ToString("N");

        for (var round = 0; round < 64; round++)
        {
            CacheKey key = $"alloc-plain:{prefix}:{round:D2}";
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var measurement = new TaskCompletionSource<(long Bytes, bool SameThread)>(TaskCreationOptions.RunContinuationsAsynchronously);
            long before = 0;
            var thread = 0;
            void Start()
            {
                thread = Environment.CurrentManagedThreadId;
                before = GC.GetAllocatedBytesForCurrentThread();
            }
            rig.Pipelines.BeforeWrite = () =>
            {
                measurement.SetResult((GC.GetAllocatedBytesForCurrentThread() - before, thread == Environment.CurrentManagedThreadId));
                return release.Task;
            };
            var miss = cache.GetOrAddAsync<string, Action>(
                key,
                Start,
                static (measure, _, _) =>
                {
                    measure();
                    return Generated;
                },
                policy,
                token).AsTask();
            try
            {
                var first = await Task.WhenAny(measurement.Task, miss).WaitAsync(token);
                first.Should().BeSameAs(measurement.Task, "the Redis write reached its suspension point");
                miss.IsCompleted.Should().BeFalse();
                var (bytes, sameThread) = await measurement.Task;
                sameThread.Should().BeTrue("the generation result reaches the Redis write without suspending");
                fewest = Math.Min(fewest, bytes);
            }
            finally
            {
                release.SetResult();
                (await miss).Should().Be("v");
            }
        }

        (await rig.ReadRawAsync($"alloc-plain:{prefix}:00")).Bytes.Should().Equal(((IByteCodecCache)node.Redis).Encode("v", null).ToArray());
        fewest.Should().BeLessThanOrEqualTo(UnvalidatedRedisMissBytes);
    }
}
