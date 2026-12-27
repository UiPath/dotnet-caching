using AwesomeAssertions.Execution;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

/// <summary>A miss that wins its NX fill on a real Redis allocates no more than the plain write it replaced did.</summary>
[Collection(RedisAllocationCollection.Name)]
[Trait("Category", "Integration")]
public sealed class SafeFillRedisAllocationTests(RedisContainerFixture fixture, ITestOutputHelper output) : IDisposable
{
    private const int Rounds = 7;
    private const int PerRound = 200;
    // What the same miss allocated before fills were NX, measured by this test on the commit they branched from (d793b2d1): 6562 on net8.0, 6540 on net10.0, scripts off.
    private const long LayeredMissBytes = 6562;
    // Release, scripts off: 1416 B before the fix for the ordinary miss, and 888 B / 2456 B with pooled fail-safe awaits.
    // Allow 16 B per call for background allocations in the process-wide measurement.
    private const long RedisOnlyMissBytes = 1432;
    private const long RedisOnlyFailSafeHitBytes = 904;
    private const long RedisOnlyFailSafeResultHitBytes = 2472;
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(2);

    private readonly string _app = $"sa{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_winning_fill_on_the_inner_tier_allocates_no_more_than_a_write()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Node(KnownCacheProviderNames.Redis);
        var set = await PerCallAsync(key => cache.SetAsync(key, "v", Ttl, Ct).AsTask());
        var fill = await PerCallAsync(key => cache.TryFillAsync(key, "v", Ttl, Ct).AsTask());

        output.WriteLine($"inner tier: SetAsync {set} B, TryFillAsync {fill} B");
        fill.Should().BeLessThanOrEqualTo(set, $"a write allocated {set} B and a winning fill {fill} B");
    }

    [Fact]
    public async Task A_layered_miss_that_wins_its_fill_allocates_within_its_budget()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        // A profiler, such as code coverage, adds its own allocations to every call; the budget is a count without one.
        Assert.SkipWhen(Environment.GetEnvironmentVariable("CORECLR_ENABLE_PROFILING") == "1", "A profiler is attached, so the allocation count is not the library's alone.");
        var cache = Node(KnownCacheProviderNames.InMemoryRedis);
        var miss = await PerCallAsync(key => cache.GetOrAddAsync<string>(key, static _ => Task.FromResult<string?>("v"), Ttl, Ct).AsTask());

        output.WriteLine($"layered miss: {miss} B");
        miss.Should().BeLessThanOrEqualTo(LayeredMissBytes, $"a miss that generates and fills allocated {miss} B");
    }

    [Fact]
    public async Task The_ordinary_miss_allocates_what_it_did()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipWhen(Environment.GetEnvironmentVariable("CORECLR_ENABLE_PROFILING") == "1", "A profiler is attached, so the allocation count is not the library's alone.");
        var cache = Node(KnownCacheProviderNames.Redis, entryMetadata: true);
        var miss = await TotalPerCallAsync(key => cache.GetOrAddAsync<string>(key, static _ => Task.FromResult<string?>("v"), Ttl, null));
        output.WriteLine($"Redis-only miss: {miss} B");

        miss.Should().BeLessThanOrEqualTo(RedisOnlyMissBytes, $"an ordinary Redis-only miss allocated {miss} B");
    }

    [Fact]
    public async Task A_Redis_only_hit_under_fail_safe_allocates_within_its_budget()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipWhen(Environment.GetEnvironmentVariable("CORECLR_ENABLE_PROFILING") == "1", "A profiler is attached, so the allocation count is not the library's alone.");
        var cache = Node(KnownCacheProviderNames.Redis, entryMetadata: true);
        CacheKey key = "fail-safe-hit";
        var policy = FrameWriteRig.Windowed(distributed: Ttl);
        (await cache.SetAsync(key, "v", policy, Ct)).Should().BeTrue();

        static Task<string?> Fail(CancellationToken token) => throw new InvalidOperationException("ran on a hit");
        var hit = await TotalPerCallAsync(_ => cache.GetOrAddAsync(key, Fail, policy));
        var resultHit = await TotalPerCallAsync(_ => cache.GetOrAddResultAsync(key, Fail, policy));

        output.WriteLine($"Redis-only fail-safe hit: {hit} B, result hit: {resultHit} B");
        using var scope = new AssertionScope();
        hit.Should().BeLessThanOrEqualTo(RedisOnlyFailSafeHitBytes, $"a Redis-only fail-safe hit allocated {hit} B");
        resultHit.Should().BeLessThanOrEqualTo(RedisOnlyFailSafeResultHitBytes, $"a Redis-only fail-safe result hit allocated {resultHit} B");
    }

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }

        GC.SuppressFinalize(this);
    }

    private static async Task<long> PerCallAsync(Func<CacheKey, Task> call)
    {
        var keys = Enumerable.Range(0, (Rounds + 1) * PerRound).Select(i => (CacheKey)$"alloc:{Guid.NewGuid():N}:{i}").ToArray();
        for (var i = 0; i < PerRound; i++)
        {
            await call(keys[i]);
        }

        var fewest = long.MaxValue;
        for (var round = 1; round <= Rounds; round++)
        {
            var allocated = 0L;
            for (var i = 0; i < PerRound; i++)
            {
                var before = GC.GetAllocatedBytesForCurrentThread();
                var pending = call(keys[(round * PerRound) + i]);
                allocated += GC.GetAllocatedBytesForCurrentThread() - before;
                await pending;
            }

            fewest = Math.Min(fewest, allocated / PerRound);
        }

        return fewest;
    }

    private static async Task<long> TotalPerCallAsync<T>(Func<CacheKey, ValueTask<T>> call)
    {
        var keys = Enumerable.Range(0, (Rounds + 1) * PerRound).Select(i => (CacheKey)$"alloc:{Guid.NewGuid():N}:{i}").ToArray();
        for (var i = 0; i < PerRound; i++)
        {
            await call(keys[i]).ConfigureAwait(false);
        }

        // The minimum filters allocations from Redis client background work. Count continuations on other threads too.
        var fewest = long.MaxValue;
        for (var round = 1; round <= Rounds; round++)
        {
            var before = GC.GetTotalAllocatedBytes(precise: true);
            for (var i = 0; i < PerRound; i++)
            {
                await call(keys[(round * PerRound) + i]).ConfigureAwait(false);
            }

            fewest = Math.Min(fewest, (GC.GetTotalAllocatedBytes(precise: true) - before) / PerRound);
        }

        return fewest;
    }

    private ICache Node(string provider, bool? entryMetadata = null)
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
                        o.EntryMetadataEnabled = entryMetadata ?? o.EntryMetadataEnabled;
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
        return node.GetRequiredService<ICacheFactory>().CreateCache(provider);
    }
}
