using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Redis;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Redis;

/// <summary>A write under the client clock completes its frame in the buffer the value was serialized into, so it costs what the unframed write costs plus the head and the frame spec the call carries, whatever the size of the value.</summary>
[Collection(RedisAllocationCollection.Name)]
[Trait("Category", "Integration")]
public sealed class EntryFrameWriteAllocationTests(RedisContainerFixture fixture, ITestOutputHelper output) : IDisposable
{
    private const int Rounds = 7;

    // The bound of a value below a megabyte is tight and its rounds are fast, so it takes the fewest bytes of twice as many rounds.
    private const int SmallRounds = 15;
    private const int Small = 100;
    private const int Medium = 10 * 1024;
    private const int Large = 1024 * 1024;

    // What the frame spec adds to the state machines of one call, the same for every value size. Measured by this test in Release against Redis 7.4,
    // as the client-clock cost less the server-clock cost and the head. net10.0 and net11.0: SetAsync 56 B, TryAddAsync 112 B, a GetOrAddAsync miss 144 B.
    private const long SetSpecBytes = 56;
    private const long AddSpecBytes = 112;
    private const long MissSpecBytes = 144;

    // The deadline head in the value's own array, rounded up to the 8-byte object alignment. A rented array takes it for nothing.
    private const long HeadBytes = 16;

    // The counter is process-wide, so background work adds a few bytes to a bound. The count is the fewest bytes per call over the rounds,
    // so this allowance is spent only when every round holds background work. A copy still fails the bound: the copy of the smallest value
    // is an array of 144 B, where the bound grants 48 B for the head and the noise together.
    private const long NoiseBytes = 32;

    // A megabyte takes long to send, so more background work falls into its count. A copy of it would cost a megabyte.
    private const long LargeNoiseBytes = 1024;
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(2);

    private readonly string _app = $"wa{Guid.NewGuid():N}"[..10];
    private readonly List<ServiceProvider> _nodes = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(Small)]
    [InlineData(Medium)]
    [InlineData(Large)]
    public async Task A_framed_SetAsync_allocates_no_more_than_the_unframed_one(int length)
    {
        SkipUnlessMeasurable();
        var value = new string('v', length);

        var unframed = await PerSetAsync(Node(FrameClock.Server), value);
        var framed = await PerSetAsync(Node(FrameClock.Client), value);

        output.WriteLine($"{RuntimeTfm()}: SetAsync of {length} B, server clock {unframed} B, client clock {framed} B");
        framed.Should().BeLessThanOrEqualTo(unframed + SetSpecBytes + HeadBytes + NoiseFor(length), $"the unframed write of {length} B allocated {unframed} B and the framed one {framed} B");
    }

    [Theory]
    [InlineData(Small)]
    [InlineData(Large)]
    public async Task A_framed_TryAddAsync_allocates_no_more_than_the_unframed_one(int length)
    {
        SkipUnlessMeasurable();
        var value = new string('v', length);

        var unframed = await PerAddAsync(Node(FrameClock.Server), value);
        var framed = await PerAddAsync(Node(FrameClock.Client), value);

        output.WriteLine($"{RuntimeTfm()}: TryAddAsync of {length} B, server clock {unframed} B, client clock {framed} B");
        framed.Should().BeLessThanOrEqualTo(unframed + AddSpecBytes + HeadBytes + NoiseFor(length), $"the unframed add of {length} B allocated {unframed} B and the framed one {framed} B");
    }

    [Theory]
    [InlineData(Small)]
    [InlineData(Large)]
    public async Task A_framed_GetOrAddAsync_miss_allocates_no_more_than_the_unframed_one(int length)
    {
        SkipUnlessMeasurable();
        var value = new string('v', length);

        var unframed = await PerMissAsync(Node(FrameClock.Server), value);
        var framed = await PerMissAsync(Node(FrameClock.Client), value);

        output.WriteLine($"{RuntimeTfm()}: GetOrAddAsync miss of {length} B, server clock {unframed} B, client clock {framed} B");
        framed.Should().BeLessThanOrEqualTo(unframed + MissSpecBytes + HeadBytes + NoiseFor(length), $"the unframed miss of {length} B allocated {unframed} B and the framed one {framed} B");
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

    private static long NoiseFor(int length) => length >= Large ? LargeNoiseBytes : NoiseBytes;

    /// <summary>A megabyte per call is slow to send, so its rounds are shorter.</summary>
    private static int PerRound(string value) => value.Length >= Large ? 30 : 200;

    /// <summary>The rounds counted, after one that warms up.</summary>
    private static int RoundsFor(string value) => value.Length >= Large ? Rounds : SmallRounds;

    private static Task<long> PerSetAsync(ICache cache, string value)
    {
        CacheKey key = $"alloc:{Guid.NewGuid():N}";
        return FewestPerCallAsync(PerRound(value), RoundsFor(value), _ => cache.SetAsync(key, value, Ttl, Ct), null);
    }

    private static Task<long> PerAddAsync(ICache cache, string value)
    {
        var keys = Keys(value);
        return FewestPerCallAsync(PerRound(value), RoundsFor(value), i => cache.TryAddAsync(keys[i], value, Ttl, null, Ct), i => cache.RemoveAsync<string>(keys[i], Ct));
    }

    private static Task<long> PerMissAsync(ICache cache, string value)
    {
        var keys = Keys(value);
        var generated = Task.FromResult<string?>(value);
        Func<CancellationToken, Task<string?>> generator = _ => generated;
        return FewestPerCallAsync(PerRound(value), RoundsFor(value), i => cache.GetOrAddAsync(keys[i], generator, Ttl, null, Ct), i => cache.RemoveAsync<string>(keys[i], Ct));
    }

    private static CacheKey[] Keys(string value) =>
        [.. Enumerable.Range(0, (RoundsFor(value) + 1) * PerRound(value)).Select(i => (CacheKey)$"alloc:{Guid.NewGuid():N}:{i}")];

    /// <summary>The fewest bytes per call over the rounds after the first, counted process-wide so the work on the reply's thread is in it. <paramref name="after"/> runs outside the count.</summary>
    private static async Task<long> FewestPerCallAsync<TResult>(int perRound, int rounds, Func<int, ValueTask<TResult>> call, Func<int, ValueTask<bool>>? after)
    {
        // The minimum filters allocations from Redis client background work.
        var fewest = long.MaxValue;
        for (var round = 0; round <= rounds; round++)
        {
            var allocated = 0L;
            for (var i = 0; i < perRound; i++)
            {
                var index = (round * perRound) + i;
                var before = GC.GetTotalAllocatedBytes(precise: true);
                await call(index).ConfigureAwait(false);
                allocated += GC.GetTotalAllocatedBytes(precise: true) - before;
                if (after is not null)
                {
                    await after(index).ConfigureAwait(false);
                }
            }

            if (round > 0)
            {
                fewest = Math.Min(fewest, allocated / perRound);
            }
        }

        return fewest;
    }

    private void SkipUnlessMeasurable()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
#if DEBUG
        Assert.Skip("Allocation bounds are measured in Release.");
#endif
        Assert.SkipWhen(Environment.GetEnvironmentVariable("CORECLR_ENABLE_PROFILING") == "1", "A profiler is attached, so the allocation count is not the library's alone.");
    }

    private ICache Node(FrameClock frameClock)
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
                        o.FrameClock = frameClock;
                    });
                },
                o => o.KeyNamespace = _app)
            .BuildServiceProvider();
        _nodes.Add(node);
        return node.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
    }
}
