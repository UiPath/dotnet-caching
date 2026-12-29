using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Serialization;
using UiPath.Caching.Tests.Fakes;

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

    // A framed read is measured against the unframed read of the same value. The counter is process-wide, so background work can add bytes to a round.
    // The rounds of the two reads alternate, so a burst of background work falls on both, and the fewest of 15 rounds drops what falls on one.
    // A copy of the value costs 208 B or more, which is far above the allowance, so the bound still fails on a copy.
    private const int FramedRounds = 15;
    private const long NoiseBytes = 32;

    private const string RedisTestsOff = "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.";
#if DEBUG
    private const string MeasuredInRelease = "Allocation pins are measured in Release.";
#endif
    private const string ProfilerVariable = "CORECLR_ENABLE_PROFILING";
    private const string ProfilerAttached = "A profiler is attached, so the allocation count is not the library's alone.";
    private const string FastFormat = "fast";
    private const int FastFormatId = 0x10;
    private const string Unframed = "unframed";
    private const string DeadlineFrame = "deadline frame";
    private static readonly TimeSpan Ttl = TimeSpan.FromMinutes(2);

    // Long enough that a copy of the value stands out from the background allocations of the process-wide measurement.
    private static readonly string LongValue = new('v', 200);
    private static readonly CachePolicy Fast = new() { Serializer = new SerializerPolicy { Write = FastFormat, Read = [CacheValueFormats.JsonName, FastFormat] } };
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
        SkipUnlessAllocationsAreMeasured();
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
        SkipUnlessAllocationsAreMeasured();
        var fewest = await PerSuspendingEntryHitAsync(Node(), null);

        output.WriteLine($"{RuntimeTfm()}: suspending plain entry hit {fewest} B");
        fewest.Should().BeLessThanOrEqualTo(PlainEntryHitBytes);
    }

    [Fact]
    public async Task A_suspending_windowed_entry_hit_without_stale_reads_allocates_its_pinned_bytes()
    {
        SkipUnlessAllocationsAreMeasured();
        var fewest = await PerSuspendingEntryHitAsync(Node(), Windowed);

        output.WriteLine($"{RuntimeTfm()}: suspending windowed entry hit {fewest} B");
        fewest.Should().BeLessThanOrEqualTo(WindowedEntryHitBytes);
    }

    [Fact]
    public async Task A_framed_JSON_read_allocates_no_more_than_the_unframed_read()
    {
        SkipUnlessAllocationsAreMeasured();
        var inner = System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(LongValue);
        var unframedHits = await StoreAsync(Node(), null, inner, Unframed);
        var framedHits = await StoreAsync(Node(FrameClock.Client), null, inner, DeadlineFrame);

        var (unframed, framed) = await TotalPerHitAsync(unframedHits, framedHits);
        var head = HeadInReply(inner.Length);

        output.WriteLine($"{RuntimeTfm()}: unframed JSON hit {unframed} B, framed JSON hit {framed} B, deadline head in the reply {head} B");
        framed.Should().BeLessThanOrEqualTo(unframed + head + NoiseBytes, $"the unframed read allocated {unframed} B and the framed one {framed} B");
    }

    [Fact]
    public async Task A_framed_read_through_a_registered_value_serializer_does_not_copy_the_value()
    {
        SkipUnlessAllocationsAreMeasured();
        var inner = Headered(FastFormatId, System.Text.Encoding.UTF8.GetBytes(LongValue));
        var unframedHits = await StoreAsync(Node(valueSerializer: new PassthroughValueSerializer(FastFormatId)), Fast, inner, Unframed);
        var framedHits = await StoreAsync(Node(FrameClock.Client, new PassthroughValueSerializer(FastFormatId)), Fast, inner, DeadlineFrame);

        var (unframed, framed) = await TotalPerHitAsync(unframedHits, framedHits);
        var head = HeadInReply(inner.Length);

        output.WriteLine($"{RuntimeTfm()}: unframed headered hit {unframed} B, framed headered hit {framed} B, deadline head in the reply {head} B");
        framed.Should().BeLessThanOrEqualTo(unframed + head + NoiseBytes, $"the unframed read allocated {unframed} B and the framed one {framed} B");
    }

    [Fact]
    public async Task A_framed_read_through_the_JSON_serializer_does_not_copy_the_value()
    {
        SkipUnlessAllocationsAreMeasured();
        var inner = Headered(CacheValueFormats.Json, System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(LongValue));
        var unframedHits = await StoreAsync(Node(valueSerializer: new JsonCacheValueSerializer(null)), Fast, inner, Unframed);
        var framedHits = await StoreAsync(Node(FrameClock.Client, new JsonCacheValueSerializer(null)), Fast, inner, DeadlineFrame);

        var (unframed, framed) = await TotalPerHitAsync(unframedHits, framedHits);
        var head = HeadInReply(inner.Length);

        output.WriteLine($"{RuntimeTfm()}: unframed headered JSON hit {unframed} B, framed headered JSON hit {framed} B, deadline head in the reply {head} B");
        framed.Should().BeLessThanOrEqualTo(unframed + head + NoiseBytes, $"the unframed read allocated {unframed} B and the framed one {framed} B");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_framed_read_through_a_custom_proxy_that_reads_memory_does_not_copy_the_value(bool valueSerializer)
    {
        SkipUnlessAllocationsAreMeasured();
        var inner = System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(LongValue);
        var unframedHits = await StoreAsync(Node(proxy: new SpanJsonProxy(), valueSerializer: Registered()), null, inner, Unframed);
        var framedHits = await StoreAsync(Node(FrameClock.Client, proxy: new SpanJsonProxy(), valueSerializer: Registered()), null, inner, DeadlineFrame);

        var (unframed, framed) = await TotalPerHitAsync(unframedHits, framedHits);
        var head = HeadInReply(inner.Length);

        output.WriteLine($"{RuntimeTfm()}: unframed custom hit {unframed} B, framed custom hit {framed} B, deadline head in the reply {head} B");
        framed.Should().BeLessThanOrEqualTo(unframed + head + NoiseBytes, $"the unframed read allocated {unframed} B and the framed one {framed} B");

        PassthroughValueSerializer? Registered() => valueSerializer ? new PassthroughValueSerializer(FastFormatId) : null;
    }

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }

        GC.SuppressFinalize(this);
    }

    /// <summary>What the deadline head adds to the reply's array: its 11 bytes, rounded up to the 8-byte object alignment. A copy of the inner bytes would add their whole array.</summary>
    private static long HeadInReply(int innerLength) => Aligned(innerLength + EntryFrame.DeadlineHeadLength) - Aligned(innerLength);

    private static long Aligned(int length) => (length + 7L) & ~7L;

    private static string RuntimeTfm() => Environment.Version.Major.ToString(System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>A value as a registered serializer stores it: the header of its format, then the body.</summary>
    private static byte[] Headered(int formatId, byte[] body)
    {
        var bytes = new byte[ValueHeader.Length(formatId) + body.Length];
        body.CopyTo(bytes.AsSpan(ValueHeader.Write(bytes, formatId)));
        return bytes;
    }

    /// <summary>How Redis holds a value: with no frame, in a deadline frame that adds only its head, or in neither way.</summary>
    private static string StoredAs(byte[]? stored, byte[] inner)
    {
        if (stored is null)
        {
            return "missing";
        }

        if (stored.AsSpan().SequenceEqual(inner))
        {
            return Unframed;
        }

        // The first three bytes are the frame header, the version and the flags, which must carry the deadline flag.
        var framed = stored[0] == EntryFrame.Header
            && EntryFrame.LooksDeadline(stored)
            && stored.Length == EntryFrame.DeadlineHeadLength + inner.Length
            && stored.AsSpan(EntryFrame.DeadlineHeadLength).SequenceEqual(inner);
        return framed ? DeadlineFrame : "another form";
    }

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

    /// <summary>The fewest bytes per hit of <see cref="LongValue"/> on each node over the rounds after the first, counted process-wide so the decode on the reply's thread is in it.</summary>
    private static async Task<(long Unframed, long Framed)> TotalPerHitAsync(Hits unframed, Hits framed)
    {
        for (var i = 0; i < PerRound; i++)
        {
            (await unframed.Cache.GetAsync<string>(unframed.Keys[i], unframed.Policy, Ct)).Should().Be(LongValue);
            (await framed.Cache.GetAsync<string>(framed.Keys[i], framed.Policy, Ct)).Should().Be(LongValue);
        }

        // The rounds alternate and the minimum of each node filters allocations from Redis client background work.
        var fewestUnframed = long.MaxValue;
        var fewestFramed = long.MaxValue;
        for (var round = 1; round <= FramedRounds; round++)
        {
            fewestUnframed = Math.Min(fewestUnframed, await PerHitInRoundAsync(unframed, round));
            fewestFramed = Math.Min(fewestFramed, await PerHitInRoundAsync(framed, round));
        }

        return (fewestUnframed, fewestFramed);
    }

    private static async Task<long> PerHitInRoundAsync(Hits hits, int round)
    {
        var before = GC.GetTotalAllocatedBytes(precise: true);
        for (var i = 0; i < PerRound; i++)
        {
            await hits.Cache.GetAsync<string>(hits.Keys[(round * PerRound) + i], hits.Policy, Ct).ConfigureAwait(false);
        }

        return (GC.GetTotalAllocatedBytes(precise: true) - before) / PerRound;
    }

    private void SkipUnlessAllocationsAreMeasured()
    {
        Assert.SkipUnless(fixture.Enabled, RedisTestsOff);
#if DEBUG
        Assert.Skip(MeasuredInRelease);
#endif
        Assert.SkipWhen(Environment.GetEnvironmentVariable(ProfilerVariable) == "1", ProfilerAttached);
    }

    /// <summary>Stores <see cref="LongValue"/> under one key per hit and proves how Redis holds every one of them, so a framed read is measured on frames only.</summary>
    private async Task<Hits> StoreAsync(ICache cache, CachePolicy? policy, byte[] inner, string storedAs)
    {
        var run = Guid.NewGuid().ToString("N");
        var keys = Enumerable.Range(0, (FramedRounds + 1) * PerRound).Select(i => (CacheKey)$"alloc:{run}:{i}").ToArray();

        // No store is measured, so the stores of a round are sent together.
        foreach (var round in keys.Chunk(PerRound))
        {
            (await Task.WhenAll(round.Select(key => cache.SetAsync(key, LongValue, Ttl, policy, Ct).AsTask()))).Should().OnlyContain(done => done);
        }

        var stored = await RawValuesAsync($"*alloc:{run}:*");
        stored.Should().HaveCount(keys.Length);
        stored.Select(value => StoredAs(value, inner)).Distinct().Should().Equal([storedAs], "every value of this node is stored {0}", storedAs);
        return new Hits(cache, policy, keys);
    }

    /// <summary>The raw values of the keys that match, read on a connection that is closed before a measurement starts.</summary>
    private async Task<byte[]?[]> RawValuesAsync(string pattern)
    {
        await using var raw = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var db = raw.GetDatabase();
        var values = await Task.WhenAll(RedisTestKeys.Keys(raw, pattern).Select(key => db.StringGetAsync(key)));
        return [.. values.Select(value => (byte[]?)value)];
    }

    private ICache Node(FrameClock frameClock = FrameClock.Server, ICacheValueSerializer? valueSerializer = null, ISerializerProxy<byte[]>? proxy = null)
    {
        var services = new ServiceCollection();
        if (proxy is not null)
        {
            services.AddSingleton(proxy);
        }

        var node = services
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
                    if (valueSerializer is not null)
                    {
                        b.AddValueSerializer(FastFormat, valueSerializer.FormatIds, _ => valueSerializer);
                    }
                },
                o => o.KeyNamespace = _app)
            .BuildServiceProvider();
        _nodes.Add(node);
        return node.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
    }

    /// <summary>The keys of one node, each holding <see cref="LongValue"/>, with the policy that reads them.</summary>
    private sealed record Hits(ICache Cache, CachePolicy? Policy, CacheKey[] Keys);

    /// <summary>An application's own JSON proxy, marked so that a registered value serializer does not change how its values are read.</summary>
    private sealed class SpanJsonProxy : IMemorySerializerProxy, IHeaderFreeSerializerProxy
    {
        public byte[]? Serialize(object? value) => System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(value);

        public ReadOnlyMemory<byte> SerializeToMemory<T>(T? value) => Serialize(value);

        public T? Deserialize<T>(byte[]? value) => DeserializeFromMemory<T>(value);

        public T? DeserializeFromMemory<T>(ReadOnlyMemory<byte> value) => System.Text.Json.JsonSerializer.Deserialize<T>(value.Span);

        public bool TryDeserialize<T>(string? value, out T? result) => throw new NotSupportedException();

        public bool TryDeserialize<T>(object? value, out T? result) => throw new NotSupportedException();
    }
}
