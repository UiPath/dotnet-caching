using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Redis;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Redis;

/// <summary>An entry read makes its miss entry after the read is reported, so a custom factory that throws for it fails the read with its own exception and leaves no read unreported. The report comes from what Redis answered, whatever the miss entry says.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class EntryReadMissFactoryIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    private readonly string _app = $"mf{Guid.NewGuid():N}"[..10];
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly NoMissEntryFactory _factory = new();
    private readonly List<ServiceProvider> _nodes = [];

    public enum Read
    {
        /// <summary>One GET and PTTL, reported by the read itself.</summary>
        Plain,

        /// <summary>One GET under the client's clock, in a pooled state machine, reported by the read itself.</summary>
        PlainClientClock,

        /// <summary>The anchored read of a format with a window, reported by the read itself.</summary>
        Windowed,

        /// <summary>The anchored read under stale reads, whose report is left to its caller.</summary>
        WindowedWithStaleReads,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(Read.Plain)]
    [InlineData(Read.PlainClientClock)]
    [InlineData(Read.Windowed)]
    [InlineData(Read.WindowedWithStaleReads)]
    public async Task A_miss_whose_entry_the_factory_cannot_make_is_reported_once_and_fails_with_the_factory_s_exception(Read read)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Node(read, _factory);
        CacheKey key = $"missing:{Guid.NewGuid():N}";

        var reading = () => cache.GetCacheEntryAsync<string>(key, PolicyFor(read), Ct).AsTask();

        (await reading.Should().ThrowAsync<InvalidOperationException>()).WithMessage(NoMissEntryFactory.Message);
        _factory.MissesAsked.Should().Be(1);
        _telemetry.Metrics.Count(m => m.Name.Contains(".Misses.")).Should().Be(1, "the server answered, so the read is a miss whatever the factory does next");
        _telemetry.Metrics.Should().NotContain(m => m.Name.Contains(".Hits."));
    }

    [Theory]
    [InlineData(Read.Plain)]
    [InlineData(Read.PlainClientClock)]
    [InlineData(Read.Windowed)]
    [InlineData(Read.WindowedWithStaleReads)]
    public async Task A_hit_asks_the_factory_for_no_miss_entry(Read read)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Node(read, _factory);
        CacheKey key = $"held:{Guid.NewGuid():N}";
        var policy = PolicyFor(read);
        (await cache.SetAsync(key, "v", TimeSpan.FromMinutes(2), policy, Ct)).Should().BeTrue();

        var entry = await cache.GetCacheEntryAsync<string>(key, policy, Ct);

        entry.Value.Should().Be("v");
        _factory.MissesAsked.Should().Be(0);
    }

    [Theory]
    [InlineData(Read.Plain)]
    [InlineData(Read.PlainClientClock)]
    [InlineData(Read.Windowed)]
    [InlineData(Read.WindowedWithStaleReads)]
    public async Task A_miss_is_reported_as_a_miss_whatever_the_factory_s_miss_entry_says(Read read)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var cache = Node(read, new FoundMissEntryFactory());
        CacheKey key = $"missing:{Guid.NewGuid():N}";

        var entry = await cache.GetCacheEntryAsync<string>(key, PolicyFor(read), Ct);

        entry.Found.Should().BeTrue("the caller gets the factory's miss entry as it is");
        _telemetry.Metrics.Count(m => m.Name.Contains(".Misses.")).Should().Be(1, "Redis held no entry, and the report comes from what Redis answered");
        _telemetry.Metrics.Should().NotContain(m => m.Name.Contains(".Hits."));
    }

    public void Dispose()
    {
        foreach (var node in _nodes)
        {
            node.Dispose();
        }

        GC.SuppressFinalize(this);
    }

    private static CachePolicy? PolicyFor(Read read) => read is Read.Plain or Read.PlainClientClock
        ? null
        : new CachePolicy
        {
            FailSafeEnabled = true,
            FailSafeDistributedEnabled = true,
            FailSafeDistributedMaxStaleAge = TimeSpan.FromMinutes(1),
            DistributedExpiration = TimeSpan.FromMinutes(2),
            FailSafeAllowStaleReads = read == Read.WindowedWithStaleReads,
        };

    private ICache Node(Read read, ICacheEntryFactory factory)
    {
        var node = new ServiceCollection()
            .AddSingleton<TimeProvider>(new ManualTimeProvider(DateTimeOffset.UnixEpoch))
            .AddSingleton<ICachingTelemetryProvider>(_telemetry)
            .AddLogging()
            .AddCaching(
                b =>
                {
                    b.AddRedisConnection(o => o.ConnectionString = fixture.ConnectionString);
                    b.AddRedis(o =>
                    {
                        o.ReadScriptsEnabled = false;
                        o.EntryMetadataEnabled = true;
                        o.EntryFactory = factory;
                        if (read == Read.PlainClientClock)
                        {
                            // The one-GET read needs frames on every write.
                            o.FormatNegotiation.Mode = FormatNegotiationMode.Force;
                            o.FrameClock = FrameClock.Client;
                        }
                    });
                },
                o => o.KeyNamespace = _app)
            .BuildServiceProvider();
        _nodes.Add(node);
        return node.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.Redis);
    }
}
