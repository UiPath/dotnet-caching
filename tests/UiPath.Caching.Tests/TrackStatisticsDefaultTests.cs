using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

public class TrackStatisticsDefaultTests
{
    [Fact]
    public void Memory_options_do_not_track_statistics_by_default()
    {
        new InMemoryCacheOptions().TrackStatistics.Should().BeFalse();
        new InMemoryRedisCacheOptions().TrackStatistics.Should().BeFalse();
    }

    [Fact]
    public void Queue_options_do_not_track_statistics_by_default()
    {
        new InMemoryQueueCacheOptions().TrackStatistics.Should().BeFalse();
        new InMemoryRedisQueueCacheOptions().TrackStatistics.Should().BeFalse();
    }

    [Fact]
    public void Default_options_start_no_monitor_and_keep_no_statistics()
    {
        var options = new InMemoryCacheOptions();
        var cache = new MemoryCacheFactory(new ManualTimeProvider(DateTimeOffset.UnixEpoch), NullLoggerFactory.Instance).Get(options);
        var telemetry = Substitute.For<ICachingTelemetryProvider>();

        var monitor = cache.Monitor(options, telemetry, "test", "test", new ManualTimeProvider(DateTimeOffset.UnixEpoch));

        monitor.Should().NotBeOfType<CacheMemoryMonitor>();
        ((MemoryCache)cache).GetCurrentStatistics().Should().BeNull();
    }

    [Fact]
    public void An_enabled_cache_observes_its_statistics_named_for_its_type_and_tagged_with_its_cache_name()
    {
        var observable = Substitute.For<ICachingTelemetryProvider, IObservableTelemetryProvider>();
        var instruments = (IObservableTelemetryProvider)observable;
        var options = new InMemoryCacheOptions { TrackStatistics = true };

        using var cache = InMemoryMultilayer.Cache(options, telemetry: observable);

        TelemetryTags<string> tags = [new("name", nameof(MultilayerCache)), new("provider", KnownCacheProviderNames.InMemory)];
        instruments.Received(1).RegisterObservableGauge(nameof(MultilayerCache), Arg.Any<Func<double?>>(), tags);
        instruments.Received(1).RegisterObservableCounter($"{nameof(MultilayerCache)}.TotalHits", Arg.Any<Func<long?>>(), tags);
    }
}
