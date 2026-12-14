using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Internal;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests;
public class CacheMemoryMonitorTests : IAsyncLifetime
{
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();

    private ICachingTelemetryProvider _telemetryProvider = default!;
    private string _statsMetricName = default!;
    private TimeSpan _statisticsFlushInterval = default!;
    private MemoryCache _memoryCache = default!;
    private CacheMemoryMonitor? _sut;
    private CacheMemoryMonitor Sut => _sut ??= new CacheMemoryMonitor(_statsMetricName, _statisticsFlushInterval, _memoryCache, _telemetryProvider);

    [Fact]
    public async Task Works_as_expected()
    {
        _memoryCache.Set(_fixture.Create<string>(), _fixture.Create<object>());
        Func<Task> act = async () => await Sut.MonitorTask;
        await act.Should().NotCompleteWithinAsync(_statisticsFlushInterval.Multiply(5));
        Sut.Dispose();
        await act.Should().CompleteWithinAsync(_statisticsFlushInterval.Multiply(10));
    }

    [Fact]
    public async Task Tracks_the_statistics_as_values_with_the_name_as_the_only_tag()
    {
        _memoryCache.Set(_fixture.Create<string>(), _fixture.Create<object>());
        var flushed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _telemetryProvider.When(p => p.TrackMetric($"{_statsMetricName}.TotalMisses", Arg.Any<double>(), Arg.Any<TelemetryTags<string>>())).Do(_ => flushed.TrySetResult());
        _ = Sut.MonitorTask;

        await flushed.Task.WaitAsync(_statisticsFlushInterval.Multiply(50), TestContext.Current.CancellationToken);
        Sut.Dispose();

        TelemetryTags<string> nameOnly = [new("name", _statsMetricName)];
        _telemetryProvider.Received().TrackMetric(_statsMetricName, 1, nameOnly);
        _telemetryProvider.Received().TrackMetric($"{_statsMetricName}.CurrentEstimatedSize", Arg.Any<double>(), nameOnly);
        _telemetryProvider.Received().TrackMetric($"{_statsMetricName}.TotalHits", 0, nameOnly);
        _telemetryProvider.Received().TrackMetric($"{_statsMetricName}.TotalMisses", 0, nameOnly);
        _telemetryProvider.DidNotReceive().TrackMetric(Arg.Any<string>(), Arg.Any<double>(), Arg.Is<TelemetryTags<string>>(t => t.Count != 1));
    }

    [Fact]
    public void Dispose_is_idempotent()
    {
        var sut = Sut;
        sut.Dispose();

        Action act = () => sut.Dispose();

        act.Should().NotThrow("a second Dispose must short-circuit on the _disposed flag rather than re-disposing the inner CTS/timer");
    }

    public ValueTask DisposeAsync()
    {
        return ValueTask.CompletedTask;
    }

    public ValueTask InitializeAsync()
    {
        _telemetryProvider = Substitute.For<ICachingTelemetryProvider>();
        _statsMetricName = _fixture.Create<string>();
        _statisticsFlushInterval = TimeSpan.FromMilliseconds(100);
        _memoryCache = new MemoryCache(Options.Create(new MemoryCacheOptions
        {
            TrackStatistics = true,
            TrackLinkedCacheEntries = true,
            Clock = new SystemClock(),
        }));
        return ValueTask.CompletedTask;
    }
}
