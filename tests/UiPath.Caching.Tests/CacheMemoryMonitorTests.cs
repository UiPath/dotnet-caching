using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Internal;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests;
public class CacheMemoryMonitorTests : IAsyncLifetime
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();
    private readonly ManualTimeProvider _clock = new();

    private ICachingTelemetryProvider _telemetryProvider = default!;
    private string _statsMetricName = default!;
    private TimeSpan _statisticsFlushInterval = default!;
    private MemoryCache _memoryCache = default!;
    private CacheMemoryMonitor? _sut;
    private CacheMemoryMonitor Sut => _sut ??= new CacheMemoryMonitor(_statsMetricName, _statisticsFlushInterval, _memoryCache, _telemetryProvider, _clock);

    [Fact]
    public async Task Works_as_expected()
    {
        _memoryCache.Set(_fixture.Create<string>(), _fixture.Create<object>());
        var flushed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _telemetryProvider.When(p => p.TrackMetric(_statsMetricName, Arg.Any<double>(), Arg.Any<TelemetryTags<string>>())).Do(_ => flushed.TrySetResult());
        var monitor = Sut.MonitorTask;
        await _clock.WhenTimersCreatedAsync(0);

        _clock.Advance(_statisticsFlushInterval.Multiply(5));
        await flushed.Task.WaitAsync(Bound, TestContext.Current.CancellationToken);
        monitor.IsCompleted.Should().BeFalse();
        Sut.Dispose();
        await monitor.WaitAsync(Bound, TestContext.Current.CancellationToken);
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
        GC.SuppressFinalize(this);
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
