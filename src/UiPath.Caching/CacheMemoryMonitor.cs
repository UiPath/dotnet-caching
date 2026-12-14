using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

internal sealed class CacheMemoryMonitor : IDisposable
{
    private const string NameTag = "name";
    private const string CurrentEstimatedSizeSuffix = ".CurrentEstimatedSize";
    private const string TotalHitsSuffix = ".TotalHits";
    private const string TotalMissesSuffix = ".TotalMisses";

    private readonly string _name;
    private readonly string _currentEstimatedSizeMetric;
    private readonly string _totalHitsMetric;
    private readonly string _totalMissesMetric;
    private readonly KeyValuePair<string, string>[] _tags;
    private readonly MemoryCache _memoryCache;
    private readonly ICachingTelemetryProvider _telemetryProvider;
    private readonly PeriodicTimer _timer;
    private readonly CancellationToken _cancelationToken;
    private readonly CancellationTokenSource _cancellationTokenSource = new();
    private bool _disposed;

    public CacheMemoryMonitor(string name,
        TimeSpan statisticsFlushInterval,
        MemoryCache memoryCache,
        ICachingTelemetryProvider telemetryProvider)
    {
        _name = name;
        _currentEstimatedSizeMetric = name + CurrentEstimatedSizeSuffix;
        _totalHitsMetric = name + TotalHitsSuffix;
        _totalMissesMetric = name + TotalMissesSuffix;
        _tags = [new(NameTag, name)];
        _memoryCache = memoryCache;
        _telemetryProvider = telemetryProvider;
        _timer = new PeriodicTimer(statisticsFlushInterval);
        _cancelationToken = _cancellationTokenSource.Token;
        MonitorTask = Task.Run(StartMonitor, _cancelationToken);
        MonitorTask.Forget();
    }

    internal Task MonitorTask { get; }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }
        _disposed = true;
        _cancellationTokenSource?.Cancel();
        _cancellationTokenSource?.Dispose();
        _timer.Dispose();
    }

    private async Task StartMonitor()
    {
        // Disposing the timer in Dispose is what ends this loop, without an OperationCanceledException.
        while (!(_disposed || _cancelationToken.IsCancellationRequested) && await _timer.WaitForNextTickAsync(CancellationToken.None))
        {
            var currentStats = _memoryCache.GetCurrentStatistics();
            if (currentStats == null)
            {
                continue;
            }

            // The statistics are values, not tags: as tags every flush starts a new metric series.
            _telemetryProvider.TrackMetric(_name, currentStats.CurrentEntryCount, _tags);
            _telemetryProvider.TrackMetric(_currentEstimatedSizeMetric, currentStats.CurrentEstimatedSize.GetValueOrDefault(), _tags);
            _telemetryProvider.TrackMetric(_totalHitsMetric, currentStats.TotalHits, _tags);
            _telemetryProvider.TrackMetric(_totalMissesMetric, currentStats.TotalMisses, _tags);
        }
    }
}
