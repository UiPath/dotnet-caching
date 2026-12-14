using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

internal sealed class CacheMemoryMonitor : IDisposable
{
    private const string NameTag = "name";
    private const string ProviderTag = "provider";
    private const string SizeSuffix = ".CurrentEstimatedSize";
    private const string HitsSuffix = ".TotalHits";
    private const string MissesSuffix = ".TotalMisses";

    private static readonly TimeSpan StatisticsReuseWindow = TimeSpan.FromSeconds(1);

    private readonly string _name;
    private readonly string _sizeName;
    private readonly string _hitsName;
    private readonly string _missesName;
    private readonly TelemetryTags<string> _tags;
    private readonly Func<MemoryCacheStatistics?> _readStatistics;
    private readonly ICachingTelemetryProvider _telemetryProvider;
    private readonly TimeProvider _clock;
    private readonly PeriodicTimer? _timer;
    private readonly CancellationTokenSource? _cancellationTokenSource;
    private readonly List<IDisposable> _registrations = [];
    private readonly Lock _statisticsLock = new();
    private MemoryCacheStatistics? _cachedStatistics;
    private long _cachedAt;
    private long _lastHits;
    private long _lastMisses;
    private long _highHits;
    private long _highMisses;
    private int _disposeState;

    public CacheMemoryMonitor(string name,
        string provider,
        TimeSpan statisticsFlushInterval,
        MemoryCache memoryCache,
        ICachingTelemetryProvider telemetryProvider,
        TimeProvider clock)
        : this(name, provider, statisticsFlushInterval, memoryCache.GetCurrentStatistics, telemetryProvider, clock)
    {
    }

    internal CacheMemoryMonitor(string name,
        string provider,
        TimeSpan statisticsFlushInterval,
        Func<MemoryCacheStatistics?> readStatistics,
        ICachingTelemetryProvider telemetryProvider,
        TimeProvider clock)
    {
        _name = name;
        _sizeName = name + SizeSuffix;
        _hitsName = name + HitsSuffix;
        _missesName = name + MissesSuffix;
        _tags = [new(NameTag, name), new(ProviderTag, provider)];
        _readStatistics = readStatistics;
        _telemetryProvider = telemetryProvider;
        _clock = clock;

        if (ObservableTelemetry.TryGet(telemetryProvider, out var observable))
        {
            try
            {
                _registrations.Add(observable.RegisterObservableGauge(_name, () => Read()?.CurrentEntryCount, _tags));
                _registrations.Add(observable.RegisterObservableGauge(_sizeName, () => Read()?.CurrentEstimatedSize, _tags));
                _registrations.Add(observable.RegisterObservableCounter(_hitsName, () => ReadHits(), _tags));
                _registrations.Add(observable.RegisterObservableCounter(_missesName, () => ReadMisses(), _tags));
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                DisposeAll(_registrations);
                throw;
            }

            MonitorTask = Task.CompletedTask;
            return;
        }

        _timer = new PeriodicTimer(statisticsFlushInterval, clock);
        _cancellationTokenSource = new CancellationTokenSource();
        MonitorTask = Task.Run(StartMonitor, _cancellationTokenSource.Token);
        MonitorTask.Forget();
    }

    internal Task MonitorTask { get; }

    private bool Disposed => Volatile.Read(ref _disposeState) != 0;

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposeState, 1) != 0)
        {
            return;
        }

        DisposeAll(_registrations);
        _cancellationTokenSource?.Cancel();
        _cancellationTokenSource?.Dispose();
        _timer?.Dispose();
    }

    // The totals are monotonic: a lower one is a temporary dip while a thread's counts are folded in, so it counts as no change.
    private static long Delta(long total, long baseline) => total < baseline ? 0 : total - baseline;

    private static void DisposeAll(List<IDisposable> registrations)
    {
        foreach (var registration in registrations)
        {
            try
            {
                registration.Dispose();
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // The remaining registrations are still disposed.
            }
        }
    }

    private long? ReadHits()
    {
        var statistics = Read();
        if (statistics is null)
        {
            return null;
        }

        lock (_statisticsLock)
        {
            _highHits = Math.Max(_highHits, statistics.TotalHits);
            return _highHits;
        }
    }

    private long? ReadMisses()
    {
        var statistics = Read();
        if (statistics is null)
        {
            return null;
        }

        lock (_statisticsLock)
        {
            _highMisses = Math.Max(_highMisses, statistics.TotalMisses);
            return _highMisses;
        }
    }

    private MemoryCacheStatistics? Read()
    {
        if (Disposed)
        {
            return null;
        }
        lock (_statisticsLock)
        {
            var now = _clock.GetTimestamp();
            if (_cachedStatistics is null || _clock.GetElapsedTime(_cachedAt, now) >= StatisticsReuseWindow)
            {
                _cachedStatistics = _readStatistics();
                _cachedAt = now;
            }
            return _cachedStatistics;
        }
    }

    private async Task StartMonitor()
    {
        // Disposing the timer in Dispose is what ends this loop, without an OperationCanceledException.
        while (!Disposed && await _timer!.WaitForNextTickAsync(CancellationToken.None))
        {
            var currentStats = _readStatistics();
            if (currentStats == null)
            {
                continue;
            }

            // The statistics are values, not tags: as tags every flush starts a new metric series.
            Track(_name, currentStats.CurrentEntryCount);
            if (currentStats.CurrentEstimatedSize is { } size)
            {
                Track(_sizeName, size);
            }
            if (Track(_hitsName, Delta(currentStats.TotalHits, _lastHits)))
            {
                _lastHits = Math.Max(_lastHits, currentStats.TotalHits);
            }
            if (Track(_missesName, Delta(currentStats.TotalMisses, _lastMisses)))
            {
                _lastMisses = Math.Max(_lastMisses, currentStats.TotalMisses);
            }
        }
    }

    private bool Track(string metricName, double value)
    {
        try
        {
            _telemetryProvider.TrackMetric(metricName, value, _tags);
            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return false;
        }
    }
}
