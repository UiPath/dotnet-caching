using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

[ExcludeFromCodeCoverage]
public static class MemoryCacheExtensions
{
    extension(IMemoryCache cache)
    {
#pragma warning disable RCS1175, RCS1163 // Unused 'this' parameter. Unused parameter.
        public IDisposable Monitor(ICacheOptions cacheOptions, ICachingTelemetryProvider telemetryProvider, string name) =>
            cache.Monitor(cacheOptions, telemetryProvider, name, name, TimeProvider.System);

        internal IDisposable Monitor(ICacheOptions cacheOptions, ICachingTelemetryProvider telemetryProvider, string name, string provider, TimeProvider clock)
#pragma warning restore RCS1175 // Unused 'this' parameter.
        {
            if (cacheOptions is IMemoryCacheOptions memoryOptions && memoryOptions.TrackStatistics && cache is MemoryCache memCache)
            {
                return new CacheMemoryMonitor(name, provider, memoryOptions.StatisticsFlushInterval, memCache, telemetryProvider, clock);
            }
            return Disposable.Empty;
        }
    }
}
