using System.Collections.Concurrent;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

/// <summary>Counts the stale values plain reads returned, and reports them at most once per source and interval: a plain read has no cooldown to limit its events.</summary>
/// <remarks>Its own event, so <c>uipath.caching.fail_safe.served</c> keeps one event per fallback.</remarks>
internal sealed partial class StaleReadMeter(string cacheName, ICachingTelemetryProvider telemetry, TimeProvider clock, ILogger logger)
{
    private const string StaleReadEvent = "uipath.caching.fail_safe.stale_read";

    private readonly ConcurrentDictionary<string, SourceCounter> _sources = new(StringComparer.Ordinal);
    private readonly ILogger _logger = logger;
    private readonly long _interval = (long)(StaleValues.DefaultCooldown.TotalSeconds * clock.TimestampFrequency);

    /// <summary>Counts one stale read from <paramref name="source"/>, and reports the count since the last report once the interval has passed.</summary>
    public void Served(string source)
    {
        var counter = _sources.GetOrAdd(source, static _ => new SourceCounter());
        Interlocked.Increment(ref counter.Pending);
        var now = clock.GetTimestamp();
        var due = Volatile.Read(ref counter.Due);
        if (now < due || Interlocked.CompareExchange(ref counter.Due, now + _interval, due) != due)
        {
            return;
        }

        Report(source, Interlocked.Exchange(ref counter.Pending, 0));
    }

    /// <summary>Reports each source's count that no later read has reported yet; the cache calls it as it is disposed.</summary>
    public void Flush()
    {
        foreach (var (source, counter) in _sources)
        {
            var count = Interlocked.Exchange(ref counter.Pending, 0);
            if (count > 0)
            {
                Report(source, count);
            }
        }
    }

    private void Report(string source, long count)
    {
        telemetry.TryTrackEvent(StaleReadEvent, [new("cache.name", cacheName), new("source", source)], [new("count", count)]);
        LogStaleReads(cacheName, count, source);
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Cache {Cache} returned {Count} expired values from {Source} to reads that allow stale values.")]
    private partial void LogStaleReads(string cache, long count, string source);

    private sealed class SourceCounter
    {
        public long Pending;
        public long Due = long.MinValue;
    }
}
