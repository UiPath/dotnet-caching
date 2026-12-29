using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>Counts the router's measurements for one cache name, so tests running side by side do not see each other's.</summary>
internal sealed class MeterCollector : IDisposable
{
    private readonly MeterListener _listener = new();
    private readonly ConcurrentQueue<(string Name, Dictionary<string, string?> Tags)> _measurements = [];

    public MeterCollector(string cache)
    {
        _listener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == RouterTelemetry.MeterName)
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _listener.SetMeasurementEventCallback<long>((instrument, _, tags, _) =>
        {
            var map = new Dictionary<string, string?>();
            foreach (var tag in tags)
            {
                map[tag.Key] = tag.Value?.ToString();
            }

            if (map.GetValueOrDefault("cache") == cache)
            {
                _measurements.Enqueue((instrument.Name, map));
            }
        });
        _listener.Start();
    }

    public int Count(string name) => _measurements.Count(m => m.Name == name);

    public int Count(string name, string tag, string value) => _measurements.Count(m => m.Name == name && m.Tags.GetValueOrDefault(tag) == value);

    /// <summary>Every measurement with its tags but the cache name, in an order that does not depend on when it was made.</summary>
    public IReadOnlyList<string> Summary() =>
        [.. _measurements.Select(m => $"{m.Name} {string.Join(',', m.Tags.Where(tag => tag.Key != "cache").OrderBy(tag => tag.Key, StringComparer.Ordinal).Select(tag => $"{tag.Key}={tag.Value}"))}").Order(StringComparer.Ordinal)];

    public void Dispose() => _listener.Dispose();
}
