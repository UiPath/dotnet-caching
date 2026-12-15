using System.Diagnostics.Metrics;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Records the key move meter's measurements whose tag matches, and observes its gauges on demand.
internal sealed class ProgressReader : IDisposable
{
    private readonly MeterListener _listener = new();
    private readonly List<(string Name, double Value, IReadOnlyDictionary<string, string?> Tags)> _measured = [];
    private readonly string _tag;
    private readonly string _value;

    public ProgressReader(string tag, string value)
    {
        _tag = tag;
        _value = value;
        _listener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == KeyMoveTelemetry.MeterName)
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) => Add(instrument.Name, value, tags));
        _listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) => Add(instrument.Name, value, tags));
        _listener.Start();
    }

    public IReadOnlyList<(string Name, double Value, IReadOnlyDictionary<string, string?> Tags)> Measured
    {
        get
        {
            lock (_measured)
            {
                return [.. _measured];
            }
        }
    }

    public IReadOnlyList<(string Name, double Value, IReadOnlyDictionary<string, string?> Tags)> Observe()
    {
        int from;
        lock (_measured)
        {
            from = _measured.Count;
        }

        _listener.RecordObservableInstruments();
        lock (_measured)
        {
            return [.. _measured.Skip(from)];
        }
    }

    public void Dispose() => _listener.Dispose();

    private void Add(string name, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        var named = new Dictionary<string, string?>(StringComparer.Ordinal);
        foreach (var tag in tags)
        {
            named[tag.Key] = tag.Value?.ToString();
        }

        if (named.GetValueOrDefault(_tag) == _value)
        {
            lock (_measured)
            {
                _measured.Add((name, value, named));
            }
        }
    }
}
