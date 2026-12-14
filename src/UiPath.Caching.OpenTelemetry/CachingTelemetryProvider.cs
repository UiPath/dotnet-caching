using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.OpenTelemetry;

/// <summary>An <see cref="ICachingTelemetryProvider"/> backed by <see cref="System.Diagnostics.ActivitySource"/> and <see cref="System.Diagnostics.Metrics.Meter"/>; subscribe to <see cref="ActivitySourceName"/> and <see cref="MeterName"/> in your OpenTelemetry pipeline.</summary>
public sealed class CachingTelemetryProvider : ICachingTelemetryProvider, IObservableTelemetryProvider, IDisposable, ITelemetryListening
{
    public const string ActivitySourceName = "UiPath.Caching";
    public const string MeterName = "UiPath.Caching";

    private const string MetricNameTag = "metric.name";
    private const string EventNameTag = "event.name";
    private const string ExceptionTypeTag = "exception.type";
    private const string ExceptionMessageTag = "exception.message";
    private const string ExceptionStackTraceTag = "exception.stacktrace";
    private const string ExceptionEventName = "exception";
    private const string GaugeInstrumentName = "uipath.caching.gauge";
    private const string CounterInstrumentName = "uipath.caching.counter";

    private static readonly object True = true;
    private static readonly object False = false;

    private static readonly string? Version = typeof(CachingTelemetryProvider).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;

    private readonly ActivitySource _activitySource = new(ActivitySourceName, Version);
    private readonly Meter _meter = new(MeterName, Version);
    private readonly Histogram<double> _metric;
    private readonly Counter<long> _events;
    private readonly Counter<long> _exceptions;
    private readonly Lock _registrationsLock = new();
    private Registration[] _registrations = [];
    private bool _disposed;

    public CachingTelemetryProvider()
    {
        _metric = _meter.CreateHistogram<double>("uipath.caching.metric");
        _events = _meter.CreateCounter<long>("uipath.caching.event");
        _exceptions = _meter.CreateCounter<long>("uipath.caching.exception");
        _meter.CreateObservableGauge(GaugeInstrumentName, ObserveGauges);
        _meter.CreateObservableCounter(CounterInstrumentName, ObserveCounters);
    }

    public bool IsListening => _metric.Enabled || _events.Enabled || _exceptions.Enabled || _activitySource.HasListeners();

    public void TrackMetric(string name, double value, TelemetryTags<string> properties = default)
    {
        if (!_metric.Enabled)
        {
            return;
        }

        var tags = new TagList { { MetricNameTag, name } };
        foreach (var p in properties)
        {
            tags.Add(p.Key, p.Value);
        }
        _metric.Record(value, tags);
    }

    public void TrackEvent(string eventName, TelemetryTags<string> properties = default, TelemetryTags<double> metrics = default)
    {
        if (_events.Enabled)
        {
            var tags = new TagList { { EventNameTag, eventName } };
            AddBounded(ref tags, eventName, properties);
            _events.Add(1, tags);
        }

        if (Activity.Current is { IsAllDataRequested: true } activity)
        {
            var spanTags = new ActivityTagsCollection();
            foreach (var p in properties)
            {
                spanTags[p.Key] = p.Value;
            }

            foreach (var m in metrics)
            {
                spanTags.TryAdd(m.Key, m.Value);
            }

            activity.AddEvent(new ActivityEvent(eventName, tags: spanTags));
        }

        if (!_metric.Enabled)
        {
            return;
        }

        foreach (var m in metrics)
        {
            _metric.Record(m.Value, new TagList { { MetricNameTag, m.Key }, { EventNameTag, eventName } });
        }
    }

    public void TrackException(Exception ex, TelemetryTags<string> properties = default, TelemetryTags<double> metrics = default)
    {
        var type = ex.GetType().FullName ?? string.Empty;
        if (_exceptions.Enabled)
        {
            var tags = new TagList { { ExceptionTypeTag, type } };
            AddBoundedForException(ref tags, properties);
            _exceptions.Add(1, tags);
        }

        // BCL-only (net8 + net10): record an exception event on the current span rather than the
        // net9+ Activity.AddException API. The reserved exception.* fields come last, so a property cannot replace them.
        if (Activity.Current is { IsAllDataRequested: true } activity)
        {
            var spanTags = new ActivityTagsCollection();
            foreach (var p in properties)
            {
                spanTags[p.Key] = p.Value;
            }

            spanTags[ExceptionTypeTag] = type;
            spanTags[ExceptionMessageTag] = ex.Message;
            spanTags[ExceptionStackTraceTag] = ex.ToString();
            activity.AddEvent(new ActivityEvent(ExceptionEventName, tags: spanTags));
        }
    }

    public void TrackDependency(string type, string target, string name, string data, DateTimeOffset startTime, TimeSpan duration, string resultCode, bool success, TelemetryTags<string> properties = default, TelemetryTags<double> metrics = default)
    {
        if (!_activitySource.HasListeners())
        {
            return;
        }

        var tags = new ActivityTagsCollection
        {
            { "dependency.type", type },
            { "dependency.target", target },
            { "dependency.data", data },
            { "dependency.result_code", resultCode },
            { "dependency.success", success ? True : False },
        };
        foreach (var p in properties)
        {
            tags[p.Key] = p.Value;
        }

        using var activity = _activitySource.StartActivity(name, ActivityKind.Client, parentContext: default, tags: tags, startTime: startTime);
        if (activity is null)
        {
            return;
        }
        activity.SetEndTime(startTime.Add(duration).UtcDateTime);
        activity.SetStatus(success ? ActivityStatusCode.Ok : ActivityStatusCode.Error);
        foreach (var m in metrics)
        {
            activity.SetTag(m.Key, m.Value);
        }
    }

    public IDisposable RegisterObservableGauge(string name, Func<double?> read, TelemetryTags<string> tags = default) =>
        Register(new Registration(this, name, read, null, ToTagArray(tags)));

    public IDisposable RegisterObservableCounter(string name, Func<long?> read, TelemetryTags<string> tags = default) =>
        Register(new Registration(this, name, null, read, ToTagArray(tags)));

    public void Dispose()
    {
        lock (_registrationsLock)
        {
            _disposed = true;
            foreach (var registration in _registrations)
            {
                registration.Stop();
            }

            _registrations = [];
        }

        _meter.Dispose();
        _activitySource.Dispose();
    }

    private static void AddBounded(ref TagList tags, string eventName, TelemetryTags<string> properties)
    {
        for (var i = 0; i < properties.Count; i++)
        {
            var p = properties[i];
            if (BoundedTags.IsAllowed(eventName, p.Key))
            {
                tags.Add(p.Key, p.Value);
            }
        }
    }

    private static void AddBoundedForException(ref TagList tags, TelemetryTags<string> properties)
    {
        for (var i = 0; i < properties.Count; i++)
        {
            var p = properties[i];
            if (BoundedTags.IsAllowedForException(p.Key))
            {
                tags.Add(p.Key, p.Value);
            }
        }
    }

    private static KeyValuePair<string, object?>[] ToTagArray(TelemetryTags<string> tags)
    {
        var array = new KeyValuePair<string, object?>[tags.Count + 1];
        var i = 1;
        foreach (var tag in tags)
        {
            array[i++] = new KeyValuePair<string, object?>(tag.Key, tag.Value);
        }

        return array;
    }

    private IDisposable Register(Registration registration)
    {
        lock (_registrationsLock)
        {
            if (_disposed)
            {
                return Disposable.Empty;
            }

            _registrations = [.. _registrations, registration];
        }

        return registration;
    }

    private void Unregister(Registration registration)
    {
        lock (_registrationsLock)
        {
            _registrations = [.. _registrations.Where(r => !ReferenceEquals(r, registration))];
        }
    }

    private IEnumerable<Measurement<double>> ObserveGauges()
    {
        foreach (var registration in Volatile.Read(ref _registrations))
        {
            if (registration.ReadGauge() is { } value)
            {
                yield return new Measurement<double>(value, registration.Tags);
            }
        }
    }

    private IEnumerable<Measurement<long>> ObserveCounters()
    {
        foreach (var registration in Volatile.Read(ref _registrations))
        {
            if (registration.ReadCounter() is { } value)
            {
                yield return new Measurement<long>(value, registration.Tags);
            }
        }
    }

    private sealed class Registration : IDisposable
    {
        private readonly CachingTelemetryProvider _owner;
        private readonly Func<double?>? _gauge;
        private readonly Func<long?>? _counter;
        private volatile bool _disposed;

        public Registration(CachingTelemetryProvider owner, string name, Func<double?>? gauge, Func<long?>? counter, KeyValuePair<string, object?>[] tags)
        {
            _owner = owner;
            _gauge = gauge;
            _counter = counter;
            tags[0] = new KeyValuePair<string, object?>(MetricNameTag, name);
            Tags = tags;
        }

        public KeyValuePair<string, object?>[] Tags { get; }

        public double? ReadGauge()
        {
            if (_disposed)
            {
                return null;
            }

            try
            {
                return _gauge?.Invoke();
            }
            // A failing read must not hide the other registrations.
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                return null;
            }
        }

        public long? ReadCounter()
        {
            if (_disposed)
            {
                return null;
            }

            try
            {
                return _counter?.Invoke();
            }
            // A failing read must not hide the other registrations.
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                return null;
            }
        }

        public void Stop() => _disposed = true;

        public void Dispose()
        {
            _disposed = true;
            _owner.Unregister(this);
        }
    }
}
