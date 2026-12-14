namespace UiPath.Caching.Telemetry;

/// <summary>Implemented by a telemetry provider that can read a value when it is collected; a push-only provider does not implement it.</summary>
public interface IObservableTelemetryProvider
{
    /// <summary>Reports the current value of <paramref name="read"/> on each collection, tagged with <paramref name="name"/> and <paramref name="tags"/>; a null reading is skipped. Dispose the result to stop.</summary>
    IDisposable RegisterObservableGauge(string name, Func<double?> read, TelemetryTags<string> tags = default);

    /// <summary>Reports the running total returned by <paramref name="read"/> on each collection, tagged with <paramref name="name"/> and <paramref name="tags"/>; a null reading is skipped. Dispose the result to stop.</summary>
    IDisposable RegisterObservableCounter(string name, Func<long?> read, TelemetryTags<string> tags = default);
}
