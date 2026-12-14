namespace UiPath.Caching.Telemetry;

/// <summary>A stack's telemetry over a provider that can also register observable instruments.</summary>
internal sealed class ObservableStackTelemetryProvider(ICachingTelemetryProvider inner, string stack)
    : StackTelemetryProvider(inner, stack), IObservableTelemetryProvider
{
    private readonly IObservableTelemetryProvider _observable = (IObservableTelemetryProvider)inner;

    public IDisposable RegisterObservableGauge(string name, Func<double?> read, TelemetryTags<string> tags = default)
    {
        var buffer = Rent(tags, out var length);
        try
        {
            return _observable.RegisterObservableGauge(name, read, buffer.AsSpan(0, length));
        }
        finally
        {
            Return(buffer, length);
        }
    }

    public IDisposable RegisterObservableCounter(string name, Func<long?> read, TelemetryTags<string> tags = default)
    {
        var buffer = Rent(tags, out var length);
        try
        {
            return _observable.RegisterObservableCounter(name, read, buffer.AsSpan(0, length));
        }
        finally
        {
            Return(buffer, length);
        }
    }
}
