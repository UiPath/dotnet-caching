namespace UiPath.Caching.Telemetry;

internal static class ObservableTelemetry
{
    public static bool TryGet(ICachingTelemetryProvider provider, [NotNullWhen(true)] out IObservableTelemetryProvider? observable)
    {
        observable = provider as IObservableTelemetryProvider;
        return observable is not null;
    }
}
