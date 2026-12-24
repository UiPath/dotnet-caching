# Custom `ICachingTelemetryProvider`

Implement `ICachingTelemetryProvider` to bridge cache events to a host telemetry surface, such as a structured logging pipeline or a metrics bus.

## When to use

- Your service has its own telemetry surface and you want cache events on it.
- The built-in OpenTelemetry adapter (`.AddOpenTelemetry()`) does not fit, and you want more than the Redis-command spans the OpenTelemetry multiplexer factory provides.
- You want to control which events are emitted and how, for example to drop some, redact others or route by category.

## Code

```csharp
using UiPath.Caching.Telemetry;

public class HostTelemetryBridge(IHostTelemetry hostTelemetry) : ICachingTelemetryProvider
{
    public void TrackEvent(
        string eventName,
        TelemetryTags<string> properties = default,
        TelemetryTags<double> metrics = default)
    {
        if (!hostTelemetry.IsEnabled(eventName)) return;
        hostTelemetry.Emit(eventName, ToDict(properties));
    }

    public void TrackMetric(
        string name,
        double value,
        TelemetryTags<string> properties = default) =>
        hostTelemetry.EmitMetric(name, value, ToDict(properties));

    public void TrackException(
        Exception ex,
        TelemetryTags<string> properties = default,
        TelemetryTags<double> metrics = default) =>
        hostTelemetry.EmitException(ex, ToDict(properties));

    public void TrackDependency(
        string type, string target, string name, string data,
        DateTimeOffset startTime, TimeSpan duration,
        string resultCode, bool success,
        TelemetryTags<string> properties = default,
        TelemetryTags<double> metrics = default) =>
        hostTelemetry.EmitDependency(name, data, startTime, duration, success, ToDict(properties));

    private static Dictionary<string, string>? ToDict(
        TelemetryTags<string> tags)
    {
        if (tags.IsEmpty) return null;
        var dict = new Dictionary<string, string>(tags.Count);
        foreach (var kv in tags) dict[kv.Key] = kv.Value;
        return dict;
    }
}
```

Register the bridge instead of calling `.AddOpenTelemetry()` on the caching builder. Passing the configuration root binds `CacheOptions` from the `Caching` section.

```csharp
using UiPath.Caching.CloudEvents;
using UiPath.Caching.Config;
using UiPath.Caching.Polly;
using UiPath.Caching.Telemetry;

services.AddSingleton<ICachingTelemetryProvider, HostTelemetryBridge>();

services.AddCaching(
    configuration,
    builder => builder
        .AddRedisConnection()
        .AddBroadcast()
        .AddRedis()
        .AddInMemoryRedis()
        .AddMemory()
        .AddResilienceStrategies()
        .AddCloudEvents());
// No .AddOpenTelemetry(): the bridge replaces it.
```

## Notes

`IHostTelemetry` is a placeholder for your service's actual telemetry interface. Adapt the method names to your host's API.

The interface takes tag bags as `TelemetryTags<T>`, a struct that holds up to nine pairs inline, so the hot path is allocation-free when telemetry is disabled. The cost of copying the tags into a `Dictionary` is paid only when you forward the event. If your host telemetry can enumerate `KeyValuePair` pairs directly, skip the dict materialization entirely.

The `eventName` parameter on `TrackEvent` is the library's event name (for example `uipath.caching.distributedlock.unavailable` or `uipath.caching.fail_safe.served`). Filter by name if you only want a subset of events forwarded.

Implement all four methods; a method you do not forward gets an empty body. The interface has no default bodies, so Moq and NSubstitute can mock it, and a test can match the tags it receives, `[new("key", "value")]` included, because `TelemetryTags<T>` compares by value. `Substitute.For<ICachingTelemetryProvider, ITelemetryListening>()` returns false for `IsListening` by default, so configure it to true in a test that expects telemetry, or the scopes and topic metrics are skipped.

Optionally implement `ITelemetryListening` as well. `IsListening` is true when any signal the provider records on its own instruments or source (metrics, events, dependencies, exceptions, traces) would be recorded, and false only when none would. An exception note on an activity another source started is not one of its signals, and the library never skips `TrackException`. The library reads it on every operation, so it must be cheap, thread-safe and never cached: it reflects the current state, so a listener attached later is picked up by the next operation. The library skips the Redis-tier operation timer and the topic metrics only when it is false; a provider that does not implement it is treated as listening. The per-event `IsEnabled(eventName)` of a host API cannot implement it, because the answer must cover every signal, not one event.

## When not to use

- The built-in OpenTelemetry adapter `.AddOpenTelemetry()` does what you need. One extra line is cheaper than a 60-line bridge.
- You only want Redis-level instrumentation (commands, dependencies) and do not need cache events. Use the [OpenTelemetry multiplexer factory](opentelemetry-multiplexer-factory.md) instead.

## See also

- [how-to/telemetry-and-strategies.md](../how-to/telemetry-and-strategies.md)
- [reference/interfaces.md](../reference/interfaces.md)
