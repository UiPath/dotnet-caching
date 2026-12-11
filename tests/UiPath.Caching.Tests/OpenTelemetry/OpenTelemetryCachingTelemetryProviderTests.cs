using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.KeyMove;
using UiPath.Caching.OpenTelemetry;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.OpenTelemetry;

[Collection(TelemetryListeners.Name)]
public class OpenTelemetryCachingTelemetryProviderTests
{
    private static readonly ManualTimeProvider Clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));


    [Fact]
    public void TrackMetric_records_value_and_tags_to_meter()
    {
        var m = RecordDouble("uipath.caching.metric",
            p =>
            p.TrackMetric("hits.test", 42.5, new[] { new KeyValuePair<string, string>("region", "eu") }));

        m.Should().ContainSingle();
        m[0].Value.Should().Be(42.5);
        m[0].Tags["metric.name"].Should().Be("hits.test");
        m[0].Tags["region"].Should().Be("eu");
    }

    [Fact]
    public void TrackEvent_increments_event_counter_with_event_name_tag()
    {
        var m = RecordDouble("uipath.caching.event", p => p.TrackEvent("cache.flushed"));

        m.Should().ContainSingle();
        m[0].Value.Should().Be(1);
        m[0].Tags["event.name"].Should().Be("cache.flushed");
    }

    [Fact]
    public void TrackException_increments_exception_counter_with_type_tag()
    {
        var m = RecordDouble("uipath.caching.exception", p => p.TrackException(new InvalidOperationException("boom")));

        m.Should().ContainSingle();
        m[0].Value.Should().Be(1);
        m[0].Tags["exception.type"].Should().Be("System.InvalidOperationException");
    }

    [Fact]
    public void The_activity_source_and_every_meter_of_the_library_carry_its_version()
    {
        var expected = typeof(CachingTelemetryProvider).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
        var keyMoveExpected = typeof(KeyMoveTelemetry).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
        using var provider = new CachingTelemetryProvider();
        KeyMoveTelemetry.RecordStageDuration("version-probe", "off", "none", TimeSpan.Zero);
        var sources = new ConcurrentQueue<string?>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source =>
            {
                if (source.Name == CachingTelemetryProvider.ActivitySourceName)
                {
                    sources.Enqueue(source.Version);
                }

                return false;
            },
        };
        ActivitySource.AddActivityListener(listener);
        var meters = new ConcurrentQueue<(string Name, string? Version)>();
        using var meterListener = new MeterListener
        {
            InstrumentPublished = (instrument, _) => meters.Enqueue((instrument.Meter.Name, instrument.Meter.Version)),
        };
        meterListener.Start();

        expected.Should().NotBeNullOrEmpty();
        sources.Should().NotBeEmpty().And.OnlyContain(version => version == expected);
        meters.Where(m => m.Name == CachingTelemetryProvider.MeterName).Should().NotBeEmpty().And.OnlyContain(m => m.Version == expected);
        meters.Where(m => m.Name == KeyMoveTelemetry.MeterName).Should().NotBeEmpty().And.OnlyContain(m => m.Version == keyMoveExpected);
    }

    [Fact]
    public void TrackDependency_creates_client_activity()
    {
        using var provider = new CachingTelemetryProvider();
        var activities = new List<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = src => src.Name == CachingTelemetryProvider.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activities.Add,
        };
        ActivitySource.AddActivityListener(listener);

        provider.TrackDependency("redis",
            "localhost",
            "GET",
            "GET key",
            Clock.GetUtcNow(),
            TimeSpan.FromMilliseconds(5),
            "OK",
            success: true);

        activities.Should().ContainSingle();
        activities[0].OperationName.Should().Be("GET");
        activities[0].Kind.Should().Be(ActivityKind.Client);
        activities[0].Status.Should().Be(ActivityStatusCode.Ok);
        activities[0].Tags.Should().Contain(t => t.Key == "dependency.target" && t.Value == "localhost");
    }

    [Fact]
    public void AddOpenTelemetry_when_enabled_registers_provider()
    {
        var services = new ServiceCollection();
        var builder = new CachingBuilder(services) { Enabled = true };

        builder.AddOpenTelemetry(enabled: true);

        var provider = services.BuildServiceProvider().GetRequiredService<ICachingTelemetryProvider>();
        provider.Should().BeOfType<CachingTelemetryProvider>();
    }

    [Fact]
    public void AddOpenTelemetry_when_disabled_registers_null_provider()
    {
        var services = new ServiceCollection();
        var builder = new CachingBuilder(services) { Enabled = true };

        builder.AddOpenTelemetry(enabled: false);

        var provider = services.BuildServiceProvider().GetRequiredService<ICachingTelemetryProvider>();
        provider.Should().BeOfType<NullTelemetryProvider>();
    }
    private static List<(double Value, Dictionary<string, object?> Tags)> RecordDouble(string instrumentName, Action<CachingTelemetryProvider> act)
    {
        using var provider = new CachingTelemetryProvider();
        var measurements = new List<(double, Dictionary<string, object?>)>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == CachingTelemetryProvider.MeterName && instrument.Name == instrumentName)
                {
                    l.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<double>((_, value, tags, _) =>
        {
            var dict = new Dictionary<string, object?>();
            foreach (var t in tags)
            {
                dict[t.Key] = t.Value;
            }

            measurements.Add((value, dict));
        });
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
        {
            var dict = new Dictionary<string, object?>();
            foreach (var t in tags)
            {
                dict[t.Key] = t.Value;
            }

            measurements.Add((value, dict));
        });
        listener.Start();
        act(provider);
        return measurements;
    }
}
