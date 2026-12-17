using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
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
    public void An_unbounded_event_property_is_kept_off_the_counter_and_put_on_the_span()
    {
        using var span = StartSpan(ActivitySamplingResult.AllDataAndRecorded);

        var m = RecordDouble("uipath.caching.event", p => p.TrackEvent("Redis.HangDetected", [new("Now", "123"), new("LastWrite", "456")]));

        m.Should().ContainSingle();
        m[0].Tags.Should().Equal(new Dictionary<string, object?> { ["event.name"] = "Redis.HangDetected" });
        var spanEvent = span.Activity.Events.Single();
        spanEvent.Name.Should().Be("Redis.HangDetected");
        spanEvent.Tags.Should().BeEquivalentTo(new Dictionary<string, object?> { ["Now"] = "123", ["LastWrite"] = "456" });
    }

    [Fact]
    public void An_allowlisted_pair_stays_on_the_counter()
    {
        var m = RecordDouble("uipath.caching.event", p => p.TrackEvent(
            "uipath.caching.fail_safe.served",
            [new("cache.name", "orders"), new("reason", "error"), new("source", "redis"), new("cache.key", "k1"), new("CachingStack", "main")]));

        m.Should().ContainSingle();
        m[0].Tags.Should().Equal(new Dictionary<string, object?>
        {
            ["event.name"] = "uipath.caching.fail_safe.served",
            ["cache.name"] = "orders",
            ["reason"] = "error",
            ["source"] = "redis",
            ["CachingStack"] = "main",
        });
    }

    [Fact]
    public void A_key_is_allowed_per_event_and_an_unknown_event_keeps_only_the_stack()
    {
        var m = RecordDouble("uipath.caching.event", p =>
        {
            p.TrackEvent("uipath.caching.background_write.failed", [new("stage", "write"), new("TransportId", "1-0")]);
            p.TrackEvent("uipath.caching.fail_safe.served", [new("stage", "write")]);
            p.TrackEvent("application.event", [new("stage", "write"), new("CachingStack", "main")]);
        });

        m.Select(x => string.Join(',', x.Tags.Keys.Where(k => k != "event.name"))).Should().Equal("stage", string.Empty, "CachingStack");
    }

    [Fact]
    public void No_span_event_is_built_when_the_activity_is_not_sampled()
    {
        using var span = StartSpan(ActivitySamplingResult.PropagationData);

        span.Activity.IsAllDataRequested.Should().BeFalse();
        RecordDouble("uipath.caching.event", p => p.TrackEvent("Redis.HangDetected", [new("Now", "123")]));

        span.Activity.Events.Should().BeEmpty();
    }

    [Fact]
    public void An_exception_enriches_the_existing_exception_event()
    {
        using var span = StartSpan(ActivitySamplingResult.AllDataAndRecorded);
        var failure = new InvalidOperationException("boom");

        var m = RecordDouble("uipath.caching.exception", p => p.TrackException(failure, [new("operation", "distributedlock.acquire"), new("contended", "True"), new("key", "k1"), new("exception.message", "spoofed")]));

        m.Should().ContainSingle();
        m[0].Tags.Should().Equal(new Dictionary<string, object?>
        {
            ["exception.type"] = "System.InvalidOperationException",
            ["operation"] = "distributedlock.acquire",
            ["contended"] = "True",
        });
        var spanEvent = span.Activity.Events.Single();
        spanEvent.Name.Should().Be("exception");
        spanEvent.Tags.Should().BeEquivalentTo(new Dictionary<string, object?>
        {
            ["exception.type"] = "System.InvalidOperationException",
            ["exception.message"] = "boom",
            ["exception.stacktrace"] = failure.ToString(),
            ["operation"] = "distributedlock.acquire",
            ["contended"] = "True",
            ["key"] = "k1",
        });
    }

    [Theory]
    [InlineData("uipath.caching.rehydrate.succeeded")]
    [InlineData("uipath.caching.rehydrate.timed_out")]
    [InlineData("uipath.caching.rehydrate.failed")]
    public void The_adopted_count_of_a_rehydrate_event_is_not_a_counter_tag(string eventName)
    {
        var m = RecordDouble("uipath.caching.event", p => p.TrackEvent(eventName, [new("cache.name", "orders"), new("kind", "cache"), new("profile", "fast"), new("adopted", "3")]));

        m.Should().ContainSingle();
        m[0].Tags.Should().Equal(new Dictionary<string, object?>
        {
            ["event.name"] = eventName,
            ["cache.name"] = "orders",
            ["kind"] = "cache",
            ["profile"] = "fast",
        });
    }

    [Fact]
    public void The_notification_type_of_a_maintenance_event_is_not_a_counter_tag()
    {
        var m = RecordDouble("uipath.caching.event", p => p.TrackEvent("Redis.Maintenance", [new("Source", "AzureMaintenanceEvent"), new("NotificationTypeString", "NodeMaintenanceStarting"), new("IsReplica", "False")]));

        m.Should().ContainSingle();
        m[0].Tags.Should().Equal(new Dictionary<string, object?>
        {
            ["event.name"] = "Redis.Maintenance",
            ["Source"] = "AzureMaintenanceEvent",
            ["IsReplica"] = "False",
        });
    }

    [Fact]
    public void The_exception_type_of_a_failed_state_read_stays_on_the_counter()
    {
        var m = RecordDouble("uipath.caching.event", p => p.TrackEvent("Redis.StateReadFailed", [new("Now", "123"), new("exceptionType", "System.InvalidOperationException")]));

        m.Should().ContainSingle();
        m[0].Tags.Should().Equal(new Dictionary<string, object?>
        {
            ["event.name"] = "Redis.StateReadFailed",
            ["exceptionType"] = "System.InvalidOperationException",
        });
    }

    [Fact]
    public void An_application_event_named_exception_keeps_only_the_stack_on_the_counter()
    {
        var m = RecordDouble("uipath.caching.event", p => p.TrackEvent("exception", [new("operation", "x"), new("contended", "True"), new("CachingStack", "main")]));

        m.Should().ContainSingle();
        m[0].Tags.Should().Equal(new Dictionary<string, object?>
        {
            ["event.name"] = "exception",
            ["CachingStack"] = "main",
        });
    }

    [Fact]
    public void A_metric_does_not_replace_a_property_of_the_same_key_on_the_span_event()
    {
        using var span = StartSpan(ActivitySamplingResult.AllDataAndRecorded);

        RecordDouble("uipath.caching.event", p => p.TrackEvent("uipath.caching.fail_safe.stale_read", [new("count", "text")], [new("count", 7), new("other", 1)]));

        span.Activity.Events.Single().Tags.Should().BeEquivalentTo(new Dictionary<string, object?> { ["count"] = "text", ["other"] = 1d });
    }

    [Fact]
    public void No_exception_event_is_built_when_the_activity_is_not_sampled()
    {
        using var span = StartSpan(ActivitySamplingResult.PropagationData);

        span.Activity.IsAllDataRequested.Should().BeFalse();
        RecordDouble("uipath.caching.exception", p => p.TrackException(new InvalidOperationException("boom")));

        span.Activity.Events.Should().BeEmpty();
    }

    [Fact]
    public void The_activity_source_and_every_meter_of_the_library_carry_its_version()
    {
        var expected = typeof(CachingTelemetryProvider).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
        using var provider = new CachingTelemetryProvider();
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
    }

    [Fact]
    public void TrackDependency_creates_client_activity()
    {
        using var provider = new CachingTelemetryProvider();
        var activities = new List<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = src => src.Name == CachingTelemetryProvider.ActivitySourceName,
            Sample = (ref _) => ActivitySamplingResult.AllData,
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
    private static SpanScope StartSpan(ActivitySamplingResult sampling) => new(sampling);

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

    private sealed class SpanScope : IDisposable
    {
        private readonly ActivitySource _source = new("UiPath.Caching.Tests.Bounded");
        private readonly ActivityListener _listener;

        public SpanScope(ActivitySamplingResult sampling)
        {
            _listener = new ActivityListener
            {
                ShouldListenTo = s => s.Name == _source.Name,
                Sample = (ref _) => sampling,
            };
            ActivitySource.AddActivityListener(_listener);
            Activity = _source.StartActivity("request")!;
        }

        public Activity Activity { get; }

        public void Dispose()
        {
            Activity.Dispose();
            _listener.Dispose();
            _source.Dispose();
        }
    }
}
