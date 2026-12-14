using System.Diagnostics.Metrics;
using Microsoft.Extensions.Caching.Memory;
using UiPath.Caching.OpenTelemetry;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.OpenTelemetry;

[Collection(TelemetryListeners.Name)]
public class OpenTelemetryObservableTests
{
    private const string GaugeName = "uipath.caching.gauge";
    private const string CounterName = "uipath.caching.counter";

    [Fact]
    public void A_registered_gauge_is_reported_with_its_name_and_tags()
    {
        using var provider = new CachingTelemetryProvider();
        using var registration = provider.RegisterObservableGauge("g", () => 5, new[] { new KeyValuePair<string, string>("cache", "c1") });

        var m = Collect(GaugeName);

        m.Should().ContainSingle();
        m[0].Value.Should().Be(5);
        m[0].Tags["metric.name"].Should().Be("g");
        m[0].Tags["cache"].Should().Be("c1");
    }

    [Fact]
    public void A_null_reading_is_omitted()
    {
        using var provider = new CachingTelemetryProvider();
        using var registration = provider.RegisterObservableGauge("g", () => null);

        Collect(GaugeName).Should().BeEmpty();
    }

    [Fact]
    public void A_throwing_reading_does_not_hide_the_others()
    {
        using var provider = new CachingTelemetryProvider();
        using var bad = provider.RegisterObservableGauge("bad", () => throw new InvalidOperationException("boom"));
        using var good = provider.RegisterObservableGauge("good", () => 3);

        var m = Collect(GaugeName);

        m.Should().ContainSingle();
        m[0].Tags["metric.name"].Should().Be("good");
    }

    [Fact]
    public void A_disposed_registration_is_no_longer_read()
    {
        using var provider = new CachingTelemetryProvider();
        var reads = 0;
        var registration = provider.RegisterObservableGauge("g", () =>
        {
            reads++;
            return 1;
        });

        registration.Dispose();
        Collect(GaugeName).Should().BeEmpty();
        Collect(GaugeName).Should().BeEmpty();

        reads.Should().Be(0);
    }

    [Fact]
    public void A_provider_disposed_during_a_collection_stops_the_reads_of_that_pass()
    {
        var provider = new CachingTelemetryProvider();
        var secondReads = 0;
        using var first = provider.RegisterObservableGauge("first", () =>
        {
            provider.Dispose();
            return 1;
        });
        using var second = provider.RegisterObservableGauge("second", () =>
        {
            secondReads++;
            return 2;
        });

        Collect(GaugeName);

        secondReads.Should().Be(0);
    }

    [Fact]
    public void Dispose_is_idempotent()
    {
        using var provider = new CachingTelemetryProvider();
        var registration = provider.RegisterObservableCounter("c", () => 1);

        registration.Dispose();
        var act = registration.Dispose;

        act.Should().NotThrow();
    }

    [Fact]
    public void A_counter_reports_the_running_total()
    {
        using var provider = new CachingTelemetryProvider();
        var total = 7L;
        using var registration = provider.RegisterObservableCounter("c", () => total);

        using var listener = Listen(CounterName, out var measurements);
        listener.RecordObservableInstruments();
        total = 9;
        listener.RecordObservableInstruments();

        measurements.Select(x => x.Value).Should().Equal(7, 9);
        measurements[0].Tags["metric.name"].Should().Be("c");
    }

    [Fact]
    public void Registering_does_not_make_the_provider_listen()
    {
        using var provider = new CachingTelemetryProvider();
        using var gauge = provider.RegisterObservableGauge("g", () => 1);
        using var counter = provider.RegisterObservableCounter("c", () => 1);

        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == CachingTelemetryProvider.MeterName && (instrument.Name == GaugeName || instrument.Name == CounterName))
            {
                l.EnableMeasurementEvents(instrument);
            }
        };
        listener.Start();

        provider.IsListening.Should().BeFalse();
    }

    [Fact]
    public void Registering_after_the_provider_is_disposed_returns_a_handle_that_is_never_read()
    {
        var provider = new CachingTelemetryProvider();
        provider.Dispose();
        var reads = 0;

        var gauge = provider.RegisterObservableGauge("g", () =>
        {
            reads++;
            return 1;
        });
        var counter = provider.RegisterObservableCounter("c", () =>
        {
            reads++;
            return 1;
        });

        var act = () =>
        {
            gauge.Dispose();
            counter.Dispose();
        };
        act.Should().NotThrow();
        reads.Should().Be(0);
    }

    [Fact]
    public void A_registration_disposed_during_a_collection_is_not_read_in_that_pass()
    {
        using var provider = new CachingTelemetryProvider();
        IDisposable? second = null;
        var secondReads = 0;
        using var first = provider.RegisterObservableGauge("first", () =>
        {
            second!.Dispose();
            return 1;
        });
        second = provider.RegisterObservableGauge("second", () =>
        {
            secondReads++;
            return 2;
        });

        var m = Collect(GaugeName);

        secondReads.Should().Be(0);
        m.Should().ContainSingle().Which.Tags["metric.name"].Should().Be("first");
    }

    [Fact]
    public void A_registration_disposed_during_a_counter_collection_is_not_read_in_that_pass()
    {
        using var provider = new CachingTelemetryProvider();
        IDisposable? second = null;
        var secondReads = 0;
        using var first = provider.RegisterObservableCounter("first", () =>
        {
            second!.Dispose();
            return 1;
        });
        second = provider.RegisterObservableCounter("second", () =>
        {
            secondReads++;
            return 2;
        });

        var m = Collect(CounterName);

        secondReads.Should().Be(0);
        m.Should().ContainSingle().Which.Tags["metric.name"].Should().Be("first");
    }

    [Fact]
    public void An_out_of_memory_error_from_a_reading_surfaces()
    {
        using var provider = new CachingTelemetryProvider();
        using var gauge = provider.RegisterObservableGauge("g", () => throw new OutOfMemoryException());
        using var counter = provider.RegisterObservableCounter("c", () => throw new OutOfMemoryException());

        var gaugeAct = () => Collect(GaugeName);
        var counterAct = () => Collect(CounterName);

        gaugeAct.Should().Throw<OutOfMemoryException>();
        counterAct.Should().Throw<OutOfMemoryException>();
    }

    [Fact]
    public void A_throwing_counter_reading_does_not_hide_the_others()
    {
        using var provider = new CachingTelemetryProvider();
        using var bad = provider.RegisterObservableCounter("bad", () => throw new InvalidOperationException("boom"));
        using var good = provider.RegisterObservableCounter("good", () => 3);

        var m = Collect(CounterName);

        m.Should().ContainSingle().Which.Tags["metric.name"].Should().Be("good");
    }

    [Fact]
    public void A_monitor_is_observed_until_it_is_disposed()
    {
        using var provider = new CachingTelemetryProvider();
        using var cache = NewStatisticsCache();
        var monitor = NewMonitor(provider, cache);

        var before = Collect(CounterName);
        monitor.Dispose();
        var after = Collect(CounterName);

        before.Select(x => x.Tags["metric.name"]).Should().BeEquivalentTo(["name.TotalHits", "name.TotalMisses"]);
        after.Should().BeEmpty();
    }

    [Fact]
    public void Two_monitors_with_the_same_name_and_provider_both_report()
    {
        using var provider = new CachingTelemetryProvider();
        using var cache = NewStatisticsCache();
        using var first = NewMonitor(provider, cache);
        using var second = NewMonitor(provider, cache);

        var m = Collect(CounterName);

        m.Where(x => (string?)x.Tags["metric.name"] == "name.TotalHits").Should().HaveCount(2);
        m.Where(x => (string?)x.Tags["metric.name"] == "name.TotalMisses").Should().HaveCount(2);
    }

    [Fact]
    public void Tags_are_copied_at_registration()
    {
        using var provider = new CachingTelemetryProvider();
        var source = new[] { new KeyValuePair<string, string>("cache", "c1") };
        using var registration = provider.RegisterObservableGauge("g", () => 1, source);

        source[0] = new KeyValuePair<string, string>("cache", "changed");
        var m = Collect(GaugeName);

        m[0].Tags["cache"].Should().Be("c1");
    }

    private static MemoryCache NewStatisticsCache() =>
        new(Options.Create(new MemoryCacheOptions { TrackStatistics = true, Clock = new MemoryCacheFactory.SystemClockAdapter(new ManualTimeProvider(DateTimeOffset.UnixEpoch)) }));

    private static CacheMemoryMonitor NewMonitor(CachingTelemetryProvider provider, MemoryCache cache) =>
        new("name", "provider", TimeSpan.FromSeconds(1), cache, provider, new ManualTimeProvider(DateTimeOffset.UnixEpoch));

    private static List<Recorded> Collect(string instrumentName)
    {
        using var listener = Listen(instrumentName, out var measurements);
        listener.RecordObservableInstruments();
        return measurements;
    }

    private static MeterListener Listen(string instrumentName, out List<Recorded> measurements)
    {
        var recorded = new List<Recorded>();
        var listener = new MeterListener
        {
            InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == CachingTelemetryProvider.MeterName && instrument.Name == instrumentName)
                {
                    l.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<double>((_, value, tags, _) => Add(recorded, value, tags));
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) => Add(recorded, value, tags));
        listener.Start();
        measurements = recorded;
        return listener;
    }

    private static void Add(List<Recorded> recorded, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags) =>
        recorded.Add(new Recorded(value, tags.ToArray().ToDictionary(t => t.Key, t => t.Value)));

    private sealed record Recorded(double Value, Dictionary<string, object?> Tags);
}
