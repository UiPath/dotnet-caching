using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

/// <summary>Stale reads are counted, and at most one event per source and interval reports how many were served.</summary>
public class StaleReadMeterTests
{
    private const string Served = "uipath.caching.fail_safe.stale_read";

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly RecordingTelemetryProvider _telemetry = new();
    private readonly FailSafeLifetimeWarningTests.WarningLogger _logger = new();
    private readonly StaleReadMeter _meter;

    public StaleReadMeterTests() => _meter = new StaleReadMeter("orders", _telemetry, _clock, _logger);

    [Fact]
    public void The_first_stale_read_tracks_one_stale_read_event_with_its_source()
    {
        _meter.Served("local");

        var served = _telemetry.Events.Should().ContainSingle().Which;
        served.Name.Should().Be(Served, "the fallback event keeps one event per fallback");
        served.Properties.Should().Contain("cache.name", "orders").And.Contain("source", "local");
        served.Metrics.Should().Contain("count", 1);
        _logger.Informations.Should().ContainSingle().Which.Should().Contain("orders").And.Contain("local");
    }

    [Fact]
    public void Further_reads_inside_the_interval_track_nothing()
    {
        _meter.Served("local");
        _clock.Advance(TimeSpan.FromSeconds(29));

        _meter.Served("local");
        _meter.Served("local");

        _telemetry.Events.Should().ContainSingle(e => e.Name == Served);
        _logger.Informations.Should().ContainSingle();
    }

    [Fact]
    public void The_next_event_carries_the_count_since_the_last_one()
    {
        _meter.Served("local");
        _meter.Served("local");
        _meter.Served("local");
        _clock.Advance(TimeSpan.FromSeconds(30));

        _meter.Served("local");

        _telemetry.Events.Where(e => e.Name == Served).Select(e => e.Metrics!["count"]).Should().Equal(1, 3);
        _logger.Informations.Should().HaveCount(2);
    }

    [Fact]
    public void Each_source_has_its_own_count()
    {
        _meter.Served("local");
        _meter.Served("redis");
        _meter.Served("redis");
        _clock.Advance(TimeSpan.FromSeconds(30));

        _meter.Served("redis");

        var events = _telemetry.Events.Where(e => e.Name == Served).Select(e => (Source: e.Properties!["source"], Count: e.Metrics!["count"])).ToList();
        events.Should().Equal(("local", 1d), ("redis", 1d), ("redis", 2d));
    }

    [Fact]
    public void Flushing_sends_the_count_still_pending_for_each_source()
    {
        _meter.Served("local");
        _meter.Served("local");
        _meter.Served("redis");
        _meter.Served("redis");
        _meter.Served("redis");

        _meter.Flush();
        _meter.Flush();

        var events = _telemetry.Events.Where(e => e.Name == Served).Select(e => (Source: e.Properties!["source"], Count: e.Metrics!["count"])).ToList();
        events.Should().BeEquivalentTo([("local", 1d), ("redis", 1d), ("local", 1d), ("redis", 2d)], "a second flush has nothing left to send");
    }

    [Fact]
    public async Task Concurrent_reads_lose_no_count()
    {
        const int Readers = 8;
        const int Reads = 1_000;
        using var start = new Barrier(Readers);
        var readers = Enumerable.Range(0, Readers).Select(_ => Task.Run(
            () =>
            {
                start.SignalAndWait(TestContext.Current.CancellationToken);
                for (var i = 0; i < Reads; i++)
                {
                    _meter.Served("local");
                }
            },
            TestContext.Current.CancellationToken)).ToArray();
        await Task.WhenAll(readers);
        _clock.Advance(TimeSpan.FromSeconds(30));

        _meter.Served("local");

        _telemetry.Events.Where(e => e.Name == Served).Sum(e => e.Metrics!["count"]).Should().Be((Readers * Reads) + 1);
    }
}
