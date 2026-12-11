using System.Diagnostics.Metrics;
using System.Reflection;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests;

public sealed class TelemetryTests : RouterTestBase
{
    [Fact]
    public async Task Counters_carry_the_cache_group_path_and_reason()
    {
        using var meters = new MeterCollector(CacheName);
        var node = NewNode();

        await node.Cache.GetOrAddAsync("k", _ => Task.FromResult<Item?>(new Item("v")), default, Ct);
        await node.Cache.GetOrAddAsync("k", _ => Task.FromResult<Item?>(new Item("v")), default, Ct);
        await node.Cache.GetOrAddAsync("k", _ => Task.FromResult<Item?>(new Item("v")), default, Ct);

        meters.Count(RouterTelemetry.RouterMiss).Should().Be(1);
        meters.Count(RouterTelemetry.RouterFactoryRuns).Should().Be(1);
        meters.Count(RouterTelemetry.RouterRedisHit).Should().Be(1);
        meters.Count(RouterTelemetry.RouterLocalHit).Should().Be(1);
        meters.Count(RouterTelemetry.RouterMiss, "group", "g").Should().Be(1);
        meters.Count(RouterTelemetry.RouterMiss, "path", "library").Should().Be(1);
        meters.Count(RouterTelemetry.RouterMiss, "path_reason", "flag").Should().Be(1);
    }

    [Fact]
    public async Task A_hit_and_a_write_outside_a_move_leave_the_move_progress_instruments_untouched()
    {
        using var meters = new MeterCollector(CacheName);
        using var progress = new ProgressReader("cache", CacheName);
        var node = NewNode();

        await node.Cache.SetAsync("k", new Item("v"), default, Ct);
        await node.Cache.GetOrAddAsync("k", _ => Task.FromResult<Item?>(new Item("v")), default, Ct);

        meters.Count(RouterTelemetry.RouterRedisHit).Should().Be(1);
        meters.Count(RouterTelemetry.KeyMoveKeysMoved).Should().Be(0);
        progress.Observe().Should().BeEmpty();
        progress.Measured.Should().BeEmpty();
    }

    [Fact]
    public void The_router_meter_carries_the_library_version()
    {
        var expected = typeof(RouterTelemetry).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
        RouterTelemetry.AddMoverUnits(0, "version-probe");
        var versions = new System.Collections.Concurrent.ConcurrentQueue<string?>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, _) =>
            {
                if (instrument.Meter.Name == RouterTelemetry.MeterName)
                {
                    versions.Enqueue(instrument.Meter.Version);
                }
            },
        };
        listener.Start();

        expected.Should().NotBeNullOrEmpty();
        versions.Should().NotBeEmpty().And.OnlyContain(version => version == expected);
    }

    [Fact]
    public async Task An_unknown_write_counts_a_pending_mutation()
    {
        using var meters = new MeterCollector(CacheName);
        var node = NewNode();
        node.LibraryBackend.WriteOutcome = WriteOutcome.Unknown;

        await node.Cache.SetAsync("k", new Item("v"), default, Ct);

        meters.Count(RouterTelemetry.RouterPending).Should().Be(1);
    }
}
