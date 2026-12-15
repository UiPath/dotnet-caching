using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Reflection;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class KeyMoveTelemetryVersionTests
{
    [Fact]
    public void The_key_move_meter_carries_the_version_of_its_package()
    {
        var expected = typeof(KeyMoveTelemetry).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
        KeyMoveTelemetry.RecordStageDuration("version-probe", "off", "none", TimeSpan.Zero);
        var meters = new ConcurrentQueue<(string Name, string? Version)>();
        using var meterListener = new MeterListener
        {
            InstrumentPublished = (instrument, _) => meters.Enqueue((instrument.Meter.Name, instrument.Meter.Version)),
        };
        meterListener.Start();

        expected.Should().NotBeNullOrEmpty();
        meters.Where(m => m.Name == KeyMoveTelemetry.MeterName).Should().NotBeEmpty().And.OnlyContain(m => m.Version == expected);
    }
}
