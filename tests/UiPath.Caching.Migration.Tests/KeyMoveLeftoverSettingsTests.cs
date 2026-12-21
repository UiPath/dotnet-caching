using Microsoft.Extensions.Configuration;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests;

public class KeyMoveLeftoverSettingsTests
{
    [Fact]
    public void An_unset_section_tolerates_nothing_and_asks_for_a_TTL()
    {
        var settings = Read([]);

        settings.Should().Be(new KeyMoveLeftoverSettings());
        settings.Tolerates.Should().BeFalse();
        settings.MaxStandardKeys.Should().Be(0);
        settings.MaxStandardPercent.Should().Be(0);
        settings.RequireExpiry.Should().BeTrue();
        settings.LogKeyNames.Should().BeFalse();
    }

    [Fact]
    public void The_settings_bind_from_the_key_move_section_of_the_router()
    {
        var settings = Read(new Dictionary<string, string?>
        {
            ["MaxStandardKeys"] = "12",
            ["MaxStandardPercent"] = "2.5",
            ["RequireExpiry"] = "false",
            ["LogKeyNames"] = "true",
        });

        settings.Should().Be(new KeyMoveLeftoverSettings { MaxStandardKeys = 12, MaxStandardPercent = 2.5m, RequireExpiry = false, LogKeyNames = true });
        settings.Tolerates.Should().BeTrue();
    }

    [Fact]
    public void The_driver_options_carry_the_settings_and_keep_the_ones_a_setup_held_when_the_section_is_unset()
    {
        var held = new StageDriverOptions { Leftovers = new KeyMoveLeftoverSettings { MaxStandardKeys = 3 } };
        var section = Router(new Dictionary<string, string?> { ["MaxStandardPercent"] = "5" });
        var unset = Router([]);

        RouterServiceCollectionExtensions.ReadKeyMoveDriver(held, section, null).Leftovers.Should().Be(new KeyMoveLeftoverSettings { MaxStandardKeys = 3, MaxStandardPercent = 5 });
        RouterServiceCollectionExtensions.ReadKeyMoveDriver(held, unset, null).Leftovers.Should().BeSameAs(held.Leftovers);
        RouterServiceCollectionExtensions.ReadKeyMoveDriver(new StageDriverOptions(), unset, null).Leftovers.Tolerates.Should().BeFalse();
    }

    [Theory]
    [InlineData("MaxStandardKeys", "-1")]
    [InlineData("MaxStandardKeys", "100001")]
    [InlineData("MaxStandardPercent", "-0.1")]
    [InlineData("MaxStandardPercent", "100.5")]
    public void A_value_out_of_range_is_refused_with_the_path_of_the_section(string name, string value)
    {
        var act = () => Read(new Dictionary<string, string?> { [name] = value });

        act.Should().Throw<InvalidOperationException>().WithMessage("*KeyMove:Leftovers*MaxStandardKeys*MaxStandardPercent*");
    }

    [Theory]
    [InlineData("MaxStandardKeys", "many")]
    [InlineData("MaxStandardPercent", "half")]
    [InlineData("RequireExpiry", "maybe")]
    [InlineData("LogKeyNames", "2")]
    public void A_value_that_is_not_the_right_kind_of_text_is_refused(string name, string value)
    {
        var act = () => Read(new Dictionary<string, string?> { [name] = value });

        act.Should().Throw<InvalidOperationException>();
    }

    [Theory]
    [InlineData(0, 0, 1000, 0)]
    [InlineData(5, 0, 1000, 5)]
    [InlineData(0, 10, 1000, 100)]
    [InlineData(150, 10, 1000, 150)]
    [InlineData(5, 10, 1009, 100)]
    [InlineData(5, 10, 0, 5)]
    [InlineData(5, 10, -3, 5)]
    [InlineData(0, 100, 5_000_000, KeyMoveLeftoverSettings.TrackLimit)]
    public void The_cap_is_the_larger_of_the_count_and_the_rounded_down_percent_and_never_above_what_the_inventory_tracks(int count, double percent, long baseKeys, long expected)
    {
        var settings = new KeyMoveLeftoverSettings { MaxStandardKeys = count, MaxStandardPercent = (decimal)percent };

        settings.CapFor(baseKeys).Should().Be(expected);
    }

    [Theory]
    [InlineData("movable=10,short_ttl=3", "movable", 10)]
    [InlineData("movable=10,short_ttl=3", "short_ttl", 3)]
    [InlineData("movable=10,short_ttl=3", "duplicate", 0)]
    [InlineData("movable=10", "mov", 0)]
    [InlineData("none", "movable", 0)]
    [InlineData("in-place keys scanned", "movable", 0)]
    [InlineData("movable=x", "movable", 0)]
    public void The_dry_run_gives_the_count_of_a_class_or_zero(string summary, string name, long expected) =>
        new DryRunStamp(DateTimeOffset.UnixEpoch, 0, summary).Count(name).Should().Be(expected);

    [Fact]
    public void A_stamp_with_a_leader_carries_its_version_after_the_identity_and_one_without_none()
    {
        var stamp = new DryRunStamp(DateTimeOffset.UnixEpoch, 10, "movable=1", "id7");

        stamp.Encode().Should().Be($"0|10|movable=1|id7|{DryRunStamp.CurrentVersion}");
        DryRunStamp.TryParse(stamp.Encode()).Should().Be(stamp);
        new DryRunStamp(DateTimeOffset.UnixEpoch, 10, "movable=1").Encode().Should().Be("0|10|movable=1");
    }

    [Fact]
    public void A_stamp_an_older_leader_wrote_reads_as_version_one()
    {
        var stamp = DryRunStamp.TryParse("0|10|movable=1|id7")!;

        stamp.Version.Should().Be(1);
        stamp.LeaderStateId.Should().Be("id7");
    }

    [Theory]
    [InlineData("movable=1,distinct_source=1", true)]
    [InlineData("movable=1", false)]
    [InlineData("none", false)]
    public void The_stamp_tells_whether_its_report_dropped_repeated_scan_hits(string summary, bool expected) =>
        new DryRunStamp(DateTimeOffset.UnixEpoch, 0, summary).Has(DryRunStamp.DistinctSource).Should().Be(expected);

    [Fact]
    public void The_base_of_the_percent_is_the_keys_the_dry_run_found_to_copy_with_those_whose_standard_key_is_already_there() =>
        StartGates.KeyMoveBase(new DryRunStamp(DateTimeOffset.UnixEpoch, 0, "movable=70,duplicate=30,short_ttl=500")).Should().Be(100);

    private static KeyMoveLeftoverSettings Read(Dictionary<string, string?> leftovers) =>
        KeyMoveLeftoverConfiguration.Read(Router(leftovers), new KeyMoveLeftoverSettings());

    private static IConfigurationSection Router(Dictionary<string, string?> leftovers) =>
        new ConfigurationBuilder()
            .AddInMemoryCollection(leftovers.ToDictionary(pair => $"RouterCaching:KeyMove:Leftovers:{pair.Key}", pair => pair.Value))
            .Build()
            .GetSection("RouterCaching");
}
