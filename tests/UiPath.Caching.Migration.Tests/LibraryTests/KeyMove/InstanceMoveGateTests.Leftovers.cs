using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Leftover in-place keys of the moved caches: kept on the source up to a cap, and counted as invalid or foreign when the cap is zero.
public sealed partial class InstanceMoveGateTests
{
    private const string SourceInventoryGate = "instance.source_inventory";

    [Fact]
    public async Task A_cap_of_zero_refuses_one_leftover_outside_the_data_affix_as_a_foreign_key()
    {
        var inventory = Inventory() with { InPlaceLeftovers = Leftovers(1) };

        var failure = (await CheckAsync(WithSource(Ready(), inventory))).Single(item => item.Gate == SourceInventoryGate);

        failure.Reason.Should().MatchRegex("^invalid=0,foreign_source_keys=1,in_place=1/0,listing=[0-9A-F]{64}$");
    }

    [Fact]
    public async Task A_cap_of_zero_refuses_one_leftover_inside_the_data_affix_as_an_invalid_key()
    {
        var inventory = Inventory() with { InPlaceLeftovers = Leftovers(1, invalid: 1) };

        var failure = (await CheckAsync(WithSource(Ready(), inventory))).Single(item => item.Gate == SourceInventoryGate);

        failure.Reason.Should().MatchRegex("^invalid=1,foreign_source_keys=0,in_place=1/0,listing=[0-9A-F]{64}$");
    }

    [Fact]
    public async Task A_cap_of_zero_keeps_the_operators_exact_listing_approval_working_for_a_leftover_outside_the_data_affix()
    {
        var leftovers = Leftovers(1);
        var counted = Inventory(foreignSourceKeys: [.. leftovers.Keys]);
        var inventory = Inventory() with { InPlaceLeftovers = leftovers };
        var settings = new InstanceMoveGateSettings(1, counted.ForeignSourceKeyListingSha256);

        (await CheckAsync(WithSource(Ready(), inventory), settings)).Should().BeEmpty("the approval named the key before the class existed, and a cap of zero reads it as it was");
    }

    [Theory]
    [InlineData(0, 3, true)]
    [InlineData(1, 3, true)]
    [InlineData(3, 3, true)]
    [InlineData(4, 3, false)]
    [InlineData(1, 1, true)]
    [InlineData(2, 1, false)]
    public async Task A_count_cap_passes_up_to_the_cap_and_refuses_one_above_it_with_its_own_reason(int leftovers, long cap, bool passes)
    {
        var inventory = Inventory() with { InPlaceLeftovers = Leftovers(leftovers, invalid: leftovers / 2) };

        var failures = await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxInPlaceKeys = cap });

        if (passes)
        {
            failures.Should().BeEmpty();
        }
        else
        {
            failures.Should().ContainSingle().Which.Reason.Should().StartWith($"in_place_over_cap:in_place={leftovers}/{cap},base=0,caches=rows={leftovers},in_place_listing=");
        }
    }

    [Fact]
    public async Task A_leftover_within_the_cap_adds_nothing_to_invalid_or_to_the_foreign_listing_the_operator_approved()
    {
        var inventory = Inventory() with { InPlaceLeftovers = Leftovers(2, invalid: 1) };

        (await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxInPlaceKeys = 2 })).Should().BeEmpty();
        (await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings(1, new string('A', 64)) { MaxInPlaceKeys = 2 }))
            .Should().ContainSingle(failure => failure.Gate == SourceInventoryGate, "an approval that counted a leftover as foreign no longer matches once a cap tolerates it");
    }

    [Fact]
    public async Task Invalid_keys_still_refuse_the_start_beside_leftovers_within_the_cap()
    {
        var inventory = Inventory() with { InPlaceLeftovers = Leftovers(1), Invalid = 2 };

        var failure = (await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxInPlaceKeys = 10, MaxInPlacePercent = 100 })).Single(item => item.Gate == SourceInventoryGate);

        failure.Reason.Should().StartWith("invalid=2,foreign_source_keys=0,in_place=1/10,");
    }

    [Theory]
    [InlineData(1000, 0, 5, 50, 50, true)]
    [InlineData(1000, 0, 5, 50, 51, false)]
    [InlineData(1000, 10, 5, 50, 50, true)]
    [InlineData(1000, 80, 5, 80, 80, true)]
    [InlineData(1000, 80, 5, 80, 81, false)]
    [InlineData(1000, 0, 0.5, 5, 5, true)]
    [InlineData(1000, 0, 0.5, 5, 6, false)]
    [InlineData(0, 0, 50, 0, 1, false)]
    [InlineData(0, 4, 50, 4, 4, true)]
    public async Task The_percent_of_the_movable_keys_and_the_count_cap_apply_as_the_larger_of_the_two(long movable, long keys, double percent, long cap, int leftovers, bool passes)
    {
        var inventory = Inventory(movable: movable) with { InPlaceLeftovers = Leftovers(leftovers) };
        var settings = new InstanceMoveGateSettings { MaxInPlaceKeys = keys, MaxInPlacePercent = (decimal)percent };

        var failures = await CheckAsync(WithSource(Ready(), inventory), settings);

        failures.Any(failure => failure.Gate == SourceInventoryGate).Should().Be(!passes);
        if (!passes && cap > 0)
        {
            failures.Single(failure => failure.Gate == SourceInventoryGate).Reason.Should().Contain($"in_place={leftovers}/{cap},base={movable},");
        }
    }

    [Theory]
    [InlineData(-1, 0)]
    [InlineData(0, -1)]
    [InlineData(0, 101)]
    public async Task Invalid_leftover_settings_refuse_the_start_before_any_inventory_is_read(long keys, double percent)
    {
        var settings = new InstanceMoveGateSettings { MaxInPlaceKeys = keys, MaxInPlacePercent = (decimal)percent };

        var failures = await CheckAsync(Ready(), settings);

        failures.Should().ContainSingle().Which.Reason.Should().Be("invalid_leftover_settings");
    }

    [Fact]
    public async Task A_start_reports_what_it_leaves_behind_with_counts_and_a_digest_and_no_key_name()
    {
        var inventory = Inventory(movable: 100) with { InPlaceLeftovers = Leftovers(2) };
        var input = WithSource(Ready(), inventory) with { Settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10) { MaxInPlaceKeys = 5 } };

        var decision = await InstanceMoveGates.BeforeStartAsync(WithViews(input), new StageDriverOptions(), Ct);

        var report = decision.Leftovers!;
        (report.InPlace, report.Cap, report.Movable).Should().Be((2L, 5L, 100L));
        decision.Failures.Where(failure => failure.Gate == SourceInventoryGate).Should().BeEmpty();
        var alert = report.AlertFor(gatePassed: true, bound: true)!;
        alert.Code.Should().Be("instance_leftovers_tolerated");
        alert.Detail.Should().Be("in_place=2/5,base=100,caches=rows=2,in_place_listing=" + inventory.InPlaceLeftovers.Digest);
        foreach (var key in inventory.InPlaceLeftovers.Keys)
        {
            alert.Detail.Should().NotContain(key);
        }
    }

    [Fact]
    public async Task A_start_with_nothing_left_behind_reports_no_alert()
    {
        var decision = await InstanceMoveGates.BeforeStartAsync(WithViews(Ready()), new StageDriverOptions(), Ct);

        decision.Leftovers!.AlertFor(gatePassed: true, bound: true).Should().BeNull();
    }

    [Theory]
    [InlineData(false, 5, 3, true, true, null)]
    [InlineData(false, 3, 3, true, true, "instance_leftovers_tolerated")]
    [InlineData(false, 3, 3, false, true, null)]
    [InlineData(false, 3, 3, true, false, null)]
    [InlineData(false, 4, 3, true, true, null)]
    [InlineData(true, 4, 3, false, false, "instance_leftovers_grew")]
    [InlineData(true, 3, 3, true, true, null)]
    [InlineData(true, 1, 0, true, true, "instance_leftovers_grew")]
    [InlineData(true, 0, 0, true, true, null)]
    public void The_report_raises_the_start_alert_only_for_a_passing_bound_start_and_the_close_alert_only_past_the_cap(bool atClose, long keys, long cap, bool gatePassed, bool bound, string? code)
    {
        var report = new InstanceLeftoverReport(keys, cap, 10, "D", new Dictionary<string, long> { ["rows"] = keys }, atClose);

        report.AlertFor(gatePassed, bound)?.Code.Should().Be(code);
        (report.AlertFor(gatePassed, bound) is null).Should().Be(code is null);
    }

    [Theory]
    [InlineData(2, 2, false)]
    [InlineData(3, 2, true)]
    public async Task The_close_alerts_when_the_leftovers_grow_past_the_cap_and_never_fails_on_them(int leftovers, long cap, bool alerts)
    {
        var input = CloseInput(Inventory() with { InPlaceLeftovers = Leftovers(leftovers, invalid: leftovers) }, new InstanceMoveGateSettings { MaxInPlaceKeys = cap });

        var decision = await InstanceMoveGates.CloseDecisionAsync(input, Ct);

        decision.Failures.Should().BeEmpty("a tolerated leftover under the data affix is no invalid key at the close, and growth only alerts");
        decision.Leftovers!.AtClose.Should().BeTrue();
        decision.Leftovers.InPlace.Should().Be(leftovers);
        decision.Leftovers.Cap.Should().Be(cap);
        decision.Leftovers.AlertFor(gatePassed: true, bound: true)?.Code.Should().Be(alerts ? "instance_leftovers_grew" : null);
    }

    [Fact]
    public async Task The_close_keeps_failing_on_a_leftover_under_the_data_affix_when_the_cap_is_zero_as_it_did_before()
    {
        var input = CloseInput(Inventory() with { InPlaceLeftovers = Leftovers(1, invalid: 1) }, new InstanceMoveGateSettings());

        var decision = await InstanceMoveGates.CloseDecisionAsync(input, Ct);

        decision.Failures.Should().ContainSingle(failure => failure.Reason == "unclassified_source_residue");
        decision.Leftovers!.AlertFor(gatePassed: false, bound: true)!.Code.Should().Be("instance_leftovers_grew", "the leftover is past a cap of zero");
    }

    [Fact]
    public async Task The_close_does_not_read_a_leftover_outside_the_data_affix_as_a_failure_even_with_a_cap_of_zero()
    {
        var input = CloseInput(Inventory() with { InPlaceLeftovers = Leftovers(1) }, new InstanceMoveGateSettings());

        (await InstanceMoveGates.CloseDecisionAsync(input, Ct)).Failures.Should().BeEmpty("the close never read the foreign listing");
    }

    private static InstanceMoveGateInput CloseInput(InstanceInventory inventory, InstanceMoveGateSettings settings)
    {
        var input = WithSource(Ready(), inventory);
        var state = PlannerKit.State(KeyMoveStates.Copied, residue: new Dictionary<string, long> { ["a"] = 0 });
        return input with { Start = input.Start with { State = state }, Settings = settings with { CapacityReserveBytes = input.Settings.CapacityReserveBytes } };
    }

    private static InstanceLeftovers Leftovers(int count, int invalid = 0)
    {
        var keys = Enumerable.Range(1, count).Select(number => $"AA{number:X4}").ToArray();
        return new InstanceLeftovers(keys, [.. keys.Take(invalid)], new Dictionary<string, long> { ["rows"] = count });
    }
}
