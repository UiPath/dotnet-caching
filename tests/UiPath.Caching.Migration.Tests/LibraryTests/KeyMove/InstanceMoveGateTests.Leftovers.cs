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

        failure.Reason.Should().MatchRegex("^invalid=0,foreign_source_keys=1,in_place=1/0,in_place_no_ttl=0,base=0,listing=[0-9A-F]{64}$");
    }

    [Fact]
    public async Task A_cap_of_zero_refuses_one_leftover_inside_the_data_affix_as_an_invalid_key()
    {
        var inventory = Inventory() with { InPlaceLeftovers = Leftovers(1, invalid: 1) };

        var failure = (await CheckAsync(WithSource(Ready(), inventory))).Single(item => item.Gate == SourceInventoryGate);

        failure.Reason.Should().MatchRegex("^invalid=1,foreign_source_keys=0,in_place=1/0,in_place_no_ttl=0,base=0,listing=[0-9A-F]{64}$");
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
            failures.Should().ContainSingle().Which.Reason.Should().StartWith($"in_place_over_cap:in_place={leftovers}/{cap},in_place_no_ttl=0,base=0,caches=rows={leftovers},in_place_listing=");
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

        failure.Reason.Should().StartWith("invalid=2,foreign_source_keys=0,in_place=1/10,in_place_no_ttl=0,base=0,");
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
            failures.Single(failure => failure.Gate == SourceInventoryGate).Reason.Should().Contain($"in_place={leftovers}/{cap},in_place_no_ttl=0,base={movable},");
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
        alert.Detail.Should().Be("in_place=2/5,in_place_no_ttl=0,base=100,caches=rows=2,in_place_listing=" + inventory.InPlaceLeftovers.Digest);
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

    // The tester's key in both shapes: the old name inside the data affix reads as invalid=1, outside it as foreign_source_keys=1.
    [Theory]
    [InlineData(true, "invalid=1,foreign_source_keys=0,")]
    [InlineData(false, "invalid=0,foreign_source_keys=1,")]
    public async Task One_in_place_key_is_refused_with_a_cap_of_zero_and_tolerated_with_a_cap_of_one_in_both_shapes(bool insideTheDataAffix, string line)
    {
        var inventory = Inventory() with { InPlaceLeftovers = Leftovers(1, invalid: insideTheDataAffix ? 1 : 0) };

        var strict = await CheckAsync(WithSource(Ready(), inventory));
        var tolerant = await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxInPlaceKeys = 1 });

        strict.Should().ContainSingle().Which.Reason.Should().StartWith(line + "in_place=1/0,");
        tolerant.Should().BeEmpty();
    }

    [Fact]
    public async Task A_leftover_without_an_expiry_blocks_the_start_whatever_the_caps_say_and_shows_in_the_gate_line()
    {
        var inventory = Inventory(movable: 100) with { InPlaceLeftovers = Leftovers(3) with { NoTtlKeys = [Leftovers(3).Keys[1]] } };

        foreach (var settings in new[] { new InstanceMoveGateSettings { MaxInPlaceKeys = 10 }, new InstanceMoveGateSettings { MaxInPlacePercent = 100 }, new InstanceMoveGateSettings { MaxInPlaceKeys = 10, RequireExpiry = true } })
        {
            var failure = (await CheckAsync(WithSource(Ready(), inventory), settings)).Single(item => item.Gate == SourceInventoryGate);

            failure.Reason.Should().MatchRegex("^invalid=0,foreign_source_keys=0,in_place=3/(10|100),in_place_no_ttl=1,base=100,listing=");
        }
    }

    [Fact]
    public async Task A_leftover_without_an_expiry_is_tolerated_when_the_expiry_is_not_required_and_one_with_an_expiry_always_is()
    {
        var withoutExpiry = Inventory() with { InPlaceLeftovers = Leftovers(2) with { NoTtlKeys = Leftovers(2).Keys } };
        var withExpiry = Inventory() with { InPlaceLeftovers = Leftovers(2) };

        (await CheckAsync(WithSource(Ready(), withoutExpiry), new InstanceMoveGateSettings { MaxInPlaceKeys = 2, RequireExpiry = false })).Should().BeEmpty();
        (await CheckAsync(WithSource(Ready(), withExpiry), new InstanceMoveGateSettings { MaxInPlaceKeys = 2, RequireExpiry = true })).Should().BeEmpty();
        (await CheckAsync(WithSource(Ready(), withExpiry), new InstanceMoveGateSettings { MaxInPlaceKeys = 2 })).Should().BeEmpty("the expiry is required by default");
    }

    [Fact]
    public async Task With_a_cap_of_zero_the_expiry_adds_nothing_and_the_leftovers_read_as_before()
    {
        var inventory = Inventory() with { InPlaceLeftovers = Leftovers(1) with { NoTtlKeys = Leftovers(1).Keys } };
        var settings = new InstanceMoveGateSettings(1, Inventory(foreignSourceKeys: [.. Leftovers(1).Keys]).ForeignSourceKeyListingSha256);

        (await CheckAsync(WithSource(Ready(), inventory), settings)).Should().BeEmpty("the foreign key approval of a deployment that sets no leftover cap still holds");
    }

    [Fact]
    public async Task The_start_alert_names_the_first_twenty_tolerated_keys_in_sorted_order_only_when_asked()
    {
        var names = Enumerable.Range(1, 25).Select(number => $"app:rows:{number:D2}").Reverse().ToArray();
        var keys = names.Select(name => Convert.ToHexString(System.Text.Encoding.UTF8.GetBytes(name))).Order(StringComparer.Ordinal).ToArray();
        var inventory = Inventory() with { InPlaceLeftovers = new InstanceLeftovers(keys, [], new Dictionary<string, long> { ["rows"] = 25 }) };
        var input = WithSource(Ready(), inventory);

        var named = await InstanceMoveGates.BeforeStartAsync(WithViews(input with { Settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10) { MaxInPlaceKeys = 25, LogKeyNames = true } }), new StageDriverOptions(), Ct);
        var silent = await InstanceMoveGates.BeforeStartAsync(WithViews(input with { Settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10) { MaxInPlaceKeys = 25 } }), new StageDriverOptions(), Ct);

        var expected = Enumerable.Range(1, 20).Select(number => $"app:rows:{number:D2}");
        named.Leftovers!.Names.Should().Equal(expected);
        named.Leftovers.AlertFor(gatePassed: true, bound: true)!.Detail.Should().EndWith("keys=" + System.Text.Json.JsonSerializer.Serialize(expected));
        named.Leftovers.Detail.Should().NotContain("app:rows", "the refusal reason and the close alert never carry a name");
        silent.Leftovers!.Names.Should().BeNull();
        silent.Leftovers.AlertFor(gatePassed: true, bound: true)!.Detail.Should().NotContain("app:rows").And.NotContain("keys=");
    }

    [Fact]
    public async Task A_refused_start_never_carries_the_names_even_when_they_are_asked_for()
    {
        var inventory = Inventory() with { InPlaceLeftovers = Leftovers(3) };

        var failures = await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxInPlaceKeys = 1, LogKeyNames = true });

        failures.Should().ContainSingle().Which.Reason.Should().NotContain("keys=");
    }

    [Theory]
    [InlineData(0, 1, 1, false, false)]
    [InlineData(0, 1, 0, false, false)]
    [InlineData(0, 4, 4, false, false)]
    [InlineData(2, 3, 1, true, true)]
    [InlineData(2, 2, 1, true, false)]
    public async Task A_percent_cap_alone_keeps_the_close_from_failing_on_what_the_start_tolerated_even_when_the_data_has_drained(long keys, int leftovers, int invalid, bool capKnown, bool alerts)
    {
        var inventory = Inventory(movable: 0) with { InPlaceLeftovers = Leftovers(leftovers, invalid: invalid) };
        var input = CloseInput(inventory, new InstanceMoveGateSettings { MaxInPlaceKeys = keys, MaxInPlacePercent = 50 });

        var decision = await InstanceMoveGates.CloseDecisionAsync(input, Ct);

        decision.Failures.Should().BeEmpty("tolerance stays enabled while the percent is above zero, though 50% of a drained base is no key");
        decision.Leftovers!.CapKnown.Should().Be(capKnown, "a drained base leaves no cap to compare with unless a count cap says it, because the caps are not stored with the move");
        decision.Leftovers.AlertFor(gatePassed: true, bound: true)?.Code.Should().Be(alerts ? "instance_leftovers_grew" : null);
    }
    [Fact]
    public async Task The_close_with_no_cap_at_all_reads_the_leftovers_as_before_and_a_percent_cap_does_not_change_that_for_a_count_cap()
    {
        var inventory = Inventory(movable: 0) with { InPlaceLeftovers = Leftovers(1, invalid: 1) };

        (await InstanceMoveGates.CloseDecisionAsync(CloseInput(inventory, new InstanceMoveGateSettings()), Ct)).Failures.Should().ContainSingle();
        (await InstanceMoveGates.CloseDecisionAsync(CloseInput(inventory, new InstanceMoveGateSettings { MaxInPlaceKeys = 1 }), Ct)).Failures.Should().BeEmpty();
    }

    [Fact]
    public async Task The_percent_cap_counts_each_owned_key_once_when_the_inventory_counted_them_distinct()
    {
        var inventory = Inventory(movable: 100) with { DistinctMovable = 10, InPlaceLeftovers = Leftovers(6) };

        var failure = (await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxInPlacePercent = 50 })).Single(item => item.Gate == SourceInventoryGate);

        failure.Reason.Should().StartWith("in_place_over_cap:in_place=6/5,in_place_no_ttl=0,base=10,", "a SCAN repeat must not raise the cap");
    }

    [Fact]
    public async Task The_percent_cap_falls_back_to_the_movable_count_when_no_distinct_count_was_taken()
    {
        var inventory = Inventory(movable: 100) with { InPlaceLeftovers = Leftovers(6) };

        (await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxInPlacePercent = 50 })).Should().NotContain(failure => failure.Gate == SourceInventoryGate);
    }

    [Fact]
    public async Task A_foreign_listing_budget_of_zero_does_not_block_a_tolerated_leftover_that_no_foreign_key_accompanies()
    {
        var inventory = Inventory() with { InPlaceLeftovers = Leftovers(1) };

        (await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings(ForeignSourceKeyListingMaxBytes: 0) { MaxInPlaceKeys = 1 })).Should().BeEmpty();
    }

    [Fact]
    public async Task A_leftover_listing_that_outgrew_its_own_budget_is_diagnostic_and_blocks_neither_the_start_within_the_cap_nor_the_close()
    {
        var inventory = Inventory() with { InPlaceLeftovers = Leftovers(1) with { Unlisted = 2 } };
        var settings = new InstanceMoveGateSettings { MaxInPlaceKeys = 3 };

        (await CheckAsync(WithSource(Ready(), inventory), settings)).Should().BeEmpty("three leftovers are within a cap of three, listed or not");
        (await InstanceMoveGates.CloseDecisionAsync(CloseInput(inventory, settings), Ct)).Failures.Should().BeEmpty();
        (await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxInPlaceKeys = 2 })).Should().ContainSingle().Which.Reason.Should().StartWith("in_place_over_cap:in_place=3/2,");
    }

    [Theory]
    [InlineData(200, false)]
    [InlineData(300, true)]
    public async Task With_no_cap_the_foreign_keys_and_the_leftovers_that_read_as_foreign_share_one_listing_budget(long budget, bool passes)
    {
        var inventory = Inventory(foreignSourceKeys: ["BB0001"]) with { InPlaceLeftovers = Leftovers(1) };
        var settings = new InstanceMoveGateSettings(AllowedForeignSourceKeyCount: 2, AllowedForeignSourceKeyListingSha256: Inventory(foreignSourceKeys: ["AA0001", "BB0001"]).ForeignSourceKeyListingSha256, ForeignSourceKeyListingMaxBytes: budget);

        var failures = await CheckAsync(WithSource(Ready(), inventory), settings);

        if (passes)
        {
            failures.Should().BeEmpty();
        }
        else
        {
            failures.Should().Contain(failure => failure.Gate == SourceInventoryGate && failure.Reason == $"foreign_source_key_listing_budget_exceeded:limit_bytes={budget}");
        }
    }

    [Fact]
    public async Task With_no_cap_a_leftover_listing_that_dropped_names_cannot_fold_back_into_the_foreign_listing()
    {
        var inventory = Inventory(foreignSourceKeys: []) with { InPlaceLeftovers = Leftovers(1) with { Unlisted = 1 } };

        (await CheckAsync(WithSource(Ready(), inventory))).Should().Contain(failure => failure.Reason.StartsWith("foreign_source_key_listing_budget_exceeded", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_pending_transition_a_new_leader_resumes_reports_the_leftovers_its_recheck_found()
    {
        var report = new InstanceLeftoverReport(3, 2, 10, "D", new Dictionary<string, long> { ["rows"] = 3 }, true);
        var decision = new InstanceGateDecision([]) { Leftovers = report };
        var reported = new List<(string Group, InstanceGateDecision Decision)>();
        var recheck = StageDriver.Reporting((_, _, _) => Task.FromResult(decision), (group, found) => reported.Add((group, found)));

        var returned = await recheck("g1", PlannerKit.State(), Ct);

        returned.Should().BeSameAs(decision, "the recheck's decision is the one the transition uses");
        reported.Should().ContainSingle().Which.Should().Be(("g1", decision));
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
