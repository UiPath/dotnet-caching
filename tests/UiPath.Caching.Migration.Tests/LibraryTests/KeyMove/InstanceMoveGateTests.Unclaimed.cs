using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Unclaimed keys under the data affix: kept on the source up to a cap, and counted as invalid when the cap is zero. They have caps of their own, beside those of the in-place keys.
public sealed partial class InstanceMoveGateTests
{
    [Fact]
    public async Task A_cap_of_zero_refuses_one_unclaimed_leftover_as_an_invalid_key()
    {
        var inventory = Inventory() with { UnclaimedLeftovers = Leftovers(1, invalid: 1) };

        var failure = (await CheckAsync(WithSource(Ready(), inventory))).Single(item => item.Gate == SourceInventoryGate);

        failure.Reason.Should().MatchRegex("^invalid=1,foreign_source_keys=0,in_place=0/0,in_place_no_ttl=0,unclaimed=1/0,unclaimed_no_ttl=0,base=0,listing=[0-9A-F]{64}$");
    }

    [Theory]
    [InlineData(0, 3, true)]
    [InlineData(1, 3, true)]
    [InlineData(3, 3, true)]
    [InlineData(4, 3, false)]
    [InlineData(1, 1, true)]
    [InlineData(2, 1, false)]
    public async Task A_count_cap_passes_up_to_the_cap_and_refuses_one_above_it_with_its_own_reason_for_unclaimed_keys(int leftovers, long cap, bool passes)
    {
        var inventory = Inventory() with { UnclaimedLeftovers = Leftovers(leftovers, invalid: leftovers) };

        var failures = await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxUnclaimedKeys = cap });

        if (passes)
        {
            failures.Should().BeEmpty();
        }
        else
        {
            failures.Should().ContainSingle().Which.Reason.Should().StartWith($"unclaimed_over_cap:in_place=0/0,in_place_no_ttl=0,unclaimed={leftovers}/{cap},unclaimed_no_ttl=0,base=0,caches=,in_place_listing=");
        }
    }

    [Fact]
    public async Task An_unclaimed_cap_tolerates_no_in_place_leftover_and_an_in_place_cap_tolerates_no_unclaimed_one()
    {
        var unclaimed = Inventory() with { UnclaimedLeftovers = Leftovers(1, invalid: 1) };
        var inPlace = Inventory() with { InPlaceLeftovers = Leftovers(1, invalid: 1) };

        var unclaimedUnderInPlaceCap = await CheckAsync(WithSource(Ready(), unclaimed), new InstanceMoveGateSettings { MaxInPlaceKeys = 5 });
        var inPlaceUnderUnclaimedCap = await CheckAsync(WithSource(Ready(), inPlace), new InstanceMoveGateSettings { MaxUnclaimedKeys = 5 });

        unclaimedUnderInPlaceCap.Should().ContainSingle().Which.Reason.Should().StartWith("invalid=1,foreign_source_keys=0,in_place=0/5,in_place_no_ttl=0,unclaimed=1/0,");
        inPlaceUnderUnclaimedCap.Should().ContainSingle().Which.Reason.Should().StartWith("invalid=1,foreign_source_keys=0,in_place=1/0,in_place_no_ttl=0,unclaimed=0/5,");
    }

    [Fact]
    public async Task Both_kinds_over_their_own_caps_are_refused_each_with_its_own_reason()
    {
        var inventory = Inventory() with { InPlaceLeftovers = Leftovers(3), UnclaimedLeftovers = Leftovers(3, invalid: 3) };

        var failures = await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxInPlaceKeys = 2, MaxUnclaimedKeys = 2 });

        failures.Select(failure => failure.Reason.Split(':')[0]).Should().Equal("in_place_over_cap", "unclaimed_over_cap");
    }

    [Fact]
    public async Task An_unclaimed_leftover_within_the_cap_adds_nothing_to_invalid_or_to_the_foreign_listing_the_operator_approved()
    {
        var inventory = Inventory() with { UnclaimedLeftovers = Leftovers(2, invalid: 2) };

        (await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxUnclaimedKeys = 2 })).Should().BeEmpty();
        var approved = Inventory(foreignSourceKeys: ["AA"]);
        (await CheckAsync(WithSource(Ready(), approved with { UnclaimedLeftovers = inventory.UnclaimedLeftovers }), new InstanceMoveGateSettings(1, approved.ForeignSourceKeyListingSha256) { MaxUnclaimedKeys = 2 })).Should().BeEmpty("the approval names the foreign key alone");
        (await CheckAsync(WithSource(Ready(), approved with { UnclaimedLeftovers = inventory.UnclaimedLeftovers }), new InstanceMoveGateSettings(1, new string('A', 64)) { MaxUnclaimedKeys = 2 }))
            .Should().ContainSingle(failure => failure.Gate == SourceInventoryGate, "a foreign key still needs the exact count and digest");
    }

    [Fact]
    public async Task Invalid_keys_still_refuse_the_start_beside_unclaimed_leftovers_within_the_cap()
    {
        var inventory = Inventory() with { UnclaimedLeftovers = Leftovers(1, invalid: 1), Invalid = 2 };

        var failure = (await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxUnclaimedKeys = 10, MaxUnclaimedPercent = 100 })).Single(item => item.Gate == SourceInventoryGate);

        failure.Reason.Should().StartWith("invalid=2,foreign_source_keys=0,in_place=0/0,in_place_no_ttl=0,unclaimed=1/10,");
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
    public async Task The_percent_of_the_movable_keys_and_the_count_cap_apply_as_the_larger_of_the_two_for_unclaimed_keys(long movable, long keys, double percent, long cap, int leftovers, bool passes)
    {
        var inventory = Inventory(movable: movable) with { UnclaimedLeftovers = Leftovers(leftovers, invalid: leftovers) };
        var settings = new InstanceMoveGateSettings { MaxUnclaimedKeys = keys, MaxUnclaimedPercent = (decimal)percent };

        var failures = await CheckAsync(WithSource(Ready(), inventory), settings);

        failures.Any(failure => failure.Gate == SourceInventoryGate).Should().Be(!passes);
        if (!passes && cap > 0)
        {
            failures.Single(failure => failure.Gate == SourceInventoryGate).Reason.Should().Contain($"unclaimed={leftovers}/{cap},unclaimed_no_ttl=0,base={movable},");
        }
    }

    [Fact]
    public async Task The_unclaimed_percent_counts_each_owned_key_once_when_the_inventory_counted_them_distinct()
    {
        var inventory = Inventory(movable: 100) with { DistinctMovable = 10, UnclaimedLeftovers = Leftovers(6, invalid: 6) };

        var failure = (await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxUnclaimedPercent = 50 })).Single(item => item.Gate == SourceInventoryGate);

        failure.Reason.Should().StartWith("unclaimed_over_cap:in_place=0/0,in_place_no_ttl=0,unclaimed=6/5,unclaimed_no_ttl=0,base=10,", "a SCAN repeat must not raise the cap");
    }

    [Theory]
    [InlineData(-1, 0)]
    [InlineData(0, -1)]
    [InlineData(0, 101)]
    public async Task Invalid_unclaimed_settings_refuse_the_start_before_any_inventory_is_read(long keys, double percent)
    {
        var settings = new InstanceMoveGateSettings { MaxUnclaimedKeys = keys, MaxUnclaimedPercent = (decimal)percent };

        var failures = await CheckAsync(Ready(), settings);

        failures.Should().ContainSingle().Which.Reason.Should().Be("invalid_leftover_settings");
    }

    [Fact]
    public async Task An_unclaimed_leftover_without_an_expiry_blocks_the_start_whatever_the_caps_say_and_shows_in_the_gate_line()
    {
        var inventory = Inventory(movable: 100) with { UnclaimedLeftovers = Leftovers(3, invalid: 3) with { NoTtlKeys = [Leftovers(3).Keys[1]] } };

        foreach (var settings in new[] { new InstanceMoveGateSettings { MaxUnclaimedKeys = 10 }, new InstanceMoveGateSettings { MaxUnclaimedPercent = 100 }, new InstanceMoveGateSettings { MaxUnclaimedKeys = 10, RequireExpiry = true } })
        {
            var failure = (await CheckAsync(WithSource(Ready(), inventory), settings)).Single(item => item.Gate == SourceInventoryGate);

            failure.Reason.Should().MatchRegex("^invalid=0,foreign_source_keys=0,in_place=0/0,in_place_no_ttl=0,unclaimed=3/(10|100),unclaimed_no_ttl=1,base=100,listing=");
        }
    }

    [Fact]
    public async Task An_unclaimed_leftover_without_an_expiry_is_tolerated_when_the_expiry_is_not_required_and_one_with_an_expiry_always_is()
    {
        var withoutExpiry = Inventory() with { UnclaimedLeftovers = Leftovers(2, invalid: 2) with { NoTtlKeys = Leftovers(2).Keys } };
        var withExpiry = Inventory() with { UnclaimedLeftovers = Leftovers(2, invalid: 2) };

        (await CheckAsync(WithSource(Ready(), withoutExpiry), new InstanceMoveGateSettings { MaxUnclaimedKeys = 2, RequireExpiry = false })).Should().BeEmpty();
        (await CheckAsync(WithSource(Ready(), withExpiry), new InstanceMoveGateSettings { MaxUnclaimedKeys = 2, RequireExpiry = true })).Should().BeEmpty();
        (await CheckAsync(WithSource(Ready(), withExpiry), new InstanceMoveGateSettings { MaxUnclaimedKeys = 2 })).Should().BeEmpty("the expiry is required by default");
    }

    [Fact]
    public async Task With_a_cap_of_zero_the_expiry_adds_nothing_and_an_unclaimed_leftover_reads_as_the_invalid_key_it_was()
    {
        var inventory = Inventory() with { UnclaimedLeftovers = Leftovers(1, invalid: 1) with { NoTtlKeys = Leftovers(1).Keys } };

        var failure = (await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxInPlaceKeys = 3 })).Single(item => item.Gate == SourceInventoryGate);

        failure.Reason.Should().StartWith("invalid=1,", "an in-place cap tolerates no unclaimed key, and an expiry is asked of the tolerated kind only");
    }

    [Fact]
    public async Task The_start_reads_each_kind_as_before_only_when_no_cap_tolerates_it_and_counts_distinct_keys_when_either_percent_is_set()
    {
        var seen = new List<GateInventoryRead>();
        var ready = Ready();
        var input = ready with
        {
            Source = ready.Source with { Inventory = (_, request, _) => { seen.Add(request); return Task.FromResult((Inventory(), false)); } },
        };

        foreach (var settings in new[]
        {
            new InstanceMoveGateSettings(CapacityReserveBytes: 10),
            new InstanceMoveGateSettings(CapacityReserveBytes: 10) { MaxInPlaceKeys = 1 },
            new InstanceMoveGateSettings(CapacityReserveBytes: 10) { MaxUnclaimedKeys = 1 },
            new InstanceMoveGateSettings(CapacityReserveBytes: 10) { MaxUnclaimedPercent = 5 },
        })
        {
            await InstanceMoveGates.BeforeStartAsync(WithViews(input with { Settings = settings }), new StageDriverOptions(), Ct);
        }

        seen.Select(request => (request.InPlaceAsBefore, request.UnclaimedAsBefore, request.DistinctMovable)).Distinct().Should().BeEquivalentTo(
        [
            (true, true, false),
            (false, true, false),
            (true, false, false),
            (true, false, true),
        ]);
        new GateInventoryRead(true).Shape.Should().NotBe(new GateInventoryRead(true, UnclaimedAsBefore: true).Shape, "the two reads do not share a cache entry");
    }

    [Fact]
    public async Task A_start_reports_the_unclaimed_leftovers_it_leaves_behind_with_counts_and_a_digest_and_no_key_name()
    {
        var inventory = Inventory(movable: 100) with { UnclaimedLeftovers = Leftovers(2, invalid: 2) };
        var input = WithSource(Ready(), inventory) with { Settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10) { MaxUnclaimedKeys = 5 } };

        var decision = await InstanceMoveGates.BeforeStartAsync(WithViews(input), new StageDriverOptions(), Ct);

        var report = decision.Leftovers!;
        (report.Unclaimed, report.UnclaimedCap, report.Movable, report.InPlace).Should().Be((2L, 5L, 100L, 0L));
        decision.Failures.Where(failure => failure.Gate == SourceInventoryGate).Should().BeEmpty();
        var alert = report.AlertFor(gatePassed: true, bound: true)!;
        alert.Code.Should().Be("instance_leftovers_tolerated");
        alert.Detail.Should().Be("in_place=0/0,in_place_no_ttl=0,unclaimed=2/5,unclaimed_no_ttl=0,base=100,caches=,in_place_listing=" + InstanceLeftovers.None.Digest + ",unclaimed_listing=" + inventory.UnclaimedLeftovers.Digest);
        foreach (var key in inventory.UnclaimedLeftovers.Keys)
        {
            alert.Detail.Should().NotContain(key);
        }
    }

    [Fact]
    public async Task A_start_with_no_unclaimed_leftover_tells_nothing_of_a_listing()
    {
        var input = WithSource(Ready(), Inventory(movable: 10) with { InPlaceLeftovers = Leftovers(1) }) with { Settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10) { MaxInPlaceKeys = 5, MaxUnclaimedKeys = 5 } };

        var decision = await InstanceMoveGates.BeforeStartAsync(WithViews(input), new StageDriverOptions(), Ct);

        decision.Leftovers!.AlertFor(gatePassed: true, bound: true)!.Detail.Should().NotContain("unclaimed_listing").And.StartWith("in_place=1/5,in_place_no_ttl=0,unclaimed=0/5,unclaimed_no_ttl=0,base=10,");
    }

    [Theory]
    [InlineData(false, 0, 0, 0, 3, true, null)]
    [InlineData(false, 0, 0, 2, 3, true, "instance_leftovers_tolerated")]
    [InlineData(false, 0, 0, 3, 3, true, "instance_leftovers_tolerated")]
    [InlineData(false, 0, 0, 2, 3, false, null)]
    [InlineData(false, 0, 0, 4, 3, false, null)]
    [InlineData(true, 0, 0, 4, 3, false, "instance_leftovers_grew")]
    [InlineData(true, 0, 0, 3, 3, true, null)]
    [InlineData(true, 0, 0, 1, 0, true, null)]
    [InlineData(true, 4, 3, 0, 0, false, "instance_leftovers_grew")]
    public void The_report_raises_the_start_alert_for_either_kind_within_its_cap_and_the_close_alert_for_either_kind_past_its_cap(bool atClose, long inPlace, long inPlaceCap, long unclaimed, long unclaimedCap, bool gatePassed, string? code)
    {
        var report = new InstanceLeftoverReport(inPlace, inPlaceCap, 10, "D", new Dictionary<string, long>(), atClose) { Unclaimed = unclaimed, UnclaimedCap = unclaimedCap };

        report.AlertFor(gatePassed, bound: true)?.Code.Should().Be(code);
        (report.AlertFor(gatePassed, bound: true) is null).Should().Be(code is null);
    }

    [Theory]
    [InlineData(2, 2, false)]
    [InlineData(3, 2, true)]
    public async Task The_close_alerts_when_the_unclaimed_leftovers_grow_past_the_cap_and_never_fails_on_them(int leftovers, long cap, bool alerts)
    {
        var input = AsTheReaderAnswers(CloseInput(Inventory() with { UnclaimedLeftovers = Leftovers(leftovers, invalid: leftovers) }, new InstanceMoveGateSettings { MaxUnclaimedKeys = cap }));

        var decision = await InstanceMoveGates.CloseDecisionAsync(input, Ct);

        decision.Failures.Should().BeEmpty("with a cap above zero an unclaimed leftover is no invalid key at the close, and growth only alerts");
        decision.Leftovers!.AtClose.Should().BeTrue();
        (decision.Leftovers.Unclaimed, decision.Leftovers.UnclaimedCap).Should().Be((leftovers, cap));
        decision.Leftovers.AlertFor(gatePassed: true, bound: true)?.Code.Should().Be(alerts ? "instance_leftovers_grew" : null);
    }

    [Theory]
    [InlineData(0, 0, 1, true, false)]
    [InlineData(0, 0, 2, true, false)]
    [InlineData(0, 50, 1, false, false)]
    [InlineData(0, 50, 4, false, false)]
    [InlineData(2, 50, 3, false, true)]
    [InlineData(2, 50, 2, false, false)]
    public async Task The_close_reads_unclaimed_keys_with_its_leaders_caps_so_that_with_both_at_zero_they_are_invalid_and_otherwise_never_refused(long keys, decimal percent, int leftovers, bool refused, bool alerts)
    {
        var inventory = Inventory(movable: 0) with { UnclaimedLeftovers = Leftovers(leftovers, invalid: leftovers) };
        var input = AsTheReaderAnswers(CloseInput(inventory, new InstanceMoveGateSettings { MaxUnclaimedKeys = keys, MaxUnclaimedPercent = percent }));

        var decision = await InstanceMoveGates.CloseDecisionAsync(input, Ct);

        if (refused)
        {
            decision.Failures.Should().Contain(new GateFailure(KeyMoveGateIds.CloseInventory, "unclassified_source_residue"), "with no cap an unclaimed key written after the start is the invalid key it is on main, and the source is not retired over it");
            decision.Leftovers!.Unclaimed.Should().Be(0, "it is counted as invalid, not as a tolerated leftover");
        }
        else
        {
            decision.Failures.Should().BeEmpty("a cap above zero tolerates the kind at the close, even a percent cap whose data has drained");
        }

        decision.Leftovers!.AlertFor(gatePassed: true, bound: true)?.Code.Should().Be(alerts ? "instance_leftovers_grew" : null);
    }

    [Fact]
    public async Task The_close_asks_the_reader_for_unclaimed_keys_as_before_only_when_both_unclaimed_caps_are_zero_and_leaves_the_in_place_kind_to_its_leftover_rule()
    {
        var seen = new List<GateInventoryRead>();
        foreach (var settings in new[] { new InstanceMoveGateSettings(), new InstanceMoveGateSettings { MaxInPlaceKeys = 1 }, new InstanceMoveGateSettings { MaxUnclaimedKeys = 1 }, new InstanceMoveGateSettings { MaxUnclaimedPercent = 5 } })
        {
            var input = CloseInput(Inventory(), settings);
            input = input with { Source = input.Source with { Inventory = (_, request, _) => { seen.Add(request); return Task.FromResult((Inventory(), false)); } } };
            await InstanceMoveGates.CloseDecisionAsync(input, Ct);
        }

        seen.Select(request => (request.UnclaimedAsBefore, request.InPlaceAsBefore, request.DistinctMovable)).Should().Equal((true, false, false), (true, false, false), (false, false, false), (false, false, true));
    }
    [Theory]
    [InlineData(1, true)]
    [InlineData(0, false)]
    public async Task A_replacement_leader_resumes_a_pending_close_of_a_move_that_started_with_a_tolerated_unclaimed_leftover_only_with_an_unclaimed_cap(long keys, bool resumes)
    {
        var input = WithOwnClaims(Ready());
        var copied = PlannerKit.State(KeyMoveStates.Copied, nPop: 1, claim: OwnToken, residue: new Dictionary<string, long> { ["a"] = 0 })
            .With((StateFields.CopiedAt, "1"));
        var start = PlannerKit.Input(copied, [PlannerKit.Advert("node", fl: 5, acks: copied)], PlannerKit.Verdict(5));
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };
        var pending = (copied with { State = target.State, NPop = target.NPop, Ep = target.Ep, Id = target.Id, Prev = target.Prev, Durable = false })
            .With((StateFields.GatedTransit, target.Id), (StateFields.CommitBegun, target.Id));
        var inventory = Inventory() with { UnclaimedLeftovers = Leftovers(2, invalid: 2) };
        input = WithViews(input with
        {
            Start = start,
            Settings = new InstanceMoveGateSettings(CapacityReserveBytes: input.Settings.CapacityReserveBytes) { MaxUnclaimedKeys = keys },
            ReadCanary = (_, state, _) => Task.FromResult<InstanceCanaryEvidence?>(Canary(copied, input.Time.GetUtcNow(), input.Time)),
            Destination = input.Destination with
            {
                ReadState = (_, _) => Task.FromResult<StateRecord?>(pending),
                ReadView = (_, _) => Task.FromResult(new InstanceSideView(pending, start.Advertised, start.ViewStable)),
            },
        });
        input = AsTheReaderAnswers(WithSource(input, inventory));
        var options = PlannerKit.Defaults with { CloseDelay = TimeSpan.Zero, CloseConfirm = TimeSpan.Zero };
        var recovery = InstanceMoveGates.WithRecovery(new SequenceOptions(), input, options).RecheckInstanceGate!;

        var resumed = await recovery(Group, pending, Ct);

        if (resumes)
        {
            resumed.Failures.Should().BeEmpty();
            resumed.Approval.Should().NotBeNull();
            resumed.Leftovers!.Unclaimed.Should().Be(2);
            resumed.Leftovers.AlertFor(gatePassed: true, bound: true)!.Code.Should().Be("instance_leftovers_grew", "two keys pass a cap of one");
        }
        else
        {
            resumed.Failures.Should().Contain(new GateFailure(KeyMoveGateIds.CloseInventory, "unclassified_source_residue"), "a leader with no unclaimed cap reads the keys as invalid, whatever the first leader tolerated");
            resumed.Approval.Should().BeNull();
        }
    }

    [Fact]
    public async Task The_start_alert_names_the_first_twenty_tolerated_unclaimed_keys_in_sorted_order_only_when_asked()
    {
        var names = Enumerable.Range(1, 25).Select(number => $"app:lib:orphan:{number:D2}").Reverse().ToArray();
        var keys = names.Select(name => Convert.ToHexString(System.Text.Encoding.UTF8.GetBytes(name))).Order(StringComparer.Ordinal).ToArray();
        var inventory = Inventory() with { UnclaimedLeftovers = new InstanceLeftovers(keys, keys, new Dictionary<string, long> { [InstanceLeftovers.NoOwner] = 25 }) };
        var input = WithSource(Ready(), inventory);

        var named = await InstanceMoveGates.BeforeStartAsync(WithViews(input with { Settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10) { MaxUnclaimedKeys = 25, LogKeyNames = true } }), new StageDriverOptions(), Ct);
        var silent = await InstanceMoveGates.BeforeStartAsync(WithViews(input with { Settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10) { MaxUnclaimedKeys = 25 } }), new StageDriverOptions(), Ct);

        var expected = Enumerable.Range(1, 20).Select(number => $"app:lib:orphan:{number:D2}");
        named.Leftovers!.UnclaimedNames.Should().Equal(expected);
        named.Leftovers.AlertFor(gatePassed: true, bound: true)!.Detail.Should().EndWith("unclaimed_keys=" + System.Text.Json.JsonSerializer.Serialize(expected));
        named.Leftovers.Detail.Should().NotContain("app:lib", "the refusal reason and the close alert never carry a name");
        silent.Leftovers!.UnclaimedNames.Should().BeNull();
        silent.Leftovers.AlertFor(gatePassed: true, bound: true)!.Detail.Should().NotContain("app:lib").And.NotContain("unclaimed_keys=");
    }

    [Fact]
    public async Task A_refused_start_never_carries_the_unclaimed_names_even_when_they_are_asked_for()
    {
        var inventory = Inventory() with { UnclaimedLeftovers = Leftovers(3, invalid: 3) };

        var failures = await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxUnclaimedKeys = 1, LogKeyNames = true });

        failures.Should().ContainSingle().Which.Reason.Should().NotContain("keys=").And.NotContain("AA0001");
    }

    [Fact]
    public async Task An_unclaimed_listing_that_outgrew_its_own_budget_is_diagnostic_and_blocks_neither_the_start_within_the_cap_nor_the_close()
    {
        var inventory = Inventory() with { UnclaimedLeftovers = Leftovers(1, invalid: 1) with { Unlisted = 2 } };
        var settings = new InstanceMoveGateSettings { MaxUnclaimedKeys = 3 };

        (await CheckAsync(WithSource(Ready(), inventory), settings)).Should().BeEmpty("three leftovers are within a cap of three, listed or not");
        (await InstanceMoveGates.CloseDecisionAsync(AsTheReaderAnswers(CloseInput(inventory, settings)), Ct)).Failures.Should().BeEmpty();
        (await CheckAsync(WithSource(Ready(), inventory), new InstanceMoveGateSettings { MaxUnclaimedKeys = 2 })).Should().ContainSingle().Which.Reason.Should().Contain("unclaimed=3/2,").And.Contain("unclaimed_unlisted=2");
    }

    [Fact]
    public async Task The_copy_gate_reads_both_kinds_of_leftover_as_before_so_that_no_expiry_is_asked_of_a_key_it_does_not_use()
    {
        var requests = new List<(RecordSide Role, GateInventoryRead Request)>();
        var (input, target) = CopyCase();
        input = Recording(input, requests) with { Settings = new InstanceMoveGateSettings(CapacityReserveBytes: 10) { MaxInPlaceKeys = 1, MaxUnclaimedKeys = 1 } };

        await InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target);

        requests.Where(read => read.Role == RecordSide.Src).Should().NotBeEmpty().And.OnlyContain(read => read.Request.InPlaceAsBefore && read.Request.UnclaimedAsBefore);
    }
    // The reader folds a kind back into the invalid keys it was when the request says so; a fake that ignores the request would hide what the gate asks it for.
    private static InstanceMoveGateInput AsTheReaderAnswers(InstanceMoveGateInput input)
    {
        var inner = input.Source.Inventory;
        return input with
        {
            Source = input.Source with
            {
                Inventory = async (budget, request, cancellationToken) =>
                {
                    var (inventory, reused) = await inner(budget, request, cancellationToken);
                    return (request.UnclaimedAsBefore ? inventory.WithUnclaimedLeftoversAsBefore() with { UnclaimedLeftovers = InstanceLeftovers.None } : inventory, reused);
                },
            },
        };
    }
}