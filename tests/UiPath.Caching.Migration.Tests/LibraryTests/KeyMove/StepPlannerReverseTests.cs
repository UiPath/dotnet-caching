using UiPath.Caching.Migration.KeyMove;
using static UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.PlannerKit;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The abort, the turn back and the steps back to off, the reverse gates, and the flag direction rules (reverse_blocked).
public class StepPlannerReverseTests
{
    private static readonly StateRecord Preparing = State("S1", ep: 11, prev: "S0:none:0:10:id10");
    private static readonly StateRecord Copying = State("S3", ep: 13, nPop: 1, prev: "S2:fwd:0:12:id12");
    private static readonly StateRecord Copied = State("S4", ep: 14, nPop: 1, prev: "S3:fwd:1:13:id13");
    private static readonly StateRecord Returning = State("S1", "rev", ep: 15, nPop: 1, prev: "S4:fwd:1:14:id14");
    private static readonly StateRecord CopyingBack = State("S3", "rev", ep: 16, nPop: 1, prev: "S1:rev:1:15:id15");
    private static readonly StateRecord CopiedBack = State("S4", "rev", ep: 17, nPop: 1, prev: "S3:rev:1:16:id16").With((StateFields.ResidueId, "id17"));

    [Fact]
    public async Task X6_returns_S1_or_S2_to_S0_once_a_lower_view_persisted_and_releases_the_claim_of_a_group_that_holds_one()
    {
        var plan = await DecideAsync(Input(Preparing with { Claim = "tok" }, flag: Verdict(min: 3, lowered: 2)));

        Takes(plan, "X6", "S0", "none", 0);
        plan.Spec!.Should().Match<TransitionSpec>(s => s.ReleaseClaim && s.WayBack);

        var freeze = State("S2", ep: 12, prev: "S1:fwd:0:11:id11");
        Takes(await DecideAsync(Input(freeze, flag: Verdict(min: 3, lowered: 0))), "X6", "S0", "none", 0);
        (await DecideAsync(Input(freeze, flag: Verdict(min: 3, lowered: 0)))).Spec!.ReleaseClaim.Should().BeFalse();
    }

    [Fact]
    public async Task X6_aborts_a_move_with_no_allowed_keys_record_because_the_way_back_to_off_never_reads_it()
    {
        var withoutRecord = Preparing with { Values = null, FieldNames = null };

        Takes(await DecideAsync(Input(withoutRecord, flag: Verdict(min: 3, lowered: 2))), "X6", "S0", "none", 0);

        var freeze = State("S2", ep: 12, prev: "S1:fwd:0:11:id11") with { Values = null, FieldNames = null };
        Takes(await DecideAsync(Input(freeze, flag: Verdict(min: 3, lowered: 0))), "X6", "S0", "none", 0);
    }

    [Fact]
    public async Task A_lower_view_that_has_not_persisted_starts_no_way_back()
    {
        var plan = await DecideAsync(Input(Preparing, flag: Verdict(min: 2, lowered: null), fresh: [Advert("n1", fl: 2), Advert("n2", fl: 3)]));

        plan.Kind.Should().Be(StepKind.None);
    }

    [Fact]
    public async Task X7_runs_through_the_reverse_gates_and_names_the_gate_that_fails()
    {
        var lowered = Verdict(min: 3, lowered: 1);

        var plan = await DecideAsync(Input(Copying, flag: lowered));
        Takes(plan, "X7", "S1", "rev", 1);
        plan.Spec!.NewMoveId.Should().BeTrue();

        var blocked = await DecideAsync(Input(Copying, [Advert("n1", acks: Copying), Advert("n2", km: false)], lowered));
        blocked.Kind.Should().Be(StepKind.None);
        blocked.AlertList.Should().Contain(a => a.Code == "reverse_blocked" && a.Detail == "start.km_support:n2");

        (await DecideAsync(Input(Copying, [Advert("n1"), Advert("n2", cutover: false)], lowered))).AlertList.Should().Contain(a => a.Code == "reverse_blocked" && a.Detail == "start.cutovers:n2");
        (await DecideAsync(Input(Copying, [Advert("n1"), Advert("n2", snap: 90)], lowered))).AlertList.Should().Contain(a => a.Code == "reverse_blocked" && a.Detail == "start.snapshot_freshness:n2");
        (await DecideAsync(Input(Copying, flag: lowered, stable: TimeSpan.Zero))).AlertList.Should().Contain(a => a.Code == "reverse_blocked" && a.Detail == "start.node_list:view_changed:stable=0s/12s");
    }

    [Fact]
    public async Task A_reverse_of_an_instance_move_names_the_destination_when_its_view_is_changing()
    {
        var plan = await DecideAsync(Input(Copying, flag: Verdict(min: 3, lowered: 1), facts: new FakeGroupFacts { OnInstances = true }, stable: TimeSpan.Zero));

        plan.AlertList.Should().Contain(a => a.Code == "reverse_blocked" && a.Detail == "start.node_list:view_changed:dst:stable=0s/12s");
    }

    [Fact]
    public async Task Stored_forced_reverse_consent_waives_the_node_checks_and_counts_as_an_override()
    {
        var lowered = Verdict(min: 3, lowered: 1);
        var fresh = new[] { Advert("n1"), Advert("n2", km: false, snap: 90) };

        var plan = await DecideAsync(Input(Copying.Approved(ApprovalKinds.ForceReverse), fresh, lowered));

        Takes(plan, "X7", "S1", "rev", 1);
        plan.AlertList.Should().Contain(new StageAlert("gate_override", ApprovalKinds.ForceReverse));
    }

    [Fact]
    public async Task X8_requires_reverse_S1_acknowledgements_and_X9_requires_a_drain_and_no_in_flight_promotions_regardless_of_holds_or_canary()
    {
        Takes(await DecideAsync(Input(Returning, flag: Verdict(min: 5))), "X8", "S3", "rev", 1);
        var waiting = await DecideAsync(Input(Returning, [Advert("n1", acks: Returning), Advert("n2", acks: Copied)]));
        waiting.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert("stage_pending", "ack:n2"));

        var mover = new FakeMoverStatus { Report = FakeMoverStatus.Drained(canary: 9) };
        var held = CopyingBack with { HoldOp = "x", HoldAuto = "canary" };
        Takes(await DecideAsync(Input(held, mover: mover)), "X9", "S4", "rev", 1);
        mover.Directions.Should().Contain("rev");

        (await DecideAsync(Input(CopyingBack, mover: new FakeMoverStatus()))).AlertList.Single().Detail.Should().Be("copied-back:drain.confirming_pass,drain.skipped_accounted");
        mover.Report = FakeMoverStatus.Drained();
        (await DecideAsync(Input(CopyingBack, [Advert("n1", acks: CopyingBack, pi: 1)], mover: mover))).AlertList.Single().Detail.Should().Be("copied-back:drain.promotions_idle");
    }

    [Fact]
    public async Task X10_needs_current_inventory_then_sweeps_N_before_the_flip_to_S0()
    {
        var waiting = await DecideAsync(Input(CopiedBack with { Residue = new Dictionary<string, long> { ["a"] = 0 } }));
        waiting.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert("stage_pending", "release_inventory_pending"));

        var plan = await DecideAsync(Input(CopiedBack with { Claim = "tok", Residue = new Dictionary<string, long> { ["a"] = 1 } }, mover: new FakeMoverStatus { Report = FakeMoverStatus.Drained(0, ("a", 1)) }));

        Takes(plan, "X10", "S0", "none", 0);
        plan.Spec!.Should().Match<TransitionSpec>(s => s.Pre == PreStep.SweepStandard && s.ReleaseClaim && s.WayBack);
        KeyMoveStates.NameOf(plan.Spec.State, plan.Spec.Direction).Should().Be("off");
    }

    [Fact]
    public async Task The_way_back_is_never_paused_by_a_hold()
    {
        var mover = new FakeMoverStatus { Report = FakeMoverStatus.Drained() };

        Takes(await DecideAsync(Input(Returning with { HoldOp = "x" })), "X8", "S3", "rev", 1);
        Takes(await DecideAsync(Input(CopyingBack with { HoldAuto = "no_km:n9" }, mover: mover)), "X9", "S4", "rev", 1);
    }

    [Fact]
    public async Task A_reverse_runs_to_S0_whatever_the_flag_does_and_a_further_lowering_changes_nothing()
    {
        var mover = new FakeMoverStatus { Report = FakeMoverStatus.Drained() };

        // The flag back at 5 while the reverse runs: the library does not turn round.
        Takes(await DecideAsync(Input(Returning, flag: Verdict(min: 5))), "X8", "S3", "rev", 1);
        Takes(await DecideAsync(Input(CopyingBack, flag: Verdict(min: 5), mover: mover)), "X9", "S4", "rev", 1);

        // A further lowering during the reverse is the same plan, and the abort never runs in reverse.
        var lowered = Verdict(min: 3, lowered: 0);
        Takes(await DecideAsync(Input(Returning, flag: lowered)), "X8", "S3", "rev", 1);
        Takes(await DecideAsync(Input(CopyingBack, flag: lowered, mover: mover)), "X9", "S4", "rev", 1);
        (await DecideAsync(Input(CopiedBack, flag: lowered))).Kind.Should().Be(StepKind.None);
    }

    [Fact]
    public async Task A_raise_during_a_reverse_waits_for_S0_and_forward_starts_again_only_when_the_flag_still_asks()
    {
        var consented = (CopiedBack with { Residue = new Dictionary<string, long> { ["a"] = 0 } });
        var raised = Verdict(min: 5);

        Takes(await DecideAsync(Input(consented, flag: raised, mover: new FakeMoverStatus { Report = FakeMoverStatus.Drained(0, ("a", 0)) })), "X10", "S0", "none", 0);

        var back = State("S0", "none", ep: 18, prev: "S4:rev:1:17:id17").With((StateFields.DryRun, new DryRunStamp(DateTimeOffset.UnixEpoch.AddDays(29), 1, "ok", "id18").Encode()));
        Takes(await DecideAsync(Input(back, flag: raised)), "X1", "S1", "fwd", 0);
        (await DecideAsync(Input(back, flag: Verdict(min: 2)))).Kind.Should().Be(StepKind.None);
    }

    [Fact]
    public async Task The_flag_below_5_in_S5_is_ignored_with_an_alert_and_nothing_goes_back()
    {
        var done = State("S5", ep: 20, nPop: 1, prev: "S4:fwd:1:19:id19");

        var plan = await DecideAsync(Input(done, flag: Verdict(min: 4, lowered: 2)));

        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert("flag_below_closed", Group));
        (await DecideAsync(Input(done, flag: Verdict(min: 5)))).AlertList.Should().BeEmpty();
    }

    [Fact]
    public async Task The_only_way_out_of_S5_is_the_operator_abandon_for_groups_that_accept_a_refill()
    {
        var done = State("S5", ep: 20, nPop: 1, prev: "S4:fwd:1:19:id19");

        var refused = await DecideAsync(Input(done.Approved(ApprovalKinds.Abandon), flag: Verdict(min: 5)));
        refused.AlertList.Should().ContainSingle().Which.Code.Should().Be("abandon_refused");

        var plan = await DecideAsync(Input(done.Approved(ApprovalKinds.Abandon), flag: Verdict(min: 5), facts: new FakeGroupFacts { AcceptRefill = true }));
        plan.Kind.Should().Be(StepKind.ColdStart);

        (await DecideAsync(Input(done, flag: Verdict(min: 5), facts: new FakeGroupFacts { AcceptRefill = true }))).Kind.Should().Be(StepKind.None, "without the stored abandon nothing leaves S5");
    }

    [Fact]
    public async Task The_abandon_is_refused_while_this_node_or_a_peer_registers_a_cache_with_no_source()
    {
        var done = State("S5", ep: 20, nPop: 1, prev: "S4:fwd:1:19:id19").Approved(ApprovalKinds.Abandon);
        var abandon = Input(done, flag: Verdict(min: 5), facts: new FakeGroupFacts { AcceptRefill = true });

        var peer = await DecideAsync(Advertising(abandon, "n2", NodeAdvert.Sourceless(Group, ["items"])));
        var own = await DecideAsync(Input(done, flag: Verdict(min: 5), facts: new FakeGroupFacts { AcceptRefill = true, Sourceless = ["own"] }));

        peer.Kind.Should().Be(StepKind.None);
        peer.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert("abandon_refused", "a cache has no source: items on n2"));
        own.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert("abandon_refused", "a cache has no source: own"));
    }

    [Fact]
    public async Task The_abandon_waits_while_a_node_advert_is_stale()
    {
        var done = State("S5", ep: 20, nPop: 1, prev: "S4:fwd:1:19:id19").Approved(ApprovalKinds.Abandon);
        var abandon = Input(done, flag: Verdict(min: 5), facts: new FakeGroupFacts { AcceptRefill = true });

        var plan = await DecideAsync(abandon with { Fresh = [.. abandon.Fresh.Where(a => a.Node != "n2")] });

        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert("abandon_refused", "a node advert is stale: n2"));
    }

    /// <summary>A node that runs the instance move that follows acts on the state of the other server, so it advertises another identity of the group.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_abandon_is_refused_while_a_node_that_does_not_act_on_the_closed_state_is_alive(bool begun)
    {
        var done = State("S5", ep: 20, nPop: 1, prev: "S4:fwd:1:19:id19");
        done = begun ? done.With((StateFields.ColdStart, "tok")) : done.Approved(ApprovalKinds.Abandon);
        var abandon = Input(done, flag: Verdict(min: 5), facts: new FakeGroupFacts { AcceptRefill = true });
        var instanceNode = new NodeAdvert("n3", TimeSpan.Zero, [NodeAdvert.Km, $"kmg={Group}", $"{Group}@2:other:S0f", InstanceMoveRegistrationEvidence.OldLibraryRemoved]);

        var refused = await DecideAsync(abandon with { Fresh = [.. abandon.Fresh, instanceNode], Advertised = [.. abandon.Advertised, instanceNode] });

        refused.Kind.Should().Be(StepKind.None);
        refused.AlertList.Should().Contain(new StageAlert("abandon_refused", "a node does not act on the closed state: n3"));
        (await DecideAsync(abandon)).Kind.Should().Be(StepKind.ColdStart);
    }

    [Fact]
    public async Task A_cold_start_in_progress_is_continued_from_its_marker()
    {
        var flipped = State("S0", "none", ep: 21, prev: "S5:fwd:1:20:id20").With((StateFields.ColdStart, "tok"));

        (await DecideAsync(Input(flipped))).Kind.Should().Be(StepKind.ColdStart);
    }

    private static Task<StepPlan> DecideAsync(StepInput input) => StepPlanner.DecideAsync(input, Defaults);

    private static void Takes(StepPlan plan, string code, string state, string direction, int nPop) =>
        plan.Should().Match<StepPlan>(p => p.Kind == StepKind.Transit && p.Spec!.Code == code && p.Spec.State == state && p.Spec.Direction == direction && p.Spec.NPop == nPop);
}
