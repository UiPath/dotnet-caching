using UiPath.Caching.Migration.KeyMove;
using static UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.PlannerKit;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class StepPlannerStartTests
{
    [Fact]
    public async Task Every_gate_green_and_every_view_at_3_starts_X1_with_the_move_id_and_no_claim_for_a_group_that_takes_none()
    {
        var plan = await DecideAsync(Input(ReadyOff()));

        Started(plan);
        plan.Spec!.TakeClaim.Should().BeFalse();
        plan.AlertList.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_start_waits_for_the_group_before_it_with_no_dry_run_and_no_scan(bool dryRunStored)
    {
        var data = new FakeGroupData();
        var waiting = Input(dryRunStored ? ReadyOff() : State(), data: data) with
        {
            EarlierGroup = () => Task.FromResult<GateFailure?>(new GateFailure("instance.other_groups", "first:not_started")),
            StandardInventory = () => throw new InvalidOperationException("no scan while the group waits"),
        };

        var plan = await DecideAsync(waiting);

        Blocked(plan, "instance.other_groups");
        plan.AlertList.Single().Detail.Should().Be("instance.other_groups:first:not_started");
        Started(await DecideAsync(Input(ReadyOff()) with { EarlierGroup = () => Task.FromResult<GateFailure?>(null) }));
    }

    // Its claim keeps every other group out, so a new order that puts another group first must not make both wait for each other.
    [Fact]
    public async Task A_group_that_holds_a_claim_token_goes_on_with_its_start_whatever_group_is_before_it()
    {
        var waits = Input(ReadyOff()) with { EarlierGroup = () => Task.FromResult<GateFailure?>(new GateFailure("instance.other_groups", "first:not_started")) };

        Started(await DecideAsync(waits with { State = waits.State.With((StateFields.PendToken, new string('a', 32))) }));
    }

    [Fact]
    public async Task A_cache_registered_with_no_source_blocks_the_start_and_names_the_cache()
    {
        var plan = await DecideAsync(Input(ReadyOff(), facts: new FakeGroupFacts { Sourceless = ["items"] }));

        Blocked(plan, KeyMoveGateIds.StartSourcelessCache);
        plan.AlertList.Single().Detail.Should().Contain("items");
    }

    [Fact]
    public async Task A_peer_with_a_cache_registered_with_no_source_blocks_the_start_and_names_the_cache_and_the_node()
    {
        var plan = await DecideAsync(Advertising(Input(ReadyOff()), "n2", NodeAdvert.Sourceless(Group, ["items"])));

        Blocked(plan, KeyMoveGateIds.StartSourcelessCache);
        plan.AlertList.Single().Detail.Should().Contain("items on n2");
    }

    [Fact]
    public async Task A_node_keying_a_set_cache_on_the_new_side_blocks_the_start_and_is_named()
    {
        var plan = await DecideAsync(Advertising(Input(ReadyOff()), "n1", NodeAdvert.NewSideSets(Group, ["q"])));

        Blocked(plan, KeyMoveGateIds.SetsNewSideBeforeDone);
        plan.AlertList.Single().Detail.Should().Contain($"{KeyMoveGateIds.SetsNewSideBeforeDone}:q on n1");
    }

    [Fact]
    public async Task The_leader_keying_a_set_cache_on_the_new_side_blocks_the_start_with_no_advert_of_its_own()
    {
        var plan = await DecideAsync(Input(ReadyOff(), facts: new FakeGroupFacts { NewSideSets = ["q"] }));

        Blocked(plan, KeyMoveGateIds.SetsNewSideBeforeDone);
        plan.AlertList.Single().Detail.Should().Contain($"{KeyMoveGateIds.SetsNewSideBeforeDone}:q");
    }

    [Fact]
    public async Task The_registered_facts_block_the_start_on_a_set_cache_keyed_on_the_new_side_only_for_a_group_on_one_server()
    {
        KeyMoveCache[] caches = [new("q", Group, true, false, false, null, "l:q:*", k => "n:q:" + k, k => k, "n:q:*", k => "n:q:" + k, k => k, Kind: KeyMoveKind.Set)];

        var plain = await DecideAsync(Input(ReadyOff(), facts: new RegisteredGroupFacts(caches, claimWired: true)));
        var instances = await DecideAsync(Input(ReadyOff(), facts: new RegisteredGroupFacts(caches, claimWired: true, instanceGroups: [Group])));

        Blocked(plain, KeyMoveGateIds.SetsNewSideBeforeDone);
        plain.AlertList.Single().Detail.Should().Contain($"{KeyMoveGateIds.SetsNewSideBeforeDone}:q");
        instances.AlertList.Should().NotContain(a => a.Detail.Contains(KeyMoveGateIds.SetsNewSideBeforeDone, StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_group_over_two_instances_starts_though_its_set_cache_keys_the_same_on_both_sides()
    {
        var plan = await DecideAsync(Advertising(Input(ReadyOff(), facts: new FakeGroupFacts { NewSideSets = ["q"], OnInstances = true }), "n1", NodeAdvert.NewSideSets(Group, ["q"])));

        plan.AlertList.Should().NotContain(a => a.Detail.Contains(KeyMoveGateIds.SetsNewSideBeforeDone, StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(false, "start.node_list:view_changed:stable=0s/12s")]
    [InlineData(true, "start.node_list:view_changed:dst:stable=0s/12s")]
    public async Task A_changing_view_names_the_destination_when_the_planner_reads_one_side_of_an_instance_move(bool onInstances, string detail)
    {
        var plan = await DecideAsync(Input(ReadyOff(), facts: new FakeGroupFacts { OnInstances = onInstances }, stable: TimeSpan.Zero));

        plan.AlertList.Should().ContainSingle().Which.Detail.Should().Be(detail);
    }

    [Fact]
    public void Over_two_instances_a_set_cache_keyed_the_same_on_both_sides_passes_readiness()
    {
        var input = Advertising(Input(ReadyOff(), facts: new FakeGroupFacts { NewSideSets = ["q"] }), "n1", NodeAdvert.NewSideSets(Group, ["q"]));

        StartGates.Readiness(input, Defaults, sidesOnInstances: true).Should().NotContain(f => f.Gate == KeyMoveGateIds.SetsNewSideBeforeDone);
        StartGates.Readiness(input, Defaults).Should().Contain(new GateFailure(KeyMoveGateIds.SetsNewSideBeforeDone, "q; q on n1"));
    }

    [Fact]
    public async Task This_node_and_a_peer_with_caches_that_have_no_source_are_named_apart()
    {
        var plan = await DecideAsync(Advertising(Input(ReadyOff(), facts: new FakeGroupFacts { Sourceless = ["own"] }), "n2", NodeAdvert.Sourceless(Group, ["items"])));

        Blocked(plan, KeyMoveGateIds.StartSourcelessCache);
        plan.AlertList.Single().Detail.Should().Contain("own; items on n2");
    }

    [Fact]
    public async Task A_router_group_takes_the_move_claim_at_X1()
    {
        var plan = await DecideAsync(Input(ReadyOff(), facts: new FakeGroupFacts { Claims = true }));

        Started(plan);
        plan.Spec!.TakeClaim.Should().BeTrue();
    }

    [Fact]
    public async Task Without_a_view_at_3_nothing_starts_and_one_node_asking_names_the_nodes_still_below()
    {
        var quiet = await DecideAsync(Input(ReadyOff(), Fleet(fl: 2), Verdict(min: 2)));
        quiet.Kind.Should().Be(StepKind.None);
        quiet.AlertList.Should().BeEmpty();

        var fresh = new[] { Advert("n1", fl: 3), Advert("n2", fl: 2) };
        var pending = await DecideAsync(Input(ReadyOff(), fresh, Verdict(min: 2)));
        pending.Kind.Should().Be(StepKind.None);
        pending.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert("stage_pending", "flag_view:n2"));
    }

    [Fact]
    public async Task A_pod_that_has_not_read_the_flag_blocks_moving_forward()
    {
        var fresh = new[] { Advert("n1", fl: 3), Advert("n2", fl: null) };

        var plan = await DecideAsync(Input(ReadyOff(), fresh, Verdict(min: 3, missing: true)));

        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().ContainSingle().Which.Detail.Should().Be("flag_view:n2");
    }

    [Fact]
    public async Task A_node_without_the_key_move_token_blocks_the_start()
    {
        var fresh = new[] { Advert("n1"), Advert("n2", km: false) };

        Blocked(await DecideAsync(Input(ReadyOff(), fresh)), "start.km_support");
    }

    [Fact]
    public async Task A_node_that_has_not_cut_over_or_reports_bypass_blocks_the_start()
    {
        Blocked(await DecideAsync(Input(ReadyOff(), [Advert("n1"), Advert("n2", cutover: false)])), "start.cutovers");
        Blocked(await DecideAsync(Input(ReadyOff(), [Advert("n1"), Advert("n2", byp: true)])), "start.cutovers");
    }

    [Fact]
    public async Task An_incomplete_node_list_or_no_fresh_advert_blocks_the_start()
    {
        Blocked(await DecideAsync(Input(ReadyOff(), stable: TimeSpan.Zero)), "start.node_list");
        (await DecideAsync(Input(ReadyOff(), [], Verdict(fresh: 0, min: null)))).Kind.Should().Be(StepKind.None, "no advert, not even this node's own, asks for anything");
    }

    [Fact]
    public async Task An_advert_of_a_foreign_scope_blocks_the_start() =>
        Blocked(await DecideAsync(Input(ReadyOff(), [Advert("n1"), Advert("n2", scope: "other")])), "start.foreign_node");

    [Fact]
    public async Task A_node_with_a_stale_snapshot_blocks_the_start()
    {
        Blocked(await DecideAsync(Input(ReadyOff(), [Advert("n1"), Advert("n2", snap: 61)])), "start.snapshot_freshness");
        Started(await DecideAsync(Input(ReadyOff(), [Advert("n1", snap: 4), Advert("n2", snap: 60)])));
    }

    [Fact]
    public async Task A_node_that_does_not_list_the_group_blocks_the_start() =>
        Blocked(await DecideAsync(Input(ReadyOff(), [Advert("n1"), Advert("n2", kmg: false)])), "start.group_listed");

    [Fact]
    public async Task A_server_that_fails_the_protocol_probe_blocks_the_start()
    {
        var refused = new PreflightResult([new PreflightFailure("eviction_policy", "m"), new PreflightFailure("replica_unhealthy", "m")]);
        var plan = await DecideAsync(Input(ReadyOff(), preflight: refused));

        Blocked(plan, "start.server_preflight");
        plan.AlertList.Single().Detail.Should().Be("start.server_preflight:eviction_policy,replica_unhealthy");
    }

    [Fact]
    public async Task Start_always_checks_the_evictable_record_policy()
    {
        bool? asked = null;
        var input = Input(ReadyOff("control_records_evictable")) with
        {
            Preflight = approved =>
            {
                asked = approved;
                return Task.FromResult(new PreflightResult([]));
            },
        };

        Started(await DecideAsync(input));

        asked.Should().BeFalse();
    }

    [Fact]
    public async Task Adverts_that_disagree_with_the_stored_cache_set_block_the_start()
    {
        Blocked(await DecideAsync(Input(ReadyOff(), [Advert("n1"), Advert("n2", ca: "a,b")])), "start.cache_set");
        Blocked(await DecideAsync(Input(ReadyOff(), [Advert("n1"), Advert("n2", ca: null)])), "start.cache_set");
    }

    [Fact]
    public async Task A_standard_key_blocks_the_start_with_no_override_and_the_inventory_runs_only_when_the_other_gates_hold()
    {
        var data = new FakeGroupData { Standard = 3 };
        var plan = await DecideAsync(Input(ReadyOff(), data: data));

        Blocked(plan, "start.standard_empty");

        var blockedElsewhere = new FakeGroupData { Standard = 3 };
        await DecideAsync(Input(ReadyOff(), [Advert("n1", km: false)], data: blockedElsewhere));
        blockedElsewhere.Calls.Should().BeEmpty("a cheap gate already refused");
    }

    [Fact]
    public async Task A_start_inventory_that_stopped_on_a_hold_blocks_the_start_though_it_found_no_key()
    {
        var plan = await DecideAsync(Input(ReadyOff(), data: new FakeGroupData { Stopped = true }));

        Blocked(plan, "start.standard_empty");
        plan.AlertList.Should().Contain(new StageAlert("start_blocked", "start.standard_empty:inventory_stopped"));
    }

    [Fact]
    public async Task Foreign_standard_keys_block_start_with_no_owned_keys()
    {
        var plan = await DecideAsync(Input(ReadyOff(), data: new FakeGroupData { Blocked = true }));

        Blocked(plan, "start.standard_empty");
        plan.AlertList.Should().Contain(new StageAlert("start_blocked", "start.standard_empty:unowned_standard_keys"));
    }

    [Fact]
    public async Task A_hold_pauses_start_and_its_dry_run()
    {
        var held = ReadyOff() with { HoldOp = "wait" };
        var plan = await DecideAsync(Input(held));
        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert("held", "op:wait"));

        var noDryRun = await DecideAsync(Input(State(holdOp: "wait")));
        noDryRun.Kind.Should().Be(StepKind.None);
    }

    private static Task<StepPlan> DecideAsync(StepInput input) => StepPlanner.DecideAsync(input, Defaults);

    private static void Started(StepPlan plan) =>
        plan.Should().Match<StepPlan>(p => p.Kind == StepKind.Transit && p.Spec!.Code == "X1" && p.Spec.State == "S1" && p.Spec.Direction == "fwd" && p.Spec.NPop == 0 && p.Spec.NewMoveId);

    private static void Blocked(StepPlan plan, string gate)
    {
        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().ContainSingle(a => a.Code == "start_blocked").Which.Detail.Should().Contain(gate + ":");
    }
}
