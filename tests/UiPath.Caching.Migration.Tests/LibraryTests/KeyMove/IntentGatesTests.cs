using Microsoft.Extensions.Configuration;
using UiPath.Caching.Migration.KeyMove;
using static UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.PlannerKit;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class IntentGatesTests
{
    private static readonly FlagVerdict CloseIntent = Verdict(min: 5, confirmed: Defaults.CloseConfirm);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Start_requests_a_leader_dry_run_when_the_report_is_missing_or_expired(bool expired)
    {
        var state = expired ? State(fields: (StateFields.DryRun, "0|1000|none")) : State();
        var plan = await DecideAsync(Input(state));

        plan.Kind.Should().Be(StepKind.RunDryRun);
        plan.AlertList.Should().Contain(a => a.Code == "start_blocked" && a.Detail.Contains("start.dry_run", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("")]
    [InlineData("|older-identity")]
    public async Task Only_a_dry_run_by_the_leader_for_the_same_off_identity_can_start_a_move(string leaderIdentity)
    {
        var dry = new DryRunStamp(DateTimeOffset.UnixEpoch.AddDays(29), 1000, "none");
        var plan = await DecideAsync(Input(State(fields: (StateFields.DryRun, dry.Encode() + leaderIdentity))));

        plan.Kind.Should().Be(StepKind.RunDryRun);
        plan.AlertList.Single().Detail.Should().Contain("start.dry_run");
    }

    [Fact]
    public async Task Start_refuses_a_primary_view_without_memory_readings() =>
        Waits(await DecideAsync(Input(ReadyOff(), preflight: new PreflightResult([]))), "start_blocked", "start.memory_headroom");

    [Fact]
    public async Task Start_waits_for_each_advertised_node_to_report_the_group_format_settled()
    {
        var state = ReadyOff();
        var ready = Advert("ready", acks: state);
        var pending = Advert("pending", acks: state, formatSettled: false);
        pending = pending with { Tokens = [.. pending.Tokens, NodeAdvert.FormatSettled("other")] };

        Waits(await DecideAsync(Input(state, [ready, pending])), "start_blocked", "start.format_settled:pending");
    }

    [Fact]
    public async Task The_leader_can_collect_a_report_while_the_start_claim_is_unavailable()
    {
        var facts = new FakeGroupFacts { Claims = true, Wired = false };
        (await DecideAsync(Input(State(), facts: facts))).Kind.Should().Be(StepKind.RunDryRun);
        var ready = Input(ReadyOff(), facts: facts) with
        {
            Preflight = _ => throw new InvalidOperationException("The claim gate should refuse before server preflight."),
        };
        Waits(await DecideAsync(ready), "start_blocked", "start.claim_available");
    }

    [Fact]
    public async Task Start_checks_the_release_floor_on_each_advertised_node()
    {
        var state = ReadyOff("start");
        var nodes = new[] { Advert("ready", acks: state), Advert("old", acks: state, floor: false) };

        Waits(await DecideAsync(Input(state, nodes)), "start_blocked", "start.release_floor:old");
    }

    [Theory]
    [InlineData("blocked")]
    [InlineData("ambiguous")]
    [InlineData("no_target")]
    [InlineData("hash")]
    [InlineData("unavailable")]
    public async Task Start_waits_for_unsettled_inventory(string keyClass)
    {
        var stamp = new DryRunStamp(DateTimeOffset.UnixEpoch.AddDays(29), 1000, $"{keyClass}=1,short_ttl=3", "id10");
        var state = ReadyOff().With((StateFields.DryRun, stamp.Encode()));

        Waits(await DecideAsync(Input(state, Fleet(state))), "start_blocked", "start.unsettled_keys");
    }

    [Fact]
    public async Task Start_does_not_honor_a_legacy_memory_override()
    {
        var state = ReadyOff("start_memory");
        var memory = Input(state, preflight: new PreflightResult([], [UnlimitedPrimary with { MaxBytes = null }]));
        Waits(await DecideAsync(memory), "start_blocked", "start.memory_headroom");
    }

    // A build refuses a router with both kinds of groups today, so the facts of each group say its kind.
    [Theory]
    [InlineData(true, "100000", "7000", false)]
    [InlineData(false, "100000", "7000", true)]
    [InlineData(true, "7000", "100000", true)]
    [InlineData(false, "7000", "100000", false)]
    public async Task The_start_of_an_instance_move_group_takes_the_destination_capacity_and_of_an_in_place_group_the_shared_one(bool instanceGroup, string destination, string shared, bool refused)
    {
        var router = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Router:InstanceMove:Destination:MemoryCapacityBytes"] = destination,
            ["Router:KeyMove:MemoryCapacityBytes"] = shared,
        }).Build().GetSection("Router");
        var options = RouterServiceCollectionExtensions.ReadKeyMoveDriver(Defaults, router, null, instanceMove: true);
        var input = Input(ReadyOff(), facts: new FakeGroupFacts { OnInstances = instanceGroup }, preflight: new PreflightResult([], [UnlimitedPrimary with { UsedBytes = 5_000, MaxBytes = null }]));

        var plan = await StepPlanner.DecideAsync(input, options);

        plan.AlertList.Any(alert => alert.Detail.Contains("start.memory_headroom:insufficient_headroom", StringComparison.Ordinal)).Should().Be(refused);
    }

    [Fact]
    public async Task Every_primary_needs_room_for_the_entire_estimate()
    {
        var tight = new PrimaryMemory(new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, 6380), 7_001, 10_000);
        var result = new PreflightResult([], [UnlimitedPrimary, tight]);

        Waits(await DecideAsync(Input(ReadyOff(), preflight: result)), "start_blocked", "start.memory_headroom:insufficient_headroom:127.0.0.1:6380");
    }

    [Fact]
    public async Task Start_does_not_honor_a_legacy_eviction_override()
    {
        var state = ReadyOff("control_records_evictable");
        var eviction = Input(state, Fleet(state)) with
        {
            Preflight = approved => Task.FromResult(new PreflightResult(approved ? [] : [new("eviction_policy", "allkeys-lru")], [UnlimitedPrimary])),
        };
        Waits(await DecideAsync(eviction), "start_blocked", "eviction_policy");
    }

    [Fact]
    public async Task Start_does_not_honor_legacy_node_list_consent()
    {
        var state = ReadyOff("start_unsettled");
        Waits(await DecideAsync(Input(state, Fleet(state), stable: TimeSpan.Zero)), "start_blocked", "start.node_list:view_changed");
    }

    [Fact]
    public async Task Close_follows_the_flag_when_the_gates_pass_without_consent()
    {
        var state = Soaked();
        var move = await DecideAsync(Input(state, Fleet(state, fl: 5), flag: CloseIntent, mover: ReadyMover()));
        move.Spec?.Code.Should().Be("X5");
    }

    [Fact]
    public async Task Close_names_each_node_that_does_not_advertise_its_in_place_readers()
    {
        var state = Soaked().Approved("close");
        var nodes = new[] { Advert("ready", fl: 5, acks: state), Advert("old", fl: 5, acks: state, readers: false) };

        Waits(await DecideAsync(Input(state, nodes, flag: CloseIntent, mover: ReadyMover())), "close_pending", "close.in_place_readers:old");
    }

    [Fact]
    public async Task Close_waits_when_a_node_registers_readers_for_only_some_managed_caches()
    {
        var state = State("S4", nPop: 1, caches: "a+b", residue: new Dictionary<string, long> { ["a"] = 0, ["b"] = 0 }).With((StateFields.CopiedAt, "0"));
        var nodes = new[] { Advert("ready", fl: 5, ca: "a,b", acks: state), Advert("partial", fl: 5, ca: "a", acks: state) };
        var mover = new FakeMoverStatus { Report = FakeMoverStatus.Drained(0, ("a", 0), ("b", 0)) };

        Waits(await DecideAsync(Input(state, nodes, flag: CloseIntent, mover: mover)), "close_pending", "close.in_place_readers:partial");
    }

    [Fact]
    public async Task Close_waits_for_a_node_whose_build_lacks_the_set_cache_even_when_the_planner_has_no_set_check()
    {
        var state = State("S4", nPop: 1, caches: "a+q", residue: new Dictionary<string, long> { ["a"] = 0, ["q"] = 0 }).With((StateFields.CopiedAt, "0"));
        var nodes = new[] { Advert("ready", fl: 5, ca: "a,q", acks: state), Advert("older", fl: 5, ca: "a", acks: state) };
        var mover = new FakeMoverStatus { Report = FakeMoverStatus.Drained(0, ("a", 0), ("q", 0)) };

        var plan = await DecideAsync(Input(state, nodes, flag: CloseIntent, mover: mover, sets: null));

        plan.Spec.Should().BeNull();
        Waits(plan, "close_pending", "close.in_place_readers:older");
    }

    [Fact]
    public async Task A_stored_close_force_cannot_bypass_soak_or_canary()
    {
        var recent = DateTimeOffset.UnixEpoch.AddDays(29).ToUnixTimeMilliseconds().ToString(System.Globalization.CultureInfo.InvariantCulture);
        var state = Soaked().With((StateFields.CopiedAt, recent)).Approved("close_force");
        var input = Input(state, Fleet(state, fl: 5), flag: CloseIntent, mover: new FakeMoverStatus { Report = FakeMoverStatus.Drained(1, ("a", 0)) });

        var plan = await DecideAsync(input);
        Waits(plan, "close_pending", "close.soak");
        Waits(plan, "close_pending", "close.canary");
    }

    [Fact]
    public async Task Rollback_releases_after_a_complete_unchanged_inventory_without_consent()
    {
        var state = State("S4", "rev", nPop: 1, residue: new Dictionary<string, long> { ["a"] = 0 }).With((StateFields.ResidueId, "id10"));
        var plan = await DecideAsync(Input(state, flag: Verdict(min: 2), mover: ReadyMover()));

        plan.Spec.Should().Match<TransitionSpec>(s => s.Code == "X10" && s.Pre == PreStep.SweepStandard);
    }

    [Fact]
    public async Task Rollback_waits_for_copied_back_acknowledgements_before_sweeping()
    {
        var state = State("S4", "rev", nPop: 1, residue: new Dictionary<string, long> { ["a"] = 0 }).With((StateFields.ResidueId, "id10")).Approved("release");
        var nodes = new[] { Advert("ready", fl: 2, acks: state), Advert("copying-back", fl: 2) };
        var input = Input(state, nodes, flag: Verdict(min: 2), mover: ReadyMover());

        Waits(await DecideAsync(input), "stage_pending", "release_ack:copying-back");
    }

    [Fact]
    public async Task Rollback_cannot_sweep_residue_that_a_cache_without_an_origin_cannot_refill()
    {
        var state = State("S4", "rev", nPop: 1, residue: new Dictionary<string, long> { ["a"] = 1 }).With((StateFields.ResidueId, "id10")).Approved("release");
        var mover = new FakeMoverStatus { Report = FakeMoverStatus.Drained(0, ("a", 1)) };
        var facts = new FakeGroupFacts { NoOrigin = true };
        var input = Input(state, flag: Verdict(min: 2), mover: mover, facts: facts);

        Waits(await DecideAsync(input), "reverse_blocked", "release_noorigin_residue:a");
        facts.AcceptRefill = true;
        (await DecideAsync(input)).Spec?.Code.Should().Be("X10");
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public async Task The_way_back_between_instances_keeps_the_claims_of_an_at_most_once_cache(bool instance, bool waits)
    {
        var state = State("S4", "rev", nPop: 1, residue: new Dictionary<string, long> { ["a"] = 1 }).With((StateFields.ResidueId, "id10")).Approved("release");
        var mover = new FakeMoverStatus { Report = FakeMoverStatus.Drained(0, ("a", 1)) };
        var cache = new KeyMoveCache("a", PlannerKit.Group, true, true, true, null, "*", key => key, key => key, "*", key => key, key => key);
        var facts = new RegisteredGroupFacts([cache], claimWired: true, instanceGroups: instance ? [PlannerKit.Group] : null);

        var plan = await DecideAsync(Input(state, flag: Verdict(min: 2), mover: mover, facts: facts));

        if (waits)
        {
            Waits(plan, "reverse_blocked", "release_noorigin_residue:a");
        }
        else
        {
            plan.Spec?.Code.Should().Be("X10");
        }
    }

    [Fact]
    public async Task A_stored_retire_markers_consent_cannot_skip_a_blocked_retire_gate()
    {
        var state = State("S1", "rev", nPop: 1).Approved("retire_markers");
        var plan = await DecideAsync(Input(state, flag: Verdict(min: 2), retire: new RetireVerdict(false, 2, Complete: true, BlockedFor: Defaults.RetireWait)));

        Waits(plan, "reverse_blocked", "reverse.retire");
    }

    private static StateRecord Soaked() =>
        State("S4", nPop: 1, residue: new Dictionary<string, long> { ["a"] = 0 }).With((StateFields.CopiedAt, "0"));

    private static FakeMoverStatus ReadyMover() => new() { Report = FakeMoverStatus.Drained(0, ("a", 0)) };

    private static Task<StepPlan> DecideAsync(StepInput input) => StepPlanner.DecideAsync(input, Defaults);

    private static void Waits(StepPlan plan, string code, string gate)
    {
        plan.Spec.Should().BeNull();
        plan.AlertList.Should().Contain(a => a.Code == code && a.Detail.Contains(gate, StringComparison.Ordinal));
    }
}
