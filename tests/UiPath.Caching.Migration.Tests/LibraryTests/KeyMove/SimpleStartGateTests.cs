using UiPath.Caching.Migration.KeyMove;
using static UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.PlannerKit;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>What a start needs before it may write the simple failover evidence into the state.</summary>
public sealed class SimpleStartGateTests
{
    private static readonly StartEvidence Simple = new(true, null, true);

    [Fact]
    public async Task A_simple_start_waits_for_every_node_to_know_the_simple_mode_and_names_the_others()
    {
        var input = Input(ReadyOff());

        var none = await DecideAsync(input with { Evidence = Simple });
        var one = await DecideAsync(Known(input, "n1") with { Evidence = Simple });
        var all = await DecideAsync(Known(input) with { Evidence = Simple });

        Blocked(none, "start.simple_unknown_nodes:n1,n2");
        Blocked(one, "start.simple_unknown_nodes:n2");
        Started(all);
    }

    [Fact]
    public async Task A_node_that_only_the_source_server_lists_counts_too()
    {
        var plan = await DecideAsync(Known(Input(ReadyOff())) with { Evidence = Simple, SourceAdvertised = [Advert("old")] });

        Blocked(plan, "start.simple_unknown_nodes:old");
    }

    [Fact]
    public async Task A_strong_start_asks_nothing_of_it()
    {
        var plan = await DecideAsync(Input(ReadyOff(), facts: new FakeGroupFacts { NoOrigin = true }) with { Evidence = new StartEvidence(false, null, false) });

        Started(plan);
    }

    [Theory]
    [InlineData("server_unanswered")]
    [InlineData("instance_evidence_lost")]
    public async Task A_start_waits_while_the_servers_did_not_settle_the_mode(string why)
    {
        var plan = await DecideAsync(Input(ReadyOff()) with { Evidence = new StartEvidence(false, why, true) });

        Blocked(plan, "start.evidence_unknown:" + why);
    }

    [Theory]
    [InlineData(false, false, false, true)]
    [InlineData(false, true, false, false)]
    [InlineData(false, true, true, true)]
    [InlineData(true, false, false, false)]
    [InlineData(true, false, true, false)]
    public void A_simple_start_needs_an_origin_or_an_accepted_refill_for_every_cache(bool atMostOnce, bool noOrigin, bool acceptRefill, bool starts)
    {
        KeyMoveCache cache = new("a", Group, noOrigin, atMostOnce, acceptRefill, null, "l:a:*", k => "l:a:" + k, k => k, "n:a:*", k => "n:a:" + k, k => k);

        var gates = StartGates.Readiness(Known(Input(ReadyOff(), facts: new RegisteredGroupFacts([cache], claimWired: true))) with { Evidence = Simple }, Defaults);

        gates.Where(gate => gate.Gate.StartsWith("start.simple", StringComparison.Ordinal)).Select(gate => gate.ToString())
            .Should().Equal(starts ? [] : ["start.simple_needs_origin:a"]);
    }

    [Fact]
    public async Task Records_that_cannot_share_the_slot_of_the_mark_refuse_only_the_start()
    {
        var plan = await DecideAsync(Known(Input(ReadyOff())) with { Evidence = Simple with { OneSlot = false } });

        Blocked(plan, "start.simple_needs_one_slot:no_hash_tag");
    }

    [Theory]
    [InlineData("s", false, false)]
    [InlineData("s", true, true)]
    [InlineData("", false, true)]
    public async Task A_running_simple_move_takes_no_new_cache_in_that_its_start_would_refuse(string field, bool acceptRefill, bool taken)
    {
        var state = State("S1", caches: "a").With((StateFields.FailoverEvidence, field));
        var fleet = new[] { Advert("n1", ca: "a,b", acks: state), Advert("n2", ca: "a,b", acks: state) };
        KeyMoveCache Cache(string id, bool noOrigin) => new(id, Group, noOrigin, false, acceptRefill, null, $"l:{id}:*", k => $"l:{id}:{k}", k => k, $"n:{id}:*", k => $"n:{id}:{k}", k => k);

        var plan = await DecideAsync(Input(state, fleet, facts: new RegisteredGroupFacts([Cache("a", false), Cache("b", true)])));

        (plan.Kind == StepKind.RebuildCaches).Should().Be(taken);
        plan.AlertList.Should().Contain(new StageAlert("cache_set_drift", "n1,n2"));
        plan.AlertList.Where(alert => alert.Code == "start.simple_needs_origin").Select(alert => alert.Detail).Should().Equal(taken ? [] : ["b"]);
    }

    private static Task<StepPlan> DecideAsync(StepInput input) => StepPlanner.DecideAsync(input, Defaults);

    private static void Started(StepPlan plan) => plan.Should().Match<StepPlan>(p => p.Kind == StepKind.Transit && p.Spec!.Code == "X1");

    private static void Blocked(StepPlan plan, string gate)
    {
        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().ContainSingle(a => a.Code == "start_blocked").Which.Detail.Should().Be(gate);
    }

    private static StepInput Known(StepInput input, params string[] nodes)
    {
        foreach (var node in nodes is [] ? ["n1", "n2"] : nodes)
        {
            input = Advertising(input, node, NodeAdvert.SimpleEvidence);
        }

        return input with { SourceAdvertised = input.Fresh };
    }
}
