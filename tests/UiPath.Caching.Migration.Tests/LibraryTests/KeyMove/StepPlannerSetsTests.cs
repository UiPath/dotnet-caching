using UiPath.Caching.Migration.KeyMove;
using static UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.PlannerKit;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The receiving-side checks: a step that leaves a side behind waits until that side of the set caches holds no set, or deletes what an approval covers.
public class StepPlannerSetsTests
{
    private static readonly StateRecord Preparing = State("S1", ep: 11, prev: "S0:none:0:10:id10");
    private static readonly StateRecord Switching = State("S2", ep: 12, prev: "S1:fwd:0:11:id11");
    private static readonly StateRecord Copied = State("S4", ep: 14, nPop: 1, prev: "S3:fwd:1:13:id13").With((StateFields.CopiedAt, "0")) with { Residue = new Dictionary<string, long> { ["a"] = 0 } };
    private static readonly StateRecord CopiedBack = State("S4", "rev", ep: 17, nPop: 1, prev: "S3:rev:1:16:id16", residue: new Dictionary<string, long> { ["a"] = 0 }).With((StateFields.ResidueId, "id17"));
    private static readonly SetResidue Left = new([("l:queue:a", 2), ("l:queue:b", 1)]);

    public static TheoryData<string> Steps() => ["X5", "X6", "X6 from switching", "X10"];

    [Theory]
    [MemberData(nameof(Steps))]
    public async Task A_step_waits_while_the_side_it_leaves_holds_a_set(string step)
    {
        var (state, side, code, gate, input) = Case(step);
        var asked = new List<string>();

        var plan = await DecideAsync(input(state, Sets(asked, Left)));

        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert(code, $"{gate}:sets=2,members=3"));
        asked.Should().Equal(side);
    }

    [Theory]
    [MemberData(nameof(Steps))]
    public async Task A_step_waits_for_a_count_of_the_side_it_leaves_that_has_not_finished(string step)
    {
        var (state, _, code, gate, input) = Case(step);

        var plan = await DecideAsync(input(state, Sets([], null)));

        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert(code, $"{gate}:{StartGates.InventoryPending}"));
    }

    [Fact]
    public async Task A_start_waits_for_a_count_of_the_receiving_side_that_has_not_finished()
    {
        var plan = await DecideAsync(Input(ReadyOff(), sets: Sets([], null)));

        plan.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert("start_blocked", $"{KeyMoveGateIds.StartReceivingSets}:{StartGates.InventoryPending}"));
    }

    [Theory]
    [MemberData(nameof(Steps))]
    public async Task A_step_runs_once_the_side_it_leaves_holds_no_set(string step)
    {
        var (state, _, _, _, input) = Case(step);

        var plan = await DecideAsync(input(state, Sets([], SetResidue.None)));

        plan.Spec!.Code.Should().Be(step.Split(' ')[0]);
    }

    [Theory]
    [MemberData(nameof(Steps))]
    public async Task An_approval_that_covers_the_sets_left_deletes_them_and_one_that_does_not_is_void(string step)
    {
        var (state, side, code, gate, input) = Case(step);

        var plan = await DecideAsync(input(state.ApprovedDiscard(Left), Sets([], Left)));

        plan.Kind.Should().Be(StepKind.DiscardSets);
        plan.Discard.Should().Be((side, Left));

        var popped = new SetResidue([("l:queue:a", 1), ("l:queue:b", 1)]);
        var stale = await DecideAsync(input(state.ApprovedDiscard(Left), Sets([], popped)));
        stale.Kind.Should().Be(StepKind.None, "a pop since the approval changed what it covers");
        stale.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert(code, $"{gate}:sets=2,members=2"));

        var earlier = state with { Ep = state.Ep - 1, Id = "id" + (state.Ep - 1) };
        var other = await DecideAsync(input(state.With((StateFields.ApprovalPrefix + ApprovalKinds.DrainDiscard, new Approval(ApprovalKinds.DrainDiscard, earlier.Identity, Left.Digest, "op", "ok").Encode())), Sets([], Left)));
        other.Kind.Should().Be(StepKind.None, "an approval of another identity covers nothing");
    }

    [Fact]
    public async Task The_start_refuses_a_set_on_the_new_side()
    {
        var asked = new List<string>();

        var plan = await DecideAsync(Input(ReadyOff(), sets: Sets(asked, Left)));

        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert("start_blocked", $"{KeyMoveGateIds.StartReceivingSets}:receiving_not_empty:sets=2,members=3"));
        asked.Should().Equal(DrainSides.New);
        (await DecideAsync(Input(ReadyOff(), sets: Sets([], SetResidue.None)))).Spec!.Code.Should().Be("X1");
    }

    [Theory]
    [MemberData(nameof(Steps))]
    public async Task A_node_keying_a_set_on_the_new_side_holds_the_step_though_the_leader_holds_no_set(string step)
    {
        var (state, _, code, _, input) = Case(step);

        var plan = await DecideAsync(Advertising(input(state, null), "n2", NodeAdvert.NewSideSets(Group, ["q"])));

        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().Contain(new StageAlert(code, $"{KeyMoveGateIds.SetsNewSideBeforeDone}:q on n2"));
    }

    [Theory]
    [MemberData(nameof(Steps))]
    public async Task Over_two_instances_a_set_keyed_the_same_on_both_sides_holds_no_step(string step)
    {
        var (state, _, _, _, input) = Case(step);

        var plan = await DecideAsync(Advertising(input(state, null), "n2", NodeAdvert.NewSideSets(Group, ["q"])) with { Facts = new FakeGroupFacts { NewSideSets = ["q"], OnInstances = true } });

        plan.AlertList.Should().NotContain(a => a.Detail.Contains(KeyMoveGateIds.SetsNewSideBeforeDone, StringComparison.Ordinal));
    }

    [Theory]
    [MemberData(nameof(Steps))]
    public async Task The_leader_keying_a_set_on_the_new_side_holds_the_step_with_no_advert_of_its_own(string step)
    {
        var (state, _, code, _, input) = Case(step);

        var plan = await DecideAsync(input(state, null) with { Facts = new FakeGroupFacts { NewSideSets = ["q"] } });

        plan.Kind.Should().Be(StepKind.None);
        plan.AlertList.Should().Contain(new StageAlert(code, $"{KeyMoveGateIds.SetsNewSideBeforeDone}:q"));
    }

    [Theory]
    [InlineData("X5", KeyMoveGateIds.CloseStreamsDrained)]
    [InlineData("X10", KeyMoveGateIds.WayBackStreamsDrained)]
    public async Task A_step_out_of_copied_waits_while_a_stream_is_not_retired_and_runs_once_every_one_is(string step, string gate)
    {
        var (state, _, code, _, input) = Case(step);

        var waits = await DecideAsync(input(state, null) with { StreamsLeft = () => Task.FromResult<string?>("s1=NotDrained") });
        var runs = await DecideAsync(input(state, null) with { StreamsLeft = () => Task.FromResult<string?>(null) });

        waits.Kind.Should().Be(StepKind.None);
        waits.AlertList.Should().ContainSingle().Which.Should().Be(new StageAlert(code, $"{gate}:s1=NotDrained"));
        runs.Spec!.Code.Should().Be(step);
    }

    // The way back at copied stops publishing on the destination only once no node of an older build, which takes the destination alone in forward copying
    // or copied, is left behind by the turn back: such a node would miss what is published on the source alone.
    [Fact]
    public async Task The_way_back_at_copied_stamps_source_only_publishing_once_every_fresh_node_acknowledged_and_no_older_node_is_left_behind()
    {
        var (state, _, _, _, input) = Case("X10");
        var onInstances = new FakeGroupFacts { OnInstances = true };
        var waiting = input(state, null) with { Facts = onInstances, StreamsLeft = () => Task.FromResult<string?>("s1=NotDrained") };

        (await DecideAsync(waiting)).FieldList.Should().Contain((StateFields.WayBackSourceOnly, state.Id));

        var older = Advert("old", listensBoth: false, acks: Copied) with { Age = TimeSpan.FromMinutes(1) };
        var behind = await DecideAsync(waiting with { Advertised = [.. waiting.Advertised, older] });
        behind.FieldList.Should().NotContain(f => f.Field == StateFields.WayBackSourceOnly, "a node of an older build left at forward copied hears the destination alone");
        behind.AlertList.Should().Contain(new StageAlert("stage_pending", $"{KeyMoveGateIds.WayBackSourceOnly}:old"));

        var upgraded = Advert("old", acks: Copied) with { Age = TimeSpan.FromMinutes(1) };
        (await DecideAsync(waiting with { Advertised = [.. waiting.Advertised, upgraded] })).FieldList.Should().Contain((StateFields.WayBackSourceOnly, state.Id), "a node that takes both sides in forward copied misses nothing");

        var acknowledged = Advert("old", listensBoth: false, acks: state);
        (await DecideAsync(waiting with { Fresh = [.. waiting.Fresh, acknowledged], Advertised = [.. waiting.Advertised, acknowledged] })).FieldList.Should().Contain((StateFields.WayBackSourceOnly, state.Id), "an older node that acknowledged the way back listens on the source");

        (await DecideAsync(input(state.With((StateFields.WayBackSourceOnly, state.Id)), null) with { Facts = onInstances })).FieldList.Should().BeEmpty("a stamp is written once");
        (await DecideAsync(waiting with { Facts = new FakeGroupFacts() })).FieldList.Should().BeEmpty("a move in one instance publishes once");
    }

    // The router refreshes its two adverts apart, so a node of an older build may still be listed on the source after its destination entry was pruned.
    [Fact]
    public async Task The_way_back_at_copied_holds_the_stamp_for_an_older_node_listed_on_the_source_alone_or_a_source_list_it_could_not_read()
    {
        var (state, _, _, _, input) = Case("X10");
        var waiting = input(state, null) with { Facts = new FakeGroupFacts { OnInstances = true }, StreamsLeft = () => Task.FromResult<string?>(null) };
        var older = Advert("old", listensBoth: false, acks: Copied) with { Age = TimeSpan.FromMinutes(1) };

        var behind = await DecideAsync(waiting with { SourceAdvertised = [.. waiting.Advertised, older] });
        behind.FieldList.Should().NotContain(f => f.Field == StateFields.WayBackSourceOnly, "the older node is still listed on the source");
        behind.AlertList.Should().Contain(new StageAlert("stage_pending", $"{KeyMoveGateIds.WayBackSourceOnly}:old"));

        var unread = await DecideAsync(waiting with { SourceAdvertised = null });
        unread.FieldList.Should().NotContain(f => f.Field == StateFields.WayBackSourceOnly, "an unread node list may hold an older node");
        unread.AlertList.Should().Contain(new StageAlert("stage_pending", $"{KeyMoveGateIds.WayBackSourceOnly}:src_unread"));

        // A node whose destination advert acknowledged the way back adopted it, whatever its older source advert says.
        var acknowledged = Advert("old", listensBoth: false, acks: state);
        var mixed = waiting with { Fresh = [.. waiting.Fresh, acknowledged], Advertised = [.. waiting.Advertised, acknowledged], SourceAdvertised = [.. waiting.Advertised, older] };
        (await DecideAsync(mixed)).FieldList.Should().Contain((StateFields.WayBackSourceOnly, state.Id));
    }

    // A router restarted on an earlier build under the same identity can leave an advert of each build, one per node list; the newer one's token does not
    // speak for the node that runs now.
    [Fact]
    public async Task A_node_with_an_advert_of_an_earlier_build_on_either_list_holds_the_stamp_unless_it_acknowledged_the_way_back()
    {
        var (state, _, _, _, input) = Case("X10");
        var waiting = input(state, null) with { Facts = new FakeGroupFacts { OnInstances = true }, StreamsLeft = () => Task.FromResult<string?>(null) };
        var before = Advert("n3", acks: Copied) with { Age = TimeSpan.FromMinutes(1) };
        var restarted = Advert("n3", listensBoth: false, acks: Copied) with { Age = TimeSpan.FromMinutes(1) };

        var plan = await DecideAsync(waiting with { Advertised = [.. waiting.Advertised, before], SourceAdvertised = [.. waiting.Advertised, restarted] });

        plan.FieldList.Should().NotContain(f => f.Field == StateFields.WayBackSourceOnly);
        plan.AlertList.Should().Contain(new StageAlert("stage_pending", $"{KeyMoveGateIds.WayBackSourceOnly}:n3"));
    }

    // A group with no stream to retire, on Pub/Sub or with broadcast off, steps out of the way back at copied as before: no stamp, no wait.
    [Fact]
    public async Task A_way_back_with_no_stream_writes_no_stamp_and_waits_on_no_node_list()
    {
        var (state, _, _, _, input) = Case("X10");
        var onInstances = input(state, null) with { Facts = new FakeGroupFacts { OnInstances = true }, StreamsLeft = null };

        var plan = await DecideAsync(onInstances);
        plan.Spec!.Code.Should().Be("X10");
        plan.FieldList.Should().NotContain(f => f.Field == StateFields.WayBackSourceOnly, "the nodes keep publishing on both instances, as without the stamp");

        (await DecideAsync(onInstances with { SourceAdvertised = null })).Spec!.Code.Should().Be("X10");
    }

    // The stamp is part of the rollback, which goes on while the contract journal cannot be read; an explicit contract hold still stops it.
    [Fact]
    public async Task The_stamp_is_written_while_the_contract_journal_is_unavailable_but_not_under_a_contract_hold()
    {
        var (state, _, _, _, input) = Case("X10");
        static Task<string?> Streams() => Task.FromResult<string?>(null);
        var outage = state with { ContractJournalUnavailable = true };

        var held = await DecideAsync(input(outage, null) with { Facts = new FakeGroupFacts { OnInstances = true }, StreamsLeft = Streams });
        held.Kind.Should().Be(StepKind.None);
        held.FieldList.Should().Equal((StateFields.WayBackSourceOnly, state.Id));

        var hold = outage with { HoldAuto = StateFields.ContractHoldPrefix + "x" };
        (await DecideAsync(input(hold, null) with { Facts = new FakeGroupFacts { OnInstances = true }, StreamsLeft = Streams })).FieldList.Should().BeEmpty();

        var stamped = outage.With((StateFields.WayBackSourceOnly, state.Id));
        (await DecideAsync(input(stamped, null) with { Facts = new FakeGroupFacts { OnInstances = true }, StreamsLeft = Streams })).Spec!.Code.Should().Be("X10", "X10 runs through a journal outage once the stamp is in");
    }

    // The destination's streams are retired only once the stamp is written: before it, every node still publishes there.
    [Fact]
    public async Task Over_two_instances_the_way_back_retires_no_stream_before_the_stamp_is_written()
    {
        var (state, _, code, _, input) = Case("X10");
        var asked = 0;
        var onInstances = new FakeGroupFacts { OnInstances = true };
        Task<string?> Streams()
        {
            asked++;
            return Task.FromResult<string?>(null);
        }

        var unstamped = await DecideAsync(input(state, null) with { Facts = onInstances, StreamsLeft = Streams });
        unstamped.Kind.Should().Be(StepKind.None);
        unstamped.AlertList.Should().Contain(new StageAlert(code, $"{KeyMoveGateIds.WayBackStreamsDrained}:{KeyMoveGateIds.WayBackSourceOnly}"));
        unstamped.FieldList.Should().Contain((StateFields.WayBackSourceOnly, state.Id), "the stamp goes out on this step and the retire follows on a later one");
        asked.Should().Be(0);

        (await DecideAsync(input(state.With((StateFields.WayBackSourceOnly, state.Id)), null) with { Facts = onInstances, StreamsLeft = Streams })).Spec!.Code.Should().Be("X10");
        asked.Should().Be(1);
    }

    // A node of an earlier build publishes on the destination whatever the stamp says, so a retire that waits names it.
    [Fact]
    public async Task A_stamped_way_back_that_waits_on_a_stream_names_the_nodes_of_an_earlier_build()
    {
        var (state, _, _, _, input) = Case("X10");
        var stamped = state.With((StateFields.WayBackSourceOnly, state.Id));
        var acknowledged = Advert("old", listensBoth: false, acks: stamped);
        var waiting = input(stamped, null) with { Facts = new FakeGroupFacts { OnInstances = true }, StreamsLeft = () => Task.FromResult<string?>("s1=NotDrained") };

        var plan = await DecideAsync(waiting with { Fresh = [.. waiting.Fresh, acknowledged], Advertised = [.. waiting.Advertised, acknowledged] });

        plan.AlertList.Should().Contain(new StageAlert("stage_pending", $"{KeyMoveGateIds.WayBackSourceOnly}:publishing=old"));
        (await DecideAsync(waiting)).AlertList.Should().NotContain(a => a.Detail.StartsWith(KeyMoveGateIds.WayBackSourceOnly, StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_group_with_no_set_cache_reads_no_side()
    {
        (await DecideAsync(Input(ReadyOff()))).Spec!.Code.Should().Be("X1");
        (await DecideAsync(Case("X5").Input(Case("X5").State, null))).Spec!.Code.Should().Be("X5");
    }

    private static (StateRecord State, string Side, string Code, string Gate, Func<StateRecord, Func<string, Task<SetResidue?>>?, StepInput> Input) Case(string step)
    {
        var drained = new FakeMoverStatus { Report = FakeMoverStatus.Drained(0, ("a", 0)), Inventory = new Dictionary<string, long> { ["a"] = 0 } };
        return step switch
        {
            "X5" => (Copied, DrainSides.Old, "close_pending", KeyMoveGateIds.CloseSetsDrained, (s, sets) => Input(s, flag: Verdict(min: 5, confirmed: TimeSpan.FromHours(1)), mover: drained, sets: sets)),
            "X6" => (Preparing, DrainSides.New, "receiving_not_empty", KeyMoveGateIds.WayBackSetsDrained, (s, sets) => Input(s, flag: Verdict(min: 3, lowered: 2), sets: sets)),
            "X6 from switching" => (Switching, DrainSides.New, "receiving_not_empty", KeyMoveGateIds.WayBackSetsDrained, (s, sets) => Input(s, flag: Verdict(min: 3, lowered: 2), sets: sets)),
            _ => (CopiedBack, DrainSides.New, "receiving_not_empty", KeyMoveGateIds.WayBackSetsDrained, (s, sets) => Input(s, mover: drained, sets: sets)),
        };
    }

    private static Func<string, Task<SetResidue?>> Sets(List<string> asked, SetResidue? residue) => side =>
    {
        asked.Add(side);
        return Task.FromResult(residue);
    };

    private static Task<StepPlan> DecideAsync(StepInput input) => StepPlanner.DecideAsync(input, Defaults);
}
