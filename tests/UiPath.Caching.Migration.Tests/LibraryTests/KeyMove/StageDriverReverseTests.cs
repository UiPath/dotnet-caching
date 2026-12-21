using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The way back through the leader's loop: FlagLowerHold, the turn-back gates, the steps from returning to off, the step back from copied to copying, holds, and a raise during a reverse.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StageDriverReverseTests(RedisContainerFixture fixture)
{
    private static readonly TimeSpan Ten = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task A_jump_down_from_4_to_2_waits_FlagLowerHold_then_runs_X7_X8_X9_and_X10_when_the_reverse_inventory_is_settled()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        var copied = await ToCopiedAsync(kit);
        kit.Fleet.All(n => n.Fl = 2);

        await StepsAsync(kit, 6, Ten);
        (await kit.StateAsync()).State.Should().Be("S4", "a lower view that lasts less than FlagLowerHold starts no X7");

        var reverse = await kit.StepUntilAsync("S1", "rev", advance: Ten);
        reverse.Should().Match<StateRecord>(s => s.NPop == 1 && s.MoveId == s.Ep && s.Ep > copied.Ep);
        (await kit.StepUntilAsync("S3", "rev")).NPop.Should().Be(1);
        await kit.StepUntilAsync("S4", "rev");

        kit.Mover.Report = null;
        await kit.StepAsync();
        (await kit.StateAsync()).State.Should().Be("S4");
        kit.Alerts.Should().Contain(("stage_pending", "release_inventory_pending"));
        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));

        var off = await kit.StepUntilAsync("S0", "none");
        off.NPop.Should().Be(0);
        kit.Data.Calls.Should().Contain("purge_n");
        kit.Data.Guards.Should().OnlyContain(g => g.Revalidate == null && g.Id.Length > 0, "the sweep of the way back deletes the move's own copies under the identity of its state, and asks nothing of a start");
        kit.Mover.Directions.Should().Contain("rev");
    }

    [Fact]
    public async Task A_refused_release_sweep_keeps_the_group_copied_back_with_a_durable_gate_and_alert()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await ToCopiedAsync(kit);
        kit.Fleet.All(n => n.Fl = 2);
        await kit.StepUntilAsync("S4", "rev", advance: Ten);
        kit.Data.AfterStandardPurge = () => throw new PurgeRefusedException(PurgeRefusal.UnsafeKey, "test refusal");
        await kit.StepAsync();

        var waiting = await kit.StateAsync();
        waiting.Direction.Should().Be("rev");
        waiting.State.Should().Be("S4");
        waiting.Field(StateFields.Blocked).Should().Be("stage_pending:release_sweep:test refusal");
        kit.Alerts.Should().Contain(("stage_pending", "release_sweep:test refusal"));

        (await kit.StepUntilAsync("S0", "none")).Field(StateFields.Blocked).Should().BeEmpty();
    }

    [Fact]
    public async Task A_forced_reverse_counts_the_exception_and_each_bypassed_gate()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        using var overrides = new KeyMoveMeterRecorder(KeyMoveTelemetry.GateOverridesInstrument, kit.Group);
        using var exceptions = new KeyMoveMeterRecorder(KeyMoveTelemetry.ExceptionOperationsInstrument, kit.Group);
        await ToCopiedAsync(kit);
        kit.Fleet.All(n => n.Fl = 2);
        kit.Fleet.Nodes[1].Km = false;
        kit.Fleet.Nodes.Add(new FleetNode("n3") { Age = kit.Options.AdvertFresh + Ten });

        await StepsAsync(kit, 10, Ten);

        (await kit.StateAsync()).State.Should().Be("S4");
        kit.Alerts.Should().Contain(("reverse_blocked", "start.node_list:stale:n3,start.km_support:n2"));
        (await kit.Commands.ApproveAsync(kit.Group, ApprovalKinds.ForceReverse, ApprovalKinds.ConfirmTexts[ApprovalKinds.ForceReverse], "op", CancellationToken.None)).Should().Be(ApproveResult.Stored);

        await kit.StepUntilAsync("S1", "rev", advance: Ten);
        kit.Alerts.Should().Contain(("gate_override", ApprovalKinds.ForceReverse));
        await kit.StepUntilAsync("S3", "rev");

        overrides.Measured.Select(m => (m.Value, Gate: m.Tags["gate"])).Should().Equal(
            (1L, "start.node_list"), (1L, "start.km_support"));
        exceptions.Measured.Should().ContainSingle().Which.Tags["operation"].Should().Be(ApprovalKinds.ForceReverse);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_reverse_completed_by_a_new_leader_counts_only_the_gates_originally_overridden(bool forced)
    {
        var stateOptions = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 1, EvictionPolicy = "noeviction" };
        await using var kit = await DriverKit.CreateAsync(fixture, state: stateOptions);
        kit.Kit.Topology.Probe = _ => new MasterProbe(1, "noeviction");
        kit.Kit.Topology.Wait = (_, _) => 1;
        using var overrides = new KeyMoveMeterRecorder(KeyMoveTelemetry.GateOverridesInstrument, kit.Group);
        using var exceptions = new KeyMoveMeterRecorder(KeyMoveTelemetry.ExceptionOperationsInstrument, kit.Group);
        await ToCopiedAsync(kit);
        kit.Fleet.All(n => n.Fl = 2);
        if (forced)
        {
            kit.Fleet.Nodes[1].Age = kit.Options.AdvertFresh + Ten;
        }
        var confirm = ApprovalKinds.ConfirmTexts[ApprovalKinds.ForceReverse];
        (await kit.Commands.ApproveAsync(kit.Group, ApprovalKinds.ForceReverse, confirm, "op", CancellationToken.None)).Should().Be(ApproveResult.Stored);

        await kit.SetLeaseFenceAsync();
        await kit.StepAsync(kit.Options.FlagLowerHold);
        var interruptedExec = kit.Kit.Topology.Execs + 4;
        kit.Kit.Topology.LoseBeforeApply = exec => exec == interruptedExec;
        var first = await kit.StepAsync();
        first!.Plan.Spec!.Code.Should().Be("X7");
        first.Result!.Outcome.Should().Be(TransitionOutcome.CommitUncertain);
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S1" && s.Direction == "rev" && !s.Durable);
        exceptions.Measured.Should().BeEmpty();
        overrides.Measured.Should().BeEmpty();

        kit.Kit.Topology.LoseBeforeApply = null;
        kit.Fleet.Nodes[1].Age = TimeSpan.Zero;
        await kit.SetLeaseFenceAsync();
        var newLeader = kit.CreateDriver();
        await newLeader.StepAsync(kit.Group, CancellationToken.None);
        kit.Kit.Time.Advance(kit.Options.DurRetry);
        var completed = await newLeader.StepAsync(kit.Group, CancellationToken.None);
        completed!.Plan.Kind.Should().Be(StepKind.Resume);
        completed.Result!.Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.StateAsync()).Durable.Should().BeTrue();
        await newLeader.StepAsync(kit.Group, CancellationToken.None);

        if (forced)
        {
            exceptions.Measured.Should().ContainSingle().Which.Tags["operation"].Should().Be(ApprovalKinds.ForceReverse);
            overrides.Measured.Select(m => (m.Value, Gate: m.Tags["gate"])).Should().Equal((1L, KeyMoveGateIds.StartNodeList));
        }
        else
        {
            exceptions.Measured.Should().BeEmpty();
            overrides.Measured.Should().BeEmpty();
        }
    }

    [Fact]
    public async Task A_hold_never_pauses_the_way_back()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await ToCopiedAsync(kit);
        (await kit.Commands.HoldAsync(kit.Group, "operator pause")).Should().BeTrue();
        kit.Fleet.All(n => n.Fl = 2);

        await kit.StepUntilAsync("S1", "rev", advance: Ten);
        await kit.StepUntilAsync("S3", "rev");
        await kit.StepUntilAsync("S4", "rev");
        (await kit.StateAsync()).HoldOp.Should().Be("operator pause");
    }

    [Fact]
    public async Task X13_is_one_step_back_from_S4_to_S3_after_FlagLowerHold_and_writes_a_new_move_id()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        var copied = await ToCopiedAsync(kit);
        kit.Fleet.All(n => n.Fl = 3);

        await StepsAsync(kit, 5, Ten);
        (await kit.StateAsync()).State.Should().Be("S4");

        var back = await kit.StepUntilAsync("S3", advance: Ten);

        back.MoveId.Should().Be(back.Ep);
        back.Ep.Should().BeGreaterThan(copied.Ep);
    }

    [Fact]
    public async Task A_raise_during_a_reverse_waits_for_S0_and_the_library_then_starts_forward_again_because_the_flag_still_asks()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await ToCopiedAsync(kit);
        kit.Fleet.All(n => n.Fl = 2);
        await kit.StepUntilAsync("S1", "rev", advance: Ten);

        kit.Fleet.All(n => n.Fl = 5);
        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
        await kit.StepUntilAsync("S3", "rev");
        await kit.StepUntilAsync("S4", "rev");
        var off = await kit.StepUntilAsync("S0", "none");

        await kit.SetLeaseFenceAsync();
        var again = await kit.StepUntilAsync("S1");

        again.Ep.Should().BeGreaterThan(off.Ep);
        again.MoveId.Should().Be(again.Ep);
    }

    [Fact]
    public async Task A_further_lowering_during_a_reverse_changes_nothing_and_the_reverse_never_runs_X6()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await ToCopiedAsync(kit);
        kit.Fleet.All(n => n.Fl = 2);
        await kit.StepUntilAsync("S1", "rev", advance: Ten);

        kit.Fleet.All(n => n.Fl = 0);
        var trail = new List<string>();
        for (var n = 0; n < 12; n++)
        {
            var outcome = await kit.StepAsync(Ten);
            trail.Add(outcome?.Plan.Spec?.Code ?? "-");
            if ((await kit.StateAsync()).State == "S4")
            {
                break;
            }
        }

        trail.Should().NotContain("X6");
        (await kit.StateAsync()).Direction.Should().Be("rev");
    }

    [Fact]
    public async Task The_flag_below_5_in_S5_is_ignored_with_an_alert_and_nothing_goes_back()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await ToCopiedAsync(kit);
        var done = await kit.StepUntilAsync("S5", advance: TimeSpan.FromSeconds(30));
        kit.Fleet.All(n => n.Fl = 1);

        await StepsAsync(kit, 12, Ten);

        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S5" && s.Ep == done.Ep);
        kit.Alerts.Should().Contain(("flag_below_closed", kit.Group));
    }

    [Fact]
    public async Task A_hold_and_a_lowered_flag_that_land_during_the_standard_inventory_of_X3_keep_the_group_at_S1()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");

        // The inventory before the switch to copying is where a large group spends minutes; the operator holds and lowers the flag meanwhile.
        kit.Data.Standard = 1;
        kit.Data.AfterFirstCount = async () =>
        {
            (await kit.Commands.HoldAsync(kit.Group, "pause")).Should().BeTrue();
            kit.Fleet.All(n => n.Fl = 2);
        };

        await StepsAsync(kit, 5, TimeSpan.FromSeconds(1));

        var state = await kit.StateAsync();
        state.State.Should().NotBe("S3", "the hold and the lowered flag landed before X3 was published");
        state.HoldOp.Should().Be("pause");
    }

    [Fact]
    public async Task A_flag_lowered_during_the_standard_inventory_of_X3_keeps_the_group_out_of_S3()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Data.Standard = 1;
        kit.Data.AfterFirstCount = () =>
        {
            kit.Fleet.All(n => n.Fl = 2);
            return Task.CompletedTask;
        };

        await StepsAsync(kit, 5, TimeSpan.FromSeconds(1));

        (await kit.StateAsync()).State.Should().NotBe("S3", "the flag was lowered before X3 was published");
    }

    [Fact]
    public async Task A_flag_lowered_during_the_standard_inventory_of_X3_calls_X3_off_though_the_new_plan_is_also_a_transition()
    {
        await using var kit = await DriverKit.CreateAsync(fixture, options: new StageDriverOptions { NodeListStableWindow = TimeSpan.Zero, AckStableWindow = TimeSpan.Zero, CopiedSoak = TimeSpan.Zero, FlagLowerHold = TimeSpan.Zero });
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Data.Standard = 1;
        kit.Data.AfterFirstCount = () =>
        {
            kit.Fleet.All(n => n.Fl = 2);
            return Task.CompletedTask;
        };

        await kit.StepAsync();

        (await kit.StateAsync()).State.Should().Be("S1", "the plan after the inventory is X6, not the X3 it was decided as");
    }

    [Fact]
    public async Task A_standard_inventory_that_stopped_before_X3_publishes_nothing_and_the_next_pass_plans_again()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Data.Stopped = true;

        await StepsAsync(kit, 3, TimeSpan.FromSeconds(1));

        (await kit.StateAsync()).State.Should().Be("S1", "a stopped walk is not an empty one");
        kit.Alerts.Should().NotContain(a => a.Detail == "standard_keys_remain");
        kit.Data.Stopped = false;
        await kit.StepUntilAsync("S3");
    }

    [Fact]
    public async Task A_flag_lowered_during_the_start_inventory_still_publishes_X1_and_X6_takes_the_group_back_to_S0()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        // The start inventory runs inside the planner and the start has no pre-step, so only the way back undoes a flag lowered during it.
        kit.Data.DuringCount = () =>
        {
            kit.Fleet.All(n => n.Fl = 2);
            return Task.CompletedTask;
        };

        await kit.StepUntilAsync("S1");
        await kit.StepUntilAsync("S0", "none", advance: Ten);
    }

    [Fact]
    public async Task A_hold_set_during_the_standard_inventory_of_X3_keeps_the_group_at_S1()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Data.Standard = 1;
        kit.Data.AfterFirstCount = async () => (await kit.Commands.HoldAsync(kit.Group, "pause")).Should().BeTrue();

        await StepsAsync(kit, 5, TimeSpan.FromSeconds(1));

        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S1" && s.HoldOp == "pause");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_hold_that_lands_after_the_last_check_refuses_X3_at_its_publication(bool useScripts)
    {
        HoldBeforeRunSequence? probe = null;
        await using var kit = await DriverKit.CreateAsync(fixture, useScripts, wrapSequence: inner => probe = new HoldBeforeRunSequence(inner));
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        probe!.BeforeRun = async target =>
        {
            target.State.Should().Be("S3");
            (await kit.Commands.HoldAsync(kit.Group, "pause")).Should().BeTrue();
        };

        await StepsAsync(kit, 3, TimeSpan.FromSeconds(1));

        probe.BeforeRun.Should().BeNull("X3 reached its publication");
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S1" && s.HoldOp == "pause");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_hold_that_lands_after_the_last_check_does_not_refuse_X6(bool useScripts)
    {
        HoldBeforeRunSequence? probe = null;
        await using var kit = await DriverKit.CreateAsync(fixture, useScripts, wrapSequence: inner => probe = new HoldBeforeRunSequence(inner));
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        probe!.BeforeRun = async _ => (await kit.Commands.HoldAsync(kit.Group, "pause")).Should().BeTrue();
        kit.Fleet.All(n => n.Fl = 2);

        await kit.StepUntilAsync("S0", "none", advance: Ten);

        probe.BeforeRun.Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_hold_that_lands_after_the_last_check_does_not_refuse_X7(bool useScripts)
    {
        HoldBeforeRunSequence? probe = null;
        await using var kit = await DriverKit.CreateAsync(fixture, useScripts, wrapSequence: inner => probe = new HoldBeforeRunSequence(inner));
        await ToCopiedAsync(kit);
        probe!.BeforeRun = async target =>
        {
            target.State.Should().Be("S1");
            (await kit.Commands.HoldAsync(kit.Group, "pause")).Should().BeTrue();
        };
        kit.Fleet.All(n => n.Fl = 2);

        await kit.StepUntilAsync("S1", "rev", advance: Ten);

        probe.BeforeRun.Should().BeNull();
        (await kit.StateAsync()).HoldOp.Should().Be("pause");
    }

    [Fact]
    public async Task Resume_clears_the_operator_hold_and_forward_continues()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        await kit.Commands.HoldAsync(kit.Group, "pause");

        await StepsAsync(kit, 5, TimeSpan.FromSeconds(1));
        (await kit.StateAsync()).State.Should().Be("S1");
        kit.Alerts.Should().Contain(("held", "op:pause"));

        (await kit.Commands.ResumeAsync(kit.Group, TestContext.Current.CancellationToken)).Resumed.Should().BeTrue();
        await kit.StepUntilAsync("S3");
    }

    [Fact]
    public async Task A_node_without_the_key_move_token_sets_the_automatic_hold_and_the_leader_clears_it_when_the_cause_is_gone()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Fleet.Nodes[1].Km = false;

        await StepsAsync(kit, 4, TimeSpan.FromSeconds(1));
        var held = await kit.StateAsync();
        held.State.Should().Be("S1");
        held.HoldAuto.Should().Be("no_km:n2");

        kit.Fleet.Nodes[1].Km = true;
        await kit.StepUntilAsync("S3");
        (await kit.StateAsync()).HoldAuto.Should().BeEmpty();
    }

    [Fact]
    public async Task A_canary_over_its_threshold_holds_X4_and_a_clean_pass_clears_only_the_automatic_hold()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S3");
        kit.Mover.Report = FakeMoverStatus.Drained(canary: 6, ("a", 0));
        await kit.Commands.HoldAsync(kit.Group, "operator");

        await StepsAsync(kit, 4, TimeSpan.FromSeconds(1));
        var held = await kit.StateAsync();
        held.Should().Match<StateRecord>(s => s.State == "S3" && s.HoldAuto == "canary" && s.HoldOp == "operator");

        kit.Mover.Report = FakeMoverStatus.Drained(canary: 0, ("a", 0));
        await StepsAsync(kit, 3, TimeSpan.FromSeconds(1));
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.HoldAuto == string.Empty && s.HoldOp == "operator" && s.State == "S3");

        await kit.Commands.ResumeAsync(kit.Group, TestContext.Current.CancellationToken);
        await kit.StepUntilAsync("S4");
    }

    private static async Task<StateRecord> ToCopiedAsync(DriverKit kit)
    {
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S3");
        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
        kit.Mover.Inventory = new Dictionary<string, long> { ["a"] = 0 };
        return await kit.StepUntilAsync("S4");
    }

    private static async Task StepsAsync(DriverKit kit, int count, TimeSpan advance)
    {
        for (var n = 0; n < count; n++)
        {
            await kit.StepAsync(advance);
        }
    }
}
