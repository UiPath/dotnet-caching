using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A leader that stops, or whose approval runs out, once the control records of a step committed and before its state did.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveStoppedLeaderTests(TwoServerFixture fixture)
{
    private const int Lowered = 0;
    private const int Copying = 3;
    private const int Copied = 4;
    private const int Done = 5;

    // The evidence of the fleet lives six seconds, of which its clock regression bound takes three.
    private static readonly Dictionary<string, string> ShortEvidence = new()
    {
        ["Redis:FormatNegotiation:LivenessWindow"] = "00:00:06",
        ["Redis:FormatNegotiation:AdvertiseInterval"] = "00:00:01",
    };

    // Longer than an approval lives, shorter than the lease.
    private static readonly TimeSpan PastApproval = TimeSpan.FromSeconds(7);

    // Short enough for the node entries to stay fresh between two steps.
    private static readonly TimeSpan StepPause = TimeSpan.FromSeconds(2);

    public static TheoryData<string, bool> GatedSteps => new()
    {
        { KeyMoveStates.Preparing, false },
        { KeyMoveStates.Switching, true },
        { KeyMoveStates.Copying, true },
        { KeyMoveStates.Copying, false },
        { KeyMoveStates.Done, false },
    };

    [Theory]
    [MemberData(nameof(GatedSteps))]
    public async Task Another_leader_completes_the_step_its_leader_left_half_committed(string stage, bool noOrigin)
    {
        await using var fleet = await StartAsync(noOrigin);
        var history = new InstanceMoveHistory();
        var load = new InstanceMoveEndToEndTests.Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await BeforeAsync(fleet, stage, noOrigin);

        var stuck = await fleet.CutCommitAsync(stage, () => throw new InstanceMoveFleet.LeaderStoppedException());
        await fleet.StopLeaderAsync();
        (await fleet.StateAsync()).Should().Match<StateRecord>(state => state.Id == stuck.Id && !state.Durable);

        (await fleet.AdvanceAsync(stage)).Id.Should().Be(stuck.Id, "the pending step completes, no other one replaces it");
        await LoadAsync(load, stage);
        history.Violations.Should().BeEmpty();
    }

    [Theory]
    [MemberData(nameof(GatedSteps))]
    public async Task A_half_committed_step_completes_with_a_node_that_started_after_its_leader_stopped(string stage, bool noOrigin)
    {
        await using var fleet = await StartAsync(noOrigin);
        var history = new InstanceMoveHistory();
        var load = new InstanceMoveEndToEndTests.Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await BeforeAsync(fleet, stage, noOrigin);
        var stuck = await fleet.CutCommitAsync(stage, () => throw new InstanceMoveFleet.LeaderStoppedException());
        await fleet.StopLeaderAsync();

        (await fleet.JoinAsync()).Monitor.KnowsNoState(InstanceMoveFleet.Group).Should().BeTrue();
        await RefuseWritesAsync(fleet, node: 1);

        (await fleet.AdvanceAsync(stage)).Id.Should().Be(stuck.Id, "the pending step completes, no other one replaces it");
        await LoadAsync(load, stage);
        history.Violations.Should().BeEmpty();
    }

    [Theory]
    [MemberData(nameof(GatedSteps))]
    public async Task A_half_committed_step_completes_when_every_node_is_new(string stage, bool noOrigin)
    {
        await using var fleet = await StartAsync(noOrigin);
        var history = new InstanceMoveHistory();
        var load = new InstanceMoveEndToEndTests.Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await BeforeAsync(fleet, stage, noOrigin);
        var stuck = await fleet.CutCommitAsync(stage, () => throw new InstanceMoveFleet.LeaderStoppedException());
        await fleet.StopLeaderAsync();

        await fleet.RestartAllAsync();
        await RefuseWritesAsync(fleet, node: 0);

        (await fleet.AdvanceAsync(stage)).Id.Should().Be(stuck.Id, "the pending step completes, no other one replaces it");
        await LoadAsync(load, stage);
        history.Violations.Should().BeEmpty();
    }

    [Fact]
    public async Task A_move_whose_nodes_are_all_new_after_each_half_committed_step_reaches_its_end()
    {
        await using var fleet = await StartAsync(noOrigin: false);
        var history = new InstanceMoveHistory();
        var load = new InstanceMoveEndToEndTests.Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Stages(noOrigin: false))
        {
            await fleet.SetFlagAsync(flag);
            if (stage != KeyMoveStates.Copied)
            {
                await fleet.CutCommitAsync(stage, () => throw new InstanceMoveFleet.LeaderStoppedException());
                await fleet.ReleaseLeaseAsync();
                await fleet.RestartAllAsync();
            }

            await fleet.AdvanceAsync(stage);
            await LoadAsync(load, stage);
        }

        history.Violations.Should().BeEmpty();
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing, false)]
    [InlineData(KeyMoveStates.Switching, true)]
    [InlineData(KeyMoveStates.Copying, false)]
    public async Task A_step_completed_by_new_nodes_with_the_flag_at_zero_then_goes_back(string stage, bool noOrigin)
    {
        await using var fleet = await StartAsync(noOrigin);
        var history = new InstanceMoveHistory();
        var load = new InstanceMoveEndToEndTests.Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await BeforeAsync(fleet, stage, noOrigin);
        var stuck = await fleet.CutCommitAsync(stage, () => throw new InstanceMoveFleet.LeaderStoppedException());
        await fleet.StopLeaderAsync();
        await fleet.RestartAllAsync();

        await fleet.SetFlagAsync(Lowered);
        (await fleet.AdvanceAsync(stage)).Id.Should().Be(stuck.Id);
        await LoadAsync(load, stage);

        await fleet.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse, steps: 60);
        await load.StageAsync("back at " + KeyMoveStates.Off);
        history.Violations.Should().BeEmpty();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_exit_whose_leader_stopped_before_the_marker_completes_with_nodes_that_started_since(bool everyNode)
    {
        await using var fleet = await StartAsync(noOrigin: false);
        var history = new InstanceMoveHistory();
        var load = new InstanceMoveEndToEndTests.Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await BeforeAsync(fleet, KeyMoveStates.Done, noOrigin: false);
        var stuck = await fleet.CutCommitAsync(KeyMoveStates.Done, () => throw new InstanceMoveFleet.LeaderStoppedException(), at: InstanceMoveFleet.CommitCut.ExitEntered);
        await fleet.StopLeaderAsync();

        await (everyNode ? fleet.RestartAllAsync() : fleet.JoinAsync());
        await RefuseWritesAsync(fleet, node: 1);

        (await fleet.AdvanceAsync(KeyMoveStates.Done)).Id.Should().Be(stuck.Id, "the pending exit completes, no other one replaces it");
        await LoadAsync(load, KeyMoveStates.Done);
        history.Violations.Should().BeEmpty();
    }

    [Theory]
    [MemberData(nameof(GatedSteps))]
    public async Task A_half_committed_step_waits_for_the_work_a_new_node_began_before_it_read_the_step(string stage, bool noOrigin)
    {
        await using var fleet = await StartAsync(noOrigin);
        await BeforeAsync(fleet, stage, noOrigin);
        var stuck = await fleet.CutCommitAsync(stage, () => throw new InstanceMoveFleet.LeaderStoppedException());
        await fleet.StopLeaderAsync();

        // The node starts without the record, so its unit is older than its first read of the step.
        var held = await fleet.CopyStateAsync();
        await fleet.DropStateAsync();
        var joined = await fleet.JoinAsync();
        var unit = joined.Gate.EnterIdle(InstanceMoveFleet.Group);
        await fleet.RestoreStateAsync(held);

        await PassAsync(fleet);
        (await fleet.StateAsync()).Should().Match<StateRecord>(state => state.Id == stuck.Id && !state.Durable, "a plain write may still be under way");

        unit.Dispose();
        (await fleet.AdvanceAsync(stage)).Id.Should().Be(stuck.Id);
    }

    [Theory]
    [MemberData(nameof(GatedSteps))]
    public async Task A_step_that_stopped_before_its_commit_marker_waits_for_a_node_that_started_since(string stage, bool noOrigin)
    {
        await using var fleet = await StartAsync(noOrigin);
        await BeforeAsync(fleet, stage, noOrigin);
        var stuck = await fleet.CutCommitAsync(stage, () => throw new InstanceMoveFleet.LeaderStoppedException(), at: InstanceMoveFleet.CommitCut.Pending);
        await fleet.StopLeaderAsync();
        await fleet.JoinAsync();

        await PassAsync(fleet);

        (await fleet.StateAsync()).Should().Match<StateRecord>(state => state.Id == stuck.Id && !state.Durable && !state.HasBegunCommit);
    }

    [Theory]
    [MemberData(nameof(GatedSteps))]
    public async Task The_same_leader_completes_the_step_whose_approval_ran_out_half_committed(string stage, bool noOrigin)
    {
        await using var fleet = await StartAsync(noOrigin);
        var history = new InstanceMoveHistory();
        var load = new InstanceMoveEndToEndTests.Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await BeforeAsync(fleet, stage, noOrigin);

        var stuck = await fleet.CutCommitAsync(stage, () => fleet.Clock.Advance(PastApproval));
        (await fleet.StateAsync()).Should().Match<StateRecord>(state => state.Id == stuck.Id && !state.Durable, "no evidence that old commits the state");

        (await fleet.AdvanceAsync(stage)).Id.Should().Be(stuck.Id, "the pending step completes, no other one replaces it");
        await LoadAsync(load, stage);
        history.Violations.Should().BeEmpty();
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing, false)]
    [InlineData(KeyMoveStates.Switching, true)]
    [InlineData(KeyMoveStates.Copying, true)]
    [InlineData(KeyMoveStates.Copying, false)]
    public async Task A_half_committed_step_completes_with_the_flag_at_zero_and_the_group_then_goes_back(string stage, bool noOrigin)
    {
        await using var fleet = await StartAsync(noOrigin);
        var history = new InstanceMoveHistory();
        var load = new InstanceMoveEndToEndTests.Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await BeforeAsync(fleet, stage, noOrigin);
        var stuck = await fleet.CutCommitAsync(stage, () => throw new InstanceMoveFleet.LeaderStoppedException());
        await fleet.StopLeaderAsync();

        await fleet.SetFlagAsync(Lowered);
        (await fleet.AdvanceAsync(stage)).Id.Should().Be(stuck.Id, "the pending step completes, no other one replaces it");
        await LoadAsync(load, stage);

        await fleet.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse, steps: 60);
        await load.StageAsync("back at " + KeyMoveStates.Off);
        history.Violations.Should().BeEmpty();
    }

    [Fact]
    public async Task A_half_committed_step_to_done_completes_with_the_flag_at_zero()
    {
        await using var fleet = await StartAsync(noOrigin: false);
        await BeforeAsync(fleet, KeyMoveStates.Done, noOrigin: false);
        var stuck = await fleet.CutCommitAsync(KeyMoveStates.Done, () => throw new InstanceMoveFleet.LeaderStoppedException());
        await fleet.StopLeaderAsync();

        await fleet.SetFlagAsync(Lowered);

        (await fleet.AdvanceAsync(KeyMoveStates.Done)).Id.Should().Be(stuck.Id);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_move_whose_every_gated_step_is_cut_reaches_its_end_and_the_app_keeps_its_values(bool noOrigin)
    {
        await using var fleet = await StartAsync(noOrigin, nodes: 4);
        var history = new InstanceMoveHistory();
        var load = new InstanceMoveEndToEndTests.Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        var stops = false;
        foreach (var (stage, flag) in Stages(noOrigin))
        {
            await fleet.SetFlagAsync(flag);
            if (stage != KeyMoveStates.Copied)
            {
                await fleet.CutCommitAsync(stage, stops ? () => throw new InstanceMoveFleet.LeaderStoppedException() : () => fleet.Clock.Advance(PastApproval));
                if (stops)
                {
                    await fleet.StopLeaderAsync();
                }

                stops = !stops;
            }

            await fleet.AdvanceAsync(stage);
            await LoadAsync(load, stage);
        }

        history.Violations.Should().BeEmpty();
    }

    [Fact]
    public async Task A_router_whose_clock_regression_bound_takes_the_whole_life_of_the_evidence_does_not_start()
    {
        // The fleet skips by an exception, which the assertion below would take for the refusal.
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1, TWO_SERVER_SRC and TWO_SERVER_DST to run.");
        var start = async () =>
        {
            await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { RouterSettings = ShortEvidence, ClockRegressionBound = TimeSpan.FromSeconds(6) });
        };

        await start.Should().ThrowAsync<InvalidOperationException>().WithMessage("*ClockRegressionBound (00:00:06)*");
    }

    private static (string Stage, int Flag)[] Stages(bool noOrigin)
    {
        (string Stage, int Flag)[] switching = noOrigin ? [(KeyMoveStates.Switching, Copying)] : [];
        return [(KeyMoveStates.Preparing, Copying), .. switching, (KeyMoveStates.Copying, Copying), (KeyMoveStates.Copied, Copied), (KeyMoveStates.Done, Done)];
    }

    // Switching holds the writes of a no-origin cache.
    private static Task LoadAsync(InstanceMoveEndToEndTests.Load load, string stage) =>
        stage == KeyMoveStates.Switching ? Task.CompletedTask : load.StageAsync(stage);

    // The group stays closed until the step completes: nothing a new node writes gets past the servers in between.
    private static async Task RefuseWritesAsync(InstanceMoveFleet fleet, int node)
    {
        await fleet.ApplyAsync();
        var poll = InstanceMoveHost.ReadCatchUpReuse;
        var write = fleet.Cache(node).SetAsync("items:closed", new Item("refused"), TestContext.Current.CancellationToken).AsTask();
        while (await Task.WhenAny(write, fleet.Clock.WhenTimerAsync(() => fleet.Clock.HasTimerDueIn(poll))) != write)
        {
            fleet.Clock.Advance(poll);
        }

        (await write).Should().BeFalse();
    }

    private static async Task PassAsync(InstanceMoveFleet fleet)
    {
        for (var i = 0; i < 5; i++)
        {
            fleet.Clock.Advance(StepPause);
            await fleet.StepAsync();
        }
    }

    private static async Task BeforeAsync(InstanceMoveFleet fleet, string stage, bool noOrigin)
    {
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (next, flag) in Stages(noOrigin))
        {
            await fleet.SetFlagAsync(flag);
            if (next == stage)
            {
                return;
            }

            await fleet.AdvanceAsync(next);
        }
    }

    // The leader and two nodes more, so another leader still has a peer whose advert it needs.
    private Task<InstanceMoveFleet> StartAsync(bool noOrigin, int nodes = 3) =>
        InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions
        {
            Nodes = nodes,
            Caches = [InstanceMoveFleet.StringCache(InstanceMoveFleet.CacheName, noOrigin: noOrigin)],
            RouterSettings = ShortEvidence,
            StepPause = StepPause,
        });
}
