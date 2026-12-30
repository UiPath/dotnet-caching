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
