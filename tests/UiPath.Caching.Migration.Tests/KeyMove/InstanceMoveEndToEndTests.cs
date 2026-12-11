using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveEndToEndTests(TwoServerFixture fixture)
{
    private const int Copying = 3;
    private const int Copied = 4;
    private const int Done = 5;
    private const string GateRefused = "instance_gate_refused";
    private const string SourceScriptsRequired = "src: drain_requires_scripts";

    private static readonly (string Stage, int Flag)[] Forward =
    [
        (KeyMoveStates.Preparing, Copying),
        (KeyMoveStates.Copying, Copying),
        (KeyMoveStates.Copied, Copied),
    ];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Two_nodes_read_each_others_writes_through_the_app_cache_before_the_move(bool sourceWithoutScripts)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { SourceWithoutScripts = sourceWithoutScripts });

        var history = new InstanceMoveHistory();

        await history.SetAsync(fleet.Cache(0), "items:a", new Item("v1"), "S0", Ct);
        await history.SetAsync(fleet.Cache(1), "items:b", new Item("v1"), "S0", Ct);
        await history.RemoveAsync(fleet.Cache(0), "items:b", "S0", Ct);

        await history.ReadAsync(fleet.Cache(1), "items:a", "S0", Ct);
        await history.ReadAsync(fleet.Cache(1), "items:b", "S0", Ct);
        history.Violations.Should().BeEmpty();
        (await fleet.StateAsync()).State.Should().Be("S0");
    }

    [Fact]
    public async Task The_start_refuses_a_source_without_scripts_since_its_caches_broadcast_on_streams()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { SourceWithoutScripts = true });
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Code == GateRefused));

        fleet.Alerts.Should().Contain(alert => alert.Code == GateRefused && alert.Detail.Contains(SourceScriptsRequired), fleet.Diagnostics());
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off);
    }

    [Fact]
    public async Task A_destination_without_scripts_never_gets_a_state_so_no_move_starts()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { DestinationWithoutScripts = true, Enable = false });

        var enabled = await fleet.EnableAsync();
        await fleet.SetFlagAsync(Copying);
        var step = await fleet.StepAsync();

        enabled.Code.Should().Be(MoveScripts.StateNotInitial);
        step.Should().BeNull(fleet.Diagnostics());
        (await fleet.TryStateAsync()).Should().BeNull();
    }

    [Fact]
    public async Task The_app_reads_its_last_acknowledged_values_at_every_stage_of_a_move_up_to_its_two_copy_exit()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        await load.StageAsync("S0");
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
            if (stage == KeyMoveStates.Copied)
            {
                await SourceDrainedAsync(fleet);
            }

            await load.StageAsync(stage);
        }

        history.Violations.Should().BeEmpty();
    }

    [Fact]
    public async Task The_leader_holds_the_lease_and_steps_though_the_clock_ran_past_the_lease_renewal_between_steps()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        var renewal = new KeyMoveStateOptions().LeaseRenewInterval * 3;
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        foreach (var (stage, flag) in Forward)
        {
            fleet.Clock.Advance(renewal);
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Copied, fleet.Diagnostics());
    }

    [Fact]
    public async Task A_hash_cache_registered_without_a_field_cap_moves_its_hashes_under_the_default_cap()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { HashCache = true });
        HashEntry[] fields = [new("a", "1"), new("b", "2")];
        await fleet.WriteSourceHashAsync("k1", fields);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        (await fleet.DestinationHashAsync("k1")).Should().BeEquivalentTo(fields, fleet.Diagnostics());
    }

    [Fact]
    public async Task A_raised_flag_takes_the_move_through_its_two_copy_exit_to_done_and_the_app_keeps_its_values()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
            await load.StageAsync(stage);
        }

        await fleet.SetFlagAsync(Done);
        await fleet.AdvanceAsync(KeyMoveStates.Done);
        await load.StageAsync(KeyMoveStates.Done);

        history.Violations.Should().BeEmpty();
        await SourceDrainedAsync(fleet);
    }

    // From a two-copy stage the way back ends with the reverse exit, the destination sweep after Off clears its pending field, and a new move starts.
    [Theory]
    [InlineData(KeyMoveStates.Preparing)]
    [InlineData(KeyMoveStates.Copying)]
    [InlineData(KeyMoveStates.Copied)]
    public async Task A_lowered_flag_takes_the_move_back_toward_the_source_and_the_app_keeps_its_values_until_a_new_move_starts(string from)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward.TakeWhile(step => step.Stage != from).Append(Forward.Single(step => step.Stage == from)))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
            await load.StageAsync(stage);
        }

        // The way back drains the destination onto the source again, so the forward drain is checked before the flag drops; at Copied it already ran.
        if (from == KeyMoveStates.Copying)
        {
            await fleet.DrainAsync();
        }

        if (from != KeyMoveStates.Preparing)
        {
            await SourceDrainedAsync(fleet);
        }

        await fleet.SetFlagAsync(InstanceMoveFleet.Off);
        await fleet.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse);
        await SweptAsync(fleet);

        await load.StageAsync("back at " + KeyMoveStates.Off);
        (await fleet.MoveRecordsAsync()).Should().BeEmpty("the sweep retires the move's records before it clears the pending field");

        // The destination is empty again, so a new move starts.
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
        await load.StageAsync("started again at " + KeyMoveStates.Preparing);
        history.Violations.Should().BeEmpty();
    }

    private static async Task SourceDrainedAsync(InstanceMoveFleet fleet) =>
        (await fleet.SourceDataKeysAsync()).Should().BeEmpty("the drain moved every data key off the source");

    private static async Task SweptAsync(InstanceMoveFleet fleet)
    {
        for (var step = 0; step < 10 && await PendingSweepAsync(fleet); step++)
        {
            await fleet.StepAsync();
        }

        (await PendingSweepAsync(fleet)).Should().BeFalse(fleet.Diagnostics());
        (await fleet.StateAsync()).Should().Match<StateRecord>(state => state.State == KeyMoveStates.Off && state.Durable);
    }

    private static async Task<bool> PendingSweepAsync(InstanceMoveFleet fleet) =>
        (await fleet.StateAsync()) is var state && state.Field(StateFields.DestinationSweepPending) == state.Id;

    // Each stage writes keys of its own once through one node and removes one key of the stage before, then both nodes read every key written so far.
    private sealed class Load(InstanceMoveFleet fleet, InstanceMoveHistory history)
    {
        private const int Keys = 3;
        private int _stage;

        public async Task StageAsync(string stage)
        {
            var round = _stage++;
            var writer = fleet.Cache(round % 2);
            for (var i = 0; i < Keys; i++)
            {
                await history.SetAsync(writer, $"items:{round}:k{i}", new Item($"s{round}k{i}"), stage, Ct);
            }

            if (round > 0)
            {
                await history.RemoveAsync(writer, $"items:{round - 1}:k0", stage, Ct);
            }

            foreach (var key in history.Keys)
            {
                await history.ReadAsync(fleet.Cache(0), key, stage, Ct);
                await history.ReadAsync(fleet.Cache(1), key, stage, Ct);
            }
        }
    }
}
