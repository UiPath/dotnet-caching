using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>Processes of one application on two real servers, each with the mode it picked before it built its container.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class MoveModePickFleetTests(TwoServerFixture fixture)
{
    private const int Preparing = 3;
    private const string ProcessName = "k0";
    private const string OldLibrary = "instance.old_library";
    private const string NodeListGate = "start.node_list";
    private const string OwnEntryMissing = "own_entry_missing";

    private static readonly InstanceMoveFleet.FleetOptions Picking = new() { Nodes = 0, Enable = false, PickMode = true };

    private static readonly InstanceMoveFleet.FinishedFormatMove Finished = new() { Managed = true };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_process_of_each_mode_works_side_by_side_and_holds_the_start_of_the_instance_move_until_the_older_one_left()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, Picking);
        await using var process = await fleet.StartKeyMoveProcessAsync(ProcessName, () => fleet.LeaveFinishedFormatMoveAsync(Finished));

        // The pick of this one is the instance move, or its registration would be refused.
        await fleet.AddNodeAsync();
        (await fleet.EnableAsync()).Code.Should().Be(MoveScripts.StateCreated, fleet.Diagnostics());

        var history = new InstanceMoveHistory();
        await history.SetAsync(process.Cache, "items:a", new Item("v1"), ProcessName, Ct);
        await history.ReadAsync(fleet.Cache(0), "items:a", KeyMoveStates.Off, Ct);
        await history.SetAsync(fleet.Cache(0), "items:a", new Item("v2"), KeyMoveStates.Off, Ct);
        await history.ReadAsync(process.Cache, "items:a", ProcessName, Ct);
        await history.RemoveAsync(process.Cache, "items:a", ProcessName, Ct);
        await history.ReadAsync(fleet.Cache(0), "items:a", KeyMoveStates.Off, Ct);

        await fleet.SetFlagAsync(Preparing);
        await RefusesAsync(fleet, process.ApplyAsync);

        await process.DisposeAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
        history.Violations.Should().BeEmpty();
    }

    [Fact]
    public async Task The_entry_of_a_process_that_is_still_starting_holds_the_start_of_the_instance_move()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, Picking);
        await using var pick = await fleet.PickAsync(ProcessName);
        pick.Mode.Should().Be(MoveMode.KeyMove);
        await fleet.LeaveFinishedFormatMoveAsync(Finished);
        await fleet.AddNodeAsync();
        (await fleet.EnableAsync()).Code.Should().Be(MoveScripts.StateCreated, fleet.Diagnostics());

        await fleet.SetFlagAsync(Preparing);
        await RefusesAsync(fleet, () => Task.CompletedTask);

        await pick.DisposeAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
    }

    [Fact]
    public async Task The_entry_of_the_router_replaces_the_one_of_its_pick()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, Picking);
        await using var process = await fleet.StartKeyMoveProcessAsync(ProcessName, () => fleet.LeaveFinishedFormatMoveAsync(Finished));

        var fields = await fleet.SourceNodesAsync(names => names.Any(name => name.EndsWith(RouterAdvertisement.FieldSuffix, StringComparison.Ordinal)) && !names.Any(IsStarting));

        fields.Should().NotContain(name => IsStarting(name));
    }

    [Fact]
    public async Task A_leader_that_lost_its_own_entry_starts_no_move_until_it_wrote_it_again()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.SetFlagAsync(Preparing);
        var refusals = string.Empty;
        for (var i = 0; i < 60 && !refusals.Contains(OwnEntryMissing, StringComparison.Ordinal) && (await fleet.StateAsync()).State == KeyMoveStates.Off; i++)
        {
            fleet.Clock.Advance(TimeSpan.FromSeconds(10));
            await fleet.ApplyAsync();
            await fleet.LoseLeaderEntryAsync();
            await fleet.StepLeaderAsync();
            refusals = string.Join(' ', fleet.Alerts.Select(alert => alert.Detail));
        }

        var state = await fleet.StateAsync();
        state.State.Should().Be(KeyMoveStates.Off, fleet.Diagnostics());
        state.HoldAuto.Should().BeEmpty();
        refusals.Should().Contain("start.node_list:src:" + OwnEntryMissing).And.Contain("start.node_list:dst:" + OwnEntryMissing);

        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
    }

    private static bool IsStarting(string name) => name.EndsWith(RouterAdvertisement.StartingSuffix, StringComparison.Ordinal);

    private static async Task RefusesAsync(InstanceMoveFleet fleet, Func<Task> refresh)
    {
        // Past the stable window of the node list several times, so only what the nodes advertise holds the start. The gate tells of the node list only once its scans have ended.
        var refusals = string.Empty;
        for (var i = 0; i < 60 && (i < 6 || !refusals.Contains(OldLibrary, StringComparison.Ordinal) || !refusals.Contains(NodeListGate, StringComparison.Ordinal)); i++)
        {
            fleet.Clock.Advance(TimeSpan.FromSeconds(10));
            await refresh();
            await fleet.StepAsync();
            refusals = string.Join(' ', fleet.Alerts.Select(alert => alert.Detail));
        }

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off, fleet.Diagnostics());
        refusals.Should().Contain(OldLibrary).And.Contain(NodeListGate);
        (await fleet.StateAsync()).HoldAuto.Should().BeEmpty("a node of the older mode is a normal wait");
    }
}
