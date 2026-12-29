using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using static UiPath.Caching.Migration.Tests.KeyMove.InstanceMoveEndToEndTests;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>Whole moves between servers that hide or lack replicas, and through the loss of a write or of a replica.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public class InstanceWholeMoveTests(TwoServerFixture fixture)
{
    private const int Copying = 3;
    private const int Copied = 4;
    private const int Done = 5;
    private const string Confirmed = "confirmed";
    private const string Unconfirmed = "unconfirmed";
    private const string ReplicaUnconfirmed = "replica_unconfirmed";
    private const string OnlyWithReplicas = "Only a server with a replica can confirm a write.";
    private const string OnlyWithoutReplicas = "The servers of this test have no replica.";
    private const int FaultKeys = 4;

    // The held rows of the lift take about thirty rounds of ten seconds.
    private const int RoundsBound = 60;
    private const int RoundsAfterLift = 6;

    // The longest a node may serve a value another node has since overwritten, on the cache that keeps local copies.
    private static readonly TimeSpan LocalCap = TimeSpan.FromSeconds(5);

    // A write that no replica confirms takes the whole barrier wait on the server.
    private static readonly Dictionary<string, string> ShortBarrierWait = new() { ["KeyMove:BarrierWait"] = "00:00:00.5" };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // Without a replica behind the hidden list, WAIT answers nothing and each side is unconfirmed.
    [Fact]
    public async Task A_move_ends_when_no_side_may_list_its_replicas()
    {
        var replicated = TwoServerFixture.Replicas != "0";
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { SourceWithoutRole = true, DestinationWithoutRole = true, UnsetReplicaCount = true, LocalCap = LocalCap, RouterSettings = ShortBarrierWait });
        var history = new InstanceMoveHistory();

        await MoveUnderLoadAsync(fleet, history);

        history.Violations.Should().BeEmpty(fleet.Diagnostics());

        (await fleet.ReplicaModeAsync(RecordSide.Src)).Should().Be(replicated ? Confirmed : Unconfirmed);
        (await fleet.ReplicaModeAsync(RecordSide.Dst)).Should().Be(replicated ? Confirmed : Unconfirmed);
        await SweepConfirmedAsync(fleet);
        ShouldHaveOneUnconfirmedAlertFor(fleet, source: !replicated, destination: !replicated);
        fleet.Alerts.Should().NotContain(alert => alert.Code == "replica_unhealthy" || alert.Code == "replicas_mismatch", fleet.Diagnostics());
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task A_move_ends_on_a_side_that_refuses_WAIT(bool source, bool destination)
    {
        Assert.SkipUnless(TwoServerFixture.Replicas != "0", "Without replicas every side is unconfirmed, whether it refuses WAIT or not.");
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { SourceWithoutWait = source, DestinationWithoutWait = destination, LocalCap = LocalCap });
        var history = new InstanceMoveHistory();

        await MoveUnderLoadAsync(fleet, history);

        history.Violations.Should().BeEmpty(fleet.Diagnostics());
        (await fleet.ReplicaModeAsync(RecordSide.Src)).Should().Be(source ? Unconfirmed : Confirmed);
        (await fleet.ReplicaModeAsync(RecordSide.Dst)).Should().Be(destination ? Unconfirmed : Confirmed);
        ShouldHaveOneUnconfirmedAlertFor(fleet, source, destination);
        await SweepConfirmedAsync(fleet);
    }

    [Fact]
    public async Task A_group_with_a_durable_cache_moves_to_done_and_keeps_its_values()
    {
        Assert.SkipUnless(TwoServerFixture.Replicas != "0", OnlyWithReplicas);
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { Caches = [InstanceMoveFleet.StringCache(InstanceMoveFleet.CacheName, durable: true)], LocalCap = LocalCap });
        var history = new InstanceMoveHistory();

        await MoveUnderLoadAsync(fleet, history);

        history.Violations.Should().BeEmpty(fleet.Diagnostics());
        await SourceDrainedAsync(fleet);
        (await fleet.ReplicaModeAsync(RecordSide.Src)).Should().Be(Confirmed);
        (await fleet.ReplicaModeAsync(RecordSide.Dst)).Should().Be(Confirmed);
        var waits = await InstanceMoveFleet.WaitCallsAsync(TwoServerFixture.Dst!);
        (await fleet.Cache(0).SetAsync("items:durable", new Item("waited"), token: Ct)).Should().BeTrue();
        (await InstanceMoveFleet.WaitCallsAsync(TwoServerFixture.Dst!)).Should().BeGreaterThan(waits, "a durable write waits for the replica");
        await SweepConfirmedAsync(fleet);
    }

    [Fact]
    public async Task A_move_ends_on_servers_without_replicas_and_without_a_replica_setting()
    {
        Assert.SkipUnless(TwoServerFixture.Replicas == "0", OnlyWithoutReplicas);
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { UnsetReplicaCount = true, LocalCap = LocalCap });
        var history = new InstanceMoveHistory();

        await MoveUnderLoadAsync(fleet, history);

        history.Violations.Should().BeEmpty(fleet.Diagnostics());

        (await fleet.ReplicaModeAsync(RecordSide.Src)).Should().Be(Unconfirmed);
        (await fleet.ReplicaModeAsync(RecordSide.Dst)).Should().Be(Unconfirmed);
        ShouldHaveOneUnconfirmedAlertFor(fleet, source: true, destination: true);
        await SweepConfirmedAsync(fleet);
    }

    // The server loses what it took after its last save, as a failover to a replica that lags does.
    // By a stage the source holds no data, so its rows save it before the move, when it still does.
    [Theory]
    [InlineData(true, KeyMoveStates.Copying)]
    [InlineData(true, KeyMoveStates.Copied)]
    [InlineData(false, KeyMoveStates.Copying)]
    [InlineData(false, KeyMoveStates.Copied)]
    public async Task A_primary_that_loses_its_last_writes_during_a_move_gives_misses_and_no_old_value(bool source, string stage)
    {
        Assert.SkipUnless(TwoServerFixture.Replicas == "0", "A primary with a replica would resync it after the crash; this test is for one without.");
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        var keys = Enumerable.Range(0, FaultKeys).Select(i => $"items:lost:{i}").ToArray();
        var endpoint = source ? TwoServerFixture.Src! : TwoServerFixture.Dst!;
        await WriteKeysAsync(fleet, keys, "old");
        if (source)
        {
            await InstanceMoveFleet.SaveAsync(endpoint);
        }

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (next, flag) in Forward.TakeWhile(step => step.Stage != stage).Append(Forward.Single(step => step.Stage == stage)))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(next);
        }

        // Written again at the stage, so that the saved data holds these values wherever the stage keeps them.
        await WriteKeysAsync(fleet, keys, "saved");
        if (!source)
        {
            await InstanceMoveFleet.SaveAsync(endpoint);
        }

        await WriteKeysAsync(fleet, keys[1..], "last");
        (await fleet.Cache(0).RemoveAsync(keys[0], Ct)).Should().BeTrue();
        await fleet.StepAsync();

        await InstanceMoveFleet.LoseUnsavedWritesAsync(endpoint);
        await fleet.ReconnectAsync();
        (await (source ? fleet.SourceDataKeysAsync() : fleet.DestinationDataKeysAsync())).Should().NotBeEmpty("the server came back with older values, which no read may return");

        var wrong = new List<string>();
        var current = await ReadThroughTheHoldAsync(fleet, keys, wrong);

        wrong.Should().BeEmpty(fleet.Diagnostics());
        if (source)
        {
            current.Should().BePositive("the destination holds the last values, so some read returns one: " + fleet.Diagnostics());
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_replica_lost_in_the_middle_of_a_move_holds_it_until_it_returns(bool source)
    {
        Assert.SkipUnless(TwoServerFixture.Replicas != "0", OnlyWithReplicas);
        EvidenceRun.StrongOnly("the clock of the fleet stands while a barrier waits, so no ticker keeps the mark of the other server fresh.");
        // With no count set, only the stored mode of the side can hold the move.
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { UnsetReplicaCount = true, LocalCap = LocalCap, RouterSettings = ShortBarrierWait });
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward.Where(step => step.Stage != KeyMoveStates.Copied))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
            await load.StageAsync(stage);
        }

        var attach = await InstanceMoveFleet.DetachReplicaAsync(source ? TwoServerFixture.Src! : TwoServerFixture.Dst!);
        try
        {
            await fleet.SetFlagAsync(Copied);
            await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Code == "barrier_stuck"), steps: 20);

            var held = await fleet.StateAsync();
            held.Should().Match<StateRecord>(state => state.State == KeyMoveStates.Copied && !state.Durable, fleet.Diagnostics());
            foreach (var key in history.Keys)
            {
                await history.ReadUnderFaultAsync(fleet.Cache(0), key, "replica lost", Ct);
                await history.ReadUnderFaultAsync(fleet.Cache(1), key, "replica lost", Ct);
            }
        }
        finally
        {
            await attach();
        }

        await fleet.AdvanceAsync(KeyMoveStates.Copied);
        await load.StageAsync(KeyMoveStates.Copied);
        await fleet.SetFlagAsync(Done);
        await fleet.AdvanceAsync(KeyMoveStates.Done);
        await load.StageAsync(KeyMoveStates.Done);

        history.Violations.Should().BeEmpty(fleet.Diagnostics());
    }

    private protected static async Task WriteKeysAsync(InstanceMoveFleet fleet, string[] keys, string value)
    {
        for (var i = 0; i < keys.Length; i++)
        {
            (await fleet.Cache(i % 2).SetAsync(keys[i], new Item(value), token: Ct)).Should().BeTrue($"{keys[i]} takes {value}: {fleet.Diagnostics()}");
        }
    }

    // The first key was removed last and the others were last written "last"; a miss is allowed for each.
    private protected static async Task<int> ReadLostAsync(InstanceMoveFleet fleet, string[] keys, string when, List<string> wrong)
    {
        var current = 0;
        for (var i = 0; i < keys.Length; i++)
        {
            for (var node = 0; node < 2; node++)
            {
                var read = await fleet.Cache(node).GetAsync(keys[i], Ct);
                if (read is not null && (i == 0 || read.Name != "last"))
                {
                    wrong.Add($"{when}: node {node} read {read.Name} under {keys[i]}");
                }

                current += read?.Name == "last" ? 1 : 0;
            }
        }

        return current;
    }

    // Writes and reads through both nodes at every stage of the move.
    private static async Task MoveUnderLoadAsync(InstanceMoveFleet fleet, InstanceMoveHistory history)
    {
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
    }

    // A done move ends once its sweep is confirmed, which closes the claim and removes the replica modes.
    // The claim can close before the leader's confirmation, so the pending sweep of the leader is checked on its own.
    // The mover and the upkeep are stepped here: their own loops can stay behind the clock on a busy machine.
    private static async Task SweepConfirmedAsync(InstanceMoveFleet fleet)
    {
        await fleet.StepUntilSweptAsync();
        using var meters = new ProgressReader("group", InstanceMoveFleet.Group);
        bool SweepPending() => meters.Observe().Any(measured => measured.Name == KeyMoveTelemetry.SweepPendingInstrument);
        var steps = 0;
        do
        {
            await StepsAsync(fleet, 1);
            await fleet.StepUpkeepAsync();
        }
        while (++steps < 40 && (SweepPending() || await fleet.ReplicaModeAsync(RecordSide.Dst) is not null));

        var state = await fleet.StateAsync();
        state.Swept.Should().Be(state.Id, fleet.Diagnostics());
        state.Field(StateFields.DestinationSweepPending).Should().BeEmpty(fleet.Diagnostics());
        SweepPending().Should().BeFalse("the leader confirmed the sweep: " + fleet.Diagnostics());
        (await fleet.ClaimsAsync()).Should().OnlyContain(claim => claim.StartsWith(ClaimGrammar.Closed + "|", StringComparison.Ordinal), fleet.Diagnostics());
        (await fleet.ReplicaModeAsync(RecordSide.Src)).Should().BeNull(fleet.Diagnostics());
        (await fleet.ReplicaModeAsync(RecordSide.Dst)).Should().BeNull(fleet.Diagnostics());
    }

    private static void ShouldHaveOneUnconfirmedAlertFor(InstanceMoveFleet fleet, bool source, bool destination)
    {
        string[] sides = [.. new[] { (Label: "src:", Expected: source), (Label: "dst:", Expected: destination) }.Where(side => side.Expected).Select(side => side.Label)];
        fleet.Alerts.Where(alert => alert.Code == ReplicaUnconfirmed).Select(alert => alert.Detail[..4]).Should().BeEquivalentTo(sides, fleet.Diagnostics());
    }

    // Reads until the move has held for the changed server and let go again, and some rounds after that. Returns how many reads gave the last value.
    private static async Task<int> ReadThroughTheHoldAsync(InstanceMoveFleet fleet, string[] keys, List<string> wrong)
    {
        var current = 0;
        var held = false;
        var after = 0;
        for (var round = 0; after < RoundsAfterLift; round++)
        {
            round.Should().BeLessThan(RoundsBound, "the move holds and lets go again: " + fleet.Diagnostics());
            current += await ReadLostAsync(fleet, keys, $"round {round}", wrong);
            fleet.Clock.Advance(TimeSpan.FromSeconds(10));
            await fleet.StepAsync();
            var holding = (await fleet.StateAsync()).HoldAuto.Length != 0;
            held |= holding;
            after += held && !holding ? 1 : 0;
        }

        return current;
    }
}
