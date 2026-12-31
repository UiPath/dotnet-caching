using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using static UiPath.Caching.Migration.Tests.KeyMove.InstanceMoveEndToEndTests;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A side that loses its replica between two stages: the stage waits with open writes, and the move goes on by itself.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveLostReplicaTests(TwoServerFixture fixture)
{
    private const int Copying = 3;
    private const int Copied = 4;
    private const int Done = 5;
    private const int Rounds = 30;
    private const int RoundsAfterAlert = 8;
    private const string OnlyWithReplicas = "Only a server with a replica can lose it.";

    // A control write that no replica confirms takes the whole barrier wait on the server.
    private static readonly Dictionary<string, string> ShortBarrierWait = new() { ["KeyMove:BarrierWait"] = "00:00:00.5" };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task A_replica_lost_while_copying_keeps_the_writes_open_and_the_move_goes_on_once_it_answers(bool source, bool hidden)
    {
        await using var fleet = await StartAsync(source, hidden);
        await fleet.WhileMarkedAsync(MoveAsync());

        async Task MoveAsync()
        {
            var history = new InstanceMoveHistory();
            var load = new Load(fleet, history);
            await load.StageAsync(KeyMoveStates.Off);
            await ReachAsync(fleet, KeyMoveStates.Copying);
            await load.StageAsync(KeyMoveStates.Copying);
            await fleet.DrainAsync();

            await WithoutReplicaAsync(source, () => WaitsWithOpenWritesAsync(fleet, history, source, KeyMoveStates.Copying, Copied));

            await fleet.AdvanceAsync(KeyMoveStates.Copied);
            (await fleet.StateAsync()).Field(StateFields.Blocked).Should().BeEmpty("the stage waits for nothing");
            await load.StageAsync(KeyMoveStates.Copied);
            await fleet.SetFlagAsync(Done);
            await fleet.AdvanceAsync(KeyMoveStates.Done);
            await load.StageAsync(KeyMoveStates.Done);

            history.Violations.Should().BeEmpty(fleet.Diagnostics());
        }
    }

    [Theory]
    [InlineData(true, KeyMoveStates.Preparing, KeyMoveStates.Switching, true)]
    [InlineData(false, KeyMoveStates.Preparing, KeyMoveStates.Switching, true)]
    [InlineData(true, KeyMoveStates.Switching, KeyMoveStates.Copying, true)]
    [InlineData(false, KeyMoveStates.Switching, KeyMoveStates.Copying, true)]
    [InlineData(true, KeyMoveStates.Preparing, KeyMoveStates.Copying, false)]
    [InlineData(false, KeyMoveStates.Preparing, KeyMoveStates.Copying, false)]
    [InlineData(true, KeyMoveStates.Copied, KeyMoveStates.Done, false)]
    [InlineData(false, KeyMoveStates.Copied, KeyMoveStates.Done, false)]
    public async Task A_replica_lost_before_another_stage_keeps_the_writes_open_too(bool source, string stage, string next, bool noOrigin)
    {
        // One server shows that its replica is gone, the other one never shows any.
        await using var fleet = await StartAsync(source, hidden: !source, noOrigin);
        await fleet.WhileMarkedAsync(MoveAsync());

        async Task MoveAsync()
        {
            var history = new InstanceMoveHistory();
            await ReachAsync(fleet, stage);
            var flag = next == KeyMoveStates.Done ? Done : Copying;

            await WithoutReplicaAsync(source, () => WaitsWithOpenWritesAsync(fleet, history, source, stage, flag));

            await fleet.AdvanceAsync(next);
            history.Violations.Should().BeEmpty(fleet.Diagnostics());
        }
    }

    [Fact]
    public async Task A_stage_that_waits_for_a_replica_goes_on_after_the_operator_accepts_unconfirmed_writes()
    {
        await using var fleet = await StartAsync(source: true, hidden: true);
        await fleet.WhileMarkedAsync(MoveAsync());

        async Task MoveAsync()
        {
            var history = new InstanceMoveHistory();
            await ReachAsync(fleet, KeyMoveStates.Copying);
            await fleet.DrainAsync();
            await WithoutReplicaAsync(true, async () =>
            {
                await WaitsWithOpenWritesAsync(fleet, history, true, KeyMoveStates.Copying, Copied);

                var confirm = KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.UnconfirmedWrites)!;
                (await fleet.Operations.AcceptUnconfirmedWritesAsync(KeyMoveInstance.Source, confirm, "alice", Ct)).Should().BeTrue();

                await fleet.AdvanceAsync(KeyMoveStates.Copied);
                await fleet.SetFlagAsync(Done);
                await fleet.AdvanceAsync(KeyMoveStates.Done);
            });

            history.Violations.Should().BeEmpty(fleet.Diagnostics());
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_way_back_starts_without_a_replica(bool source)
    {
        await using var fleet = await StartAsync(source, hidden: true);
        await fleet.WhileMarkedAsync(MoveAsync());

        async Task MoveAsync()
        {
            await ReachAsync(fleet, KeyMoveStates.Copying);
            await WithoutReplicaAsync(source, async () =>
            {
                await fleet.SetFlagAsync(InstanceMoveFleet.Off);
                await fleet.AdvanceAsync(KeyMoveStates.Preparing, MoverPasses.Reverse);
            });

            Told(fleet).Should().NotContain(alert => alert.Detail.Contains("no_replica_answers", StringComparison.Ordinal), fleet.Diagnostics());
        }
    }

    private static async Task WithoutReplicaAsync(bool source, Func<Task> work)
    {
        var attach = await InstanceMoveFleet.DetachReplicaAsync(source ? TwoServerFixture.Src! : TwoServerFixture.Dst!);
        try
        {
            await work();
        }
        finally
        {
            await attach();
        }
    }

    private static async Task ReachAsync(InstanceMoveFleet fleet, string stage)
    {
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
        if (stage == KeyMoveStates.Preparing)
        {
            return;
        }

        if (stage == KeyMoveStates.Copied)
        {
            await fleet.AdvanceAsync(KeyMoveStates.Copying);
            await fleet.SetFlagAsync(Copied);
        }

        await fleet.AdvanceAsync(stage);
    }

    // The rounds after the alert take longer than an alert is held back, so one that is told again shows.
    private static async Task WaitsWithOpenWritesAsync(InstanceMoveFleet fleet, InstanceMoveHistory history, bool source, string stage, int flag)
    {
        var before = await fleet.StateAsync();
        await fleet.SetFlagAsync(flag);
        var told = 0;
        for (var round = 0; told < RoundsAfterAlert; round++)
        {
            round.Should().BeLessThan(Rounds, "the leader tells of the lost replica: " + fleet.Diagnostics());
            await fleet.StepUntilAsync(_ => true);
            var state = await fleet.StateAsync();
            state.Should().Match<StateRecord>(now => now.State == stage && now.Durable && now.Id == before.Id, $"round {round}: {fleet.Diagnostics()}");
            var cache = fleet.Cache(round % 2);
            await history.SetAsync(cache, $"items:lost:{round}", new Item($"r{round}"), "replica lost", Ct);
            await history.SetAsync(cache, "items:lost:same", new Item($"r{round}"), "replica lost", Ct);
            if (round > 0)
            {
                await history.RemoveAsync(cache, $"items:lost:{round - 1}", "replica lost", Ct);
            }

            foreach (var key in history.Keys)
            {
                await history.ReadAsync(fleet.Cache(0), key, "replica lost", Ct);
                await history.ReadAsync(fleet.Cache(1), key, "replica lost", Ct);
            }

            told += Told(fleet).Any() ? 1 : 0;
            if (state is { State: KeyMoveStates.Copying } && state.AllAck == state.Id)
            {
                await fleet.StepMoverAsync(InstanceMoverStepKind.Drained);
            }
        }

        var reason = $"instance.replica_evidence:{(source ? "src" : "dst")}:no_replica_answers";
        Told(fleet).Select(alert => (alert.Code, alert.Detail)).Should().Equal([("stage_pending", reason)], fleet.Diagnostics());
        fleet.Alerts.Should().NotContain(alert => alert.Code == "barrier_stuck" || alert.Code == "server_unreachable", fleet.Diagnostics());
    }

    private static IEnumerable<KeyMoveAlert> Told(InstanceMoveFleet fleet) => fleet.Alerts.Where(alert => alert.Detail.Contains("replica", StringComparison.Ordinal));

    // With no count set, only the stored mode of the side can hold the move. A cache with no origin adds Switching, where it takes no write; the test writes to the other one.
    private async Task<InstanceMoveFleet> StartAsync(bool source, bool hidden, bool noOrigin = false)
    {
        Assert.SkipUnless(TwoServerFixture.Replicas != "0", OnlyWithReplicas);
        return await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions
        {
            UnsetReplicaCount = true,
            SourceWithoutRole = source && hidden,
            DestinationWithoutRole = !source && hidden,
            Caches = noOrigin ? [InstanceMoveFleet.StringCache(InstanceMoveFleet.CacheName), InstanceMoveFleet.StringCache(InstanceMoveFleet.SecondCacheName, noOrigin: true)] : null,
            RouterSettings = ShortBarrierWait,
        });
    }
}
