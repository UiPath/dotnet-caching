using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using static UiPath.Caching.Migration.Tests.KeyMove.InstanceMoveEndToEndTests;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A side that loses its replica during a move: the leader waits a while for one, with open writes, and then goes on with the primary only.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveLostReplicaTests(TwoServerFixture fixture)
{
    private const int Copying = 3;
    private const int Copied = 4;
    private const int Done = 5;
    private const string Confirmed = "confirmed";
    private const string Unconfirmed = "unconfirmed";
    private const string ReplicaUnconfirmed = "replica_unconfirmed";

    // A round is ten seconds and the leader waits for a minute from its first failed proof on.
    private const int GraceRounds = 6;
    private const int RoundsWithin = GraceRounds - 2;
    private const int Rounds = 20;

    // The way back asks a lost server once for each write that began before the leader let the side go on, and never once for each key.
    private const int WayBackKeys = 60;
    private const int WayBackWaits = 10;

    // A control write that no replica confirms takes the whole barrier wait on the server.
    private static readonly Dictionary<string, string> ShortBarrierWait = new() { ["KeyMove:BarrierWait"] = "00:00:00.5" };

    private static readonly TimeSpan ClosedAtMost = TimeSpan.FromSeconds(10);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // One server shows that its replica is gone, the other one never shows any.
    [Theory]
    [InlineData(true, false, KeyMoveStates.Copying, KeyMoveStates.Copied)]
    [InlineData(true, true, KeyMoveStates.Copying, KeyMoveStates.Copied)]
    [InlineData(false, false, KeyMoveStates.Copying, KeyMoveStates.Copied)]
    [InlineData(false, true, KeyMoveStates.Copying, KeyMoveStates.Copied)]
    [InlineData(true, false, KeyMoveStates.Preparing, KeyMoveStates.Copying)]
    [InlineData(false, true, KeyMoveStates.Preparing, KeyMoveStates.Copying)]
    [InlineData(true, false, KeyMoveStates.Copied, KeyMoveStates.Done)]
    [InlineData(false, true, KeyMoveStates.Copied, KeyMoveStates.Done)]
    public async Task A_replica_lost_before_a_stage_keeps_the_writes_open_and_the_move_goes_on_without_it_after_a_minute(bool source, bool hidden, string stage, string next)
    {
        await using var fleet = await StartAsync(source, hidden);
        await fleet.WhileMarkedAsync(MoveAsync());

        async Task MoveAsync()
        {
            var history = new InstanceMoveHistory();
            var load = new Load(fleet, history);
            await load.StageAsync(KeyMoveStates.Off);
            await ReachAsync(fleet, stage);
            await load.StageAsync(stage);

            await WithoutReplicaAsync(source, async () =>
            {
                await fleet.SetFlagAsync(FlagOf(next));
                var rounds = await RoundsAsync(fleet, history, stage, Rounds);
                rounds.Should().BeInRange(GraceRounds, Rounds - 1, "the leader waits for a minute first: " + fleet.Diagnostics());
                await ShouldBeLoweredAsync(fleet, source);

                foreach (var later in new[] { KeyMoveStates.Copying, KeyMoveStates.Copied, KeyMoveStates.Done }.SkipWhile(later => later != next))
                {
                    await fleet.SetFlagAsync(FlagOf(later));
                    await fleet.AdvanceAsync(later);
                    await load.StageAsync(later);
                }
            });

            await ShouldBeLoweredAsync(fleet, source);
            Told(fleet, "stage_pending").Where(detail => detail.Contains("replica", StringComparison.Ordinal)).Should().Equal([$"instance.replica_evidence:{LabelOf(source)}:no_replica_answers"], fleet.Diagnostics());
            fleet.Alerts.Should().NotContain(alert => alert.Code == "barrier_stuck" || alert.Code == "server_unreachable", fleet.Diagnostics());
            history.Violations.Should().BeEmpty(fleet.Diagnostics());
        }
    }

    // In switching such a cache takes no write, so the leader waits for five seconds only.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_replica_lost_in_switching_closes_a_cache_with_no_origin_for_less_than_ten_seconds(bool source)
    {
        await using var fleet = await StartAsync(source, options: new InstanceMoveFleet.FleetOptions
        {
            StepPause = TimeSpan.FromSeconds(2),
            Caches = [InstanceMoveFleet.StringCache(InstanceMoveFleet.CacheName), InstanceMoveFleet.StringCache(InstanceMoveFleet.SecondCacheName, noOrigin: true)],
        });
        await fleet.WhileMarkedAsync(MoveAsync());

        async Task MoveAsync()
        {
            await ReachAsync(fleet, KeyMoveStates.Switching);
            await WithoutReplicaAsync(source, async () =>
            {
                var lost = fleet.Clock.GetUtcNow();

                await fleet.AdvanceAsync(KeyMoveStates.Copying);

                (fleet.Clock.GetUtcNow() - lost).Should().BeLessThanOrEqualTo(ClosedAtMost);
                for (var node = 0; node < 2; node++)
                {
                    (await fleet.Cache(node, InstanceMoveFleet.SecondCacheName).SetAsync($"orders:{node}", new Item("open"), token: Ct)).Should().BeTrue(fleet.Diagnostics());
                }

                await ShouldBeLoweredAsync(fleet, source);
                await fleet.SetFlagAsync(Copied);
                await fleet.AdvanceAsync(KeyMoveStates.Copied);
                await fleet.SetFlagAsync(Done);
                await fleet.AdvanceAsync(KeyMoveStates.Done);
            });
        }
    }

    // The claim of the move opens after its records are written, on both servers.
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_replica_lost_during_the_start_does_not_stop_it(bool source, bool halfCommitted)
    {
        await using var fleet = await StartAsync(source);
        await fleet.WhileMarkedAsync(MoveAsync());

        async Task MoveAsync()
        {
            Func<Task>? attach = null;
            try
            {
                await fleet.SetFlagAsync(Copying);
                await fleet.StampDryRunAsync();
                await fleet.CutCommitAsync(KeyMoveStates.Preparing, () => attach = InstanceMoveFleet.DetachReplicaAsync(EndpointOf(source)).GetAwaiter().GetResult(), at: halfCommitted ? InstanceMoveFleet.CommitCut.HalfCommitted : InstanceMoveFleet.CommitCut.Pending);

                await fleet.AdvanceAsync(KeyMoveStates.Preparing);
                await fleet.AdvanceAsync(KeyMoveStates.Copying);
                await ShouldBeLoweredAsync(fleet, source);
            }
            finally
            {
                await (attach?.Invoke() ?? Task.CompletedTask);
            }
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_replica_that_is_back_within_the_minute_leaves_the_side_confirmed(bool source)
    {
        await using var fleet = await StartAsync(source, hidden: true);
        await fleet.WhileMarkedAsync(MoveAsync());

        async Task MoveAsync()
        {
            var history = new InstanceMoveHistory();
            await ReachAsync(fleet, KeyMoveStates.Copying);
            await fleet.SetFlagAsync(Copied);

            // Twice, so together the two losses are longer than a minute.
            for (var loss = 0; loss < 2; loss++)
            {
                await WithoutReplicaAsync(source, async () => (await RoundsAsync(fleet, history, KeyMoveStates.Copying, RoundsWithin)).Should().Be(RoundsWithin, fleet.Diagnostics()));
                if (loss == 0)
                {
                    await fleet.SetFlagAsync(Copying);
                    await RoundsAsync(fleet, history, KeyMoveStates.Copying, rounds: 2);
                    await fleet.SetFlagAsync(Copied);
                }
            }

            await fleet.AdvanceAsync(KeyMoveStates.Copied);
            (await fleet.ReplicaModeAsync(RecordSide.Src)).Should().Be(Confirmed);
            (await fleet.ReplicaModeAsync(RecordSide.Dst)).Should().Be(Confirmed);
            Told(fleet, ReplicaUnconfirmed).Should().BeEmpty(fleet.Diagnostics());
            history.Violations.Should().BeEmpty(fleet.Diagnostics());
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_group_that_keeps_its_data_waits_for_a_replica_and_the_operator_may_not_let_it_go_on_either(bool source)
    {
        await using var fleet = await StartAsync(source, options: new InstanceMoveFleet.FleetOptions { Caches = [InstanceMoveFleet.StringCache(InstanceMoveFleet.CacheName, durable: true)] });
        await fleet.WhileMarkedAsync(MoveAsync());

        async Task MoveAsync()
        {
            await ReachAsync(fleet, KeyMoveStates.Copying);
            await fleet.SetFlagAsync(Copied);
            await WithoutReplicaAsync(source, async () =>
            {
                // No writes: one of a durable cache waits for the replica too.
                (await RoundsAsync(fleet, history: null, KeyMoveStates.Copying, 2 * GraceRounds)).Should().Be(2 * GraceRounds, fleet.Diagnostics());

                (await fleet.StateAsync()).HoldAuto.Should().Be($"durable:{LabelOf(source)}:wait");
                (await fleet.ReplicaModeAsync(SideOf(source))).Should().Be(Confirmed);
                Told(fleet, "replica_unconfirmed_refused").Should().BeEmpty("the hold itself is told");
                (await AcceptAsync(fleet, source)).Should().BeFalse();
                Told(fleet, "replica_unconfirmed_refused").Should().NotBeEmpty(fleet.Diagnostics());
            });

            // The hold ends some minutes after the replica is back.
            await fleet.AdvanceAsync(KeyMoveStates.Copied, steps: 3 * Rounds);
            (await fleet.ReplicaModeAsync(SideOf(source))).Should().Be(Confirmed);
        }
    }

    [Fact]
    public async Task An_operator_lets_a_stage_go_on_before_the_leader_does()
    {
        await using var fleet = await StartAsync(source: true, hidden: true);
        await fleet.WhileMarkedAsync(MoveAsync());

        async Task MoveAsync()
        {
            await ReachAsync(fleet, KeyMoveStates.Copying);
            await fleet.SetFlagAsync(Copied);
            await WithoutReplicaAsync(true, async () =>
            {
                (await RoundsAsync(fleet, history: null, KeyMoveStates.Copying, RoundsWithin)).Should().Be(RoundsWithin, fleet.Diagnostics());

                (await AcceptAsync(fleet, source: true)).Should().BeTrue();

                await fleet.AdvanceAsync(KeyMoveStates.Copied);
                await fleet.SetFlagAsync(Done);
                await fleet.AdvanceAsync(KeyMoveStates.Done);
            });

            Told(fleet, ReplicaUnconfirmed).Should().ContainSingle(fleet.Diagnostics()).Which.Should().StartWith("src: operator alice ");
        }
    }

    [Theory]
    [InlineData(true, KeyMoveStates.Copying)]
    [InlineData(false, KeyMoveStates.Copying)]
    [InlineData(true, KeyMoveStates.Copied)]
    [InlineData(false, KeyMoveStates.Copied)]
    public async Task The_way_back_ends_without_a_replica_and_asks_for_none_per_key(bool source, string stage)
    {
        await using var fleet = await StartAsync(source);
        await fleet.WhileMarkedAsync(MoveAsync());

        async Task MoveAsync()
        {
            var history = new InstanceMoveHistory();
            var load = new Load(fleet, history);
            await load.StageAsync(KeyMoveStates.Off);
            await ReachAsync(fleet, stage);
            await load.StageAsync(stage);
            for (var i = 0; i < WayBackKeys; i++)
            {
                await history.SetAsync(fleet.Cache(i % 2), $"items:back:{i}", new Item($"b{i}"), stage, Ct);
            }

            await WithoutReplicaAsync(source, async () =>
            {
                var endpoint = EndpointOf(source);
                var waits = await InstanceMoveFleet.WaitCallsAsync(endpoint);
                await fleet.SetFlagAsync(InstanceMoveFleet.Off);

                await fleet.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse, steps: 60);

                (await InstanceMoveFleet.WaitCallsAsync(endpoint) - waits).Should().BeInRange(1, WayBackWaits, fleet.Diagnostics());
                await load.StageAsync(KeyMoveStates.Off);
            });

            Told(fleet, ReplicaUnconfirmed).Should().ContainSingle(fleet.Diagnostics()).Which.Should().StartWith($"{LabelOf(source)}: no replica answered for ");
            history.Violations.Should().BeEmpty(fleet.Diagnostics());
        }
    }

    private static string EndpointOf(bool source) => source ? TwoServerFixture.Src! : TwoServerFixture.Dst!;

    private static RecordSide SideOf(bool source) => source ? RecordSide.Src : RecordSide.Dst;

    private static string LabelOf(bool source) => source ? "src" : "dst";

    private static int FlagOf(string stage) => stage switch
    {
        KeyMoveStates.Done => Done,
        KeyMoveStates.Copied => Copied,
        _ => Copying,
    };

    private static async Task WithoutReplicaAsync(bool source, Func<Task> work)
    {
        var attach = await InstanceMoveFleet.DetachReplicaAsync(EndpointOf(source));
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

    // How many rounds the move stays where it is, at most that many. Its writes are open in each of them; a pending state takes them only once the clock moves.
    private static async Task<int> RoundsAsync(InstanceMoveFleet fleet, InstanceMoveHistory? history, string stage, int rounds)
    {
        var before = await fleet.StateAsync();
        for (var round = 0; round < rounds; round++)
        {
            await fleet.StepUntilAsync(_ => true);
            var state = await fleet.StateAsync();
            if (state.Id != before.Id || !state.Durable)
            {
                return round;
            }

            if (history is not null)
            {
                await WriteAsync(fleet, history, round);
            }

            if (stage == KeyMoveStates.Copying && state.AllAck == state.Id && state.HoldAuto.Length == 0)
            {
                await fleet.StepMoverAsync(InstanceMoverStepKind.Drained);
            }
        }

        return rounds;
    }

    private static async Task WriteAsync(InstanceMoveFleet fleet, InstanceMoveHistory history, int round)
    {
        const string When = "replica lost";
        var cache = fleet.Cache(round % 2);
        await history.SetAsync(cache, $"items:lost:{round}", new Item($"r{round}"), When, Ct);
        await history.SetAsync(cache, "items:lost:same", new Item($"r{round}"), When, Ct);
        if (round > 0)
        {
            await history.RemoveAsync(cache, $"items:lost:{round - 1}", When, Ct);
        }

        foreach (var key in history.Keys)
        {
            await history.ReadAsync(fleet.Cache(0), key, When, Ct);
            await history.ReadAsync(fleet.Cache(1), key, When, Ct);
        }
    }

    private static Task<bool> AcceptAsync(InstanceMoveFleet fleet, bool source) => fleet.Operations.AcceptUnconfirmedWritesAsync(
        source ? KeyMoveInstance.Source : KeyMoveInstance.Destination, KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.UnconfirmedWrites)!, "alice", Ct);

    private static IEnumerable<string> Told(InstanceMoveFleet fleet, string code) => fleet.Alerts.Where(alert => alert.Code == code).Select(alert => alert.Detail);

    private static async Task ShouldBeLoweredAsync(InstanceMoveFleet fleet, bool source)
    {
        (await fleet.ReplicaModeAsync(SideOf(source))).Should().Be(Unconfirmed);
        (await fleet.ReplicaModeAsync(SideOf(!source))).Should().Be(Confirmed);
        Told(fleet, ReplicaUnconfirmed).Should().ContainSingle(fleet.Diagnostics()).Which.Should().StartWith($"{LabelOf(source)}: no replica answered for ");
    }

    // The nodes expect one replica on each side, so a count that still stopped a step after the start would show.
    private async Task<InstanceMoveFleet> StartAsync(bool source, bool hidden = false, InstanceMoveFleet.FleetOptions? options = null)
    {
        Assert.SkipUnless(TwoServerFixture.Replicas != "0", "Only a server with a replica can lose it.");
        return await InstanceMoveFleet.StartAsync(fixture, (options ?? new InstanceMoveFleet.FleetOptions()) with
        {
            UnsetReplicaCount = hidden,
            SourceWithoutRole = source && hidden,
            DestinationWithoutRole = !source && hidden,
            RouterSettings = ShortBarrierWait,
        });
    }
}
