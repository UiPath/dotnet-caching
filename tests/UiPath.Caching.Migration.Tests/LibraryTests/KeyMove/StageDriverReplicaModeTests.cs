using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>What the start of an instance move stores about each side's replicas, on a leader whose WAIT answers the test decides.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class StageDriverReplicaModeTests(TwoServerFixture fixture)
{
    private const string Token = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private const string Alert = "replica_unconfirmed";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_start_waits_while_a_probe_says_nothing_about_the_replicas()
    {
        await using var run = await RunAsync(fixture);
        run.Source.BeforeWait = (_, _) => Task.FromException(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost"));

        await run.StartAsync();

        run.Refusals.Should().ContainSingle().Which.Should().Contain("instance.replica_evidence:src:unreadable:probe_failed");
        (await run.ModeAsync(RecordSide.Src)).Should().BeNull();
        (await run.ModeAsync(RecordSide.Dst)).Should().BeNull();
        (await run.Kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Off);
    }

    [Fact]
    public async Task The_start_stores_both_modes_before_its_first_control_write()
    {
        await using var run = await RunAsync(fixture);
        run.Answers[RecordSide.Dst] = 0;

        await run.StartAsync();

        (await run.ModeAsync(RecordSide.Src)).Should().Be("confirmed");
        (await run.ModeAsync(RecordSide.Dst)).Should().Be("unconfirmed");
        run.ControlWaits.Should().NotContain(RecordSide.Dst, "no control write waits for a side whose replicas confirm none");
        run.Swaps.Should().HaveCount(2).And.OnlyContain(swap => swap.State == KeyMoveStates.Off && swap.Claim.StartsWith("pend|", StringComparison.Ordinal) && !swap.AllowedKeys);
        (await run.Kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Preparing);
    }

    [Theory]
    [InlineData("unconfirmed", 1L, 1)]
    [InlineData("confirmed", 1L, 2)]
    [InlineData(null, 1L, 1)]
    [InlineData(null, 0L, 1)]
    public async Task A_later_step_goes_on_when_the_destination_lists_fewer_replicas_than_its_count(string? stored, long answer, int count)
    {
        Assert.SkipUnless(TwoServerFixture.Replicas == "0", "The destination must list no replica.");
        await using var run = await RunAsync(fixture, new TwoServerKit.KitOptions(DstExpectedReplicas: count));
        run.Answers[RecordSide.Dst] = answer;
        var listed = count;
        run.Kit.ReplicaRole = _ => FakeRoles.Master(Volatile.Read(ref listed));
        run.Destination.Probe = _ => new MasterProbe(Volatile.Read(ref listed), "noeviction");
        run.Destination.Layout = (layout, _) => new ClusterLayout([.. layout.Masters.Select(master => master with { ConfiguredReplicas = count })], layout.Unsettled, layout.ReplicaEndpoints);
        await run.StartAsync();
        (await run.Kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Preparing);

        // The destination lists all its replicas at the start, and one fewer from the next step on.
        Volatile.Write(ref listed, count - 1);
        if (stored is null)
        {
            await run.DeleteModeAsync(RecordSide.Dst);
        }
        else
        {
            await run.StoreAsync(RecordSide.Dst, stored);
        }

        await run.ReadyForNextStepAsync();
        var outcome = await run.StepAsync(TimeSpan.FromMinutes(1));

        outcome!.Plan.Kind.Should().Be(StepKind.Transit, string.Join(';', outcome.Plan.Alerts ?? []));
        (await run.ModeAsync(RecordSide.Dst)).Should().Be(stored ?? (answer > 0 ? "confirmed" : null));
    }

    // A replica that hangs stays in the list of its primary until the replication timeout.
    [Theory]
    [InlineData("Src")]
    [InlineData("Dst")]
    public async Task A_listed_replica_that_answers_no_WAIT_keeps_the_stage_and_no_pending_state_is_written(string hanging)
    {
        await using var run = await RunAsync(fixture);
        var side = Enum.Parse<RecordSide>(hanging);
        await run.StartAsync();
        run.ShowReplicas(1);
        run.Answers[side] = 0;
        await run.ReadyForNextStepAsync();
        var before = (await run.Kit.ReadStateAsync())!;
        var probe = side == RecordSide.Src ? run.Source : run.Destination;
        var (waits, controlWaits) = (probe.Waits, run.ControlWaits.Count);

        var outcome = await run.StepAsync();

        outcome!.Plan.Spec!.State.Should().Be(KeyMoveStates.Copying, "only the check stops the step");
        outcome.Result.Should().BeNull();
        var after = (await run.Kit.ReadStateAsync())!;
        (after.Identity, after.State, after.Durable).Should().Be((before.Identity, KeyMoveStates.Preparing, true));
        run.ControlWaits.Should().HaveCount(controlWaits, "no control write is sent");
        (probe.Waits - waits).Should().BeGreaterThanOrEqualTo(new InstanceDurabilityProbeOptions().Attempts, "a side is judged by a full proof, and each pass of the step runs its own");
        InstanceNodeTests.Alerts(run.AlertList, "stage_pending").Select(alert => alert.Detail)
            .Should().Contain($"instance.replica_evidence:{hanging.ToLowerInvariant()}:no_replica_answers");
    }

    [Fact]
    public async Task A_side_that_hides_its_replicas_passes_the_check_when_WAIT_answers()
    {
        await using var run = await RunAsync(fixture);
        await run.StartAsync();
        run.ShowReplicas(0);
        await run.ReadyForNextStepAsync();

        var outcome = await run.StepAsync();

        outcome!.Result!.Outcome.Should().Be(TransitionOutcome.Completed);
        (await run.Kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.State == KeyMoveStates.Copying && state.Durable);
    }

    [Fact]
    public async Task A_count_of_zero_does_not_stop_the_control_writes_of_a_confirmed_side_from_waiting()
    {
        // On the pair with replicas the node sets no count of zero.
        Assert.SkipUnless(TwoServerFixture.Replicas == "0", "The node expects a replica on this pair.");
        await using var run = await RunAsync(fixture);

        await run.StartAsync();
        await run.StepsAsync();

        (await run.ModeAsync(RecordSide.Dst)).Should().Be("confirmed");
        run.ControlWaits.Should().Contain(RecordSide.Src).And.Contain(RecordSide.Dst);
    }

    [Fact]
    public async Task A_command_map_that_disables_wait_does_not_keep_the_start_waiting()
    {
        await using var run = await RunAsync(fixture);
        run.WaitDisabled = true;

        await run.StartAsync();

        // The client sends WAIT whatever its map says, so each side is judged by what its server answers.
        var replicated = TwoServerFixture.Replicas != "0";
        (await run.ModeAsync(RecordSide.Src)).Should().Be(replicated ? "confirmed" : "unconfirmed");
        (await run.ModeAsync(RecordSide.Dst)).Should().Be(replicated ? "confirmed" : "unconfirmed");
        InstanceNodeTests.Alerts(run.AlertList, Alert).Should().HaveCount(replicated ? 0 : 2);
        (await run.Kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Preparing);
    }

    [Fact]
    public async Task A_late_swap_of_the_leader_before_is_undone_once_the_claim_is_open()
    {
        await using var run = await RunAsync(fixture);
        run.AfterSwap = side => run.LateSwapAsync(side);

        await run.StartAsync();

        run.LateSwaps.Should().Be(1);
        (await run.ModeAsync(RecordSide.Dst)).Should().Be("confirmed");
        (await run.Kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.State == KeyMoveStates.Preparing && state.Durable);
    }

    // The command lands between the leader's read and its raise: before the commit marker, or after it, when only the stored mode can be lowered.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_raise_that_lands_after_the_operator_command_writes_nothing(bool committed)
    {
        await using var run = await RunAsync(fixture);
        run.AfterSwap = async side =>
        {
            await run.LateSwapAsync(side);
            run.FailSwaps = run.LateSwaps > 0;
        };
        await run.StartAsync();
        var lowered = false;
        run.AfterSwap = null;
        run.FailSwaps = false;
        run.BeforeRaise = async side =>
        {
            run.BeforeRaise = null;
            if (committed)
            {
                var state = (await run.Kit.ReadStateAsync())!;
                await run.Kit.RawDst.HashSetAsync(run.Kit.StateKey, StateFields.CommitBegun, state.Id);
                lowered = true;
            }
            else
            {
                lowered = await run.AcceptUnconfirmedWritesAsync(side);
            }

            // A leader that goes on to check its raise gets no answer.
            run.AfterSwap = _ =>
            {
                run.FailSwaps = true;
                return Task.CompletedTask;
            };
        };

        await run.StepAsync(TimeSpan.FromMinutes(1));

        lowered.Should().BeTrue();
        run.RefusedSwaps.Should().Contain((RecordSide.Dst, "unconfirmed"));
        (await run.ModeAsync(RecordSide.Dst)).Should().Be("unconfirmed");

        // The next pass completes the start under the lowered mode.
        await run.StepAsync(TimeSpan.FromMinutes(1));

        (await run.Kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.State == KeyMoveStates.Preparing && state.Durable);
    }

    [Fact]
    public async Task A_start_whose_modes_cannot_be_put_right_is_completed_by_a_later_pass()
    {
        await using var run = await RunAsync(fixture);
        run.AfterSwap = async side =>
        {
            await run.LateSwapAsync(side);
            run.FailSwaps = run.LateSwaps > 0;
        };

        await run.StartAsync();

        (await run.Kit.ReadStateAsync())!.Durable.Should().BeFalse("the move does not go on with a lowered mode");

        run.FailSwaps = false;
        for (var step = 0; step < 5 && !(await run.Kit.ReadStateAsync())!.Durable; step++)
        {
            await run.StepAsync(TimeSpan.FromMinutes(1));
        }

        (await run.Kit.ReadStateAsync())!.Durable.Should().BeTrue();
        (await run.ModeAsync(RecordSide.Dst)).Should().Be("confirmed");
    }

    [Fact]
    public async Task A_mode_that_was_proven_after_the_approval_is_kept()
    {
        await using var run = await RunAsync(fixture);
        await StopBeforeTheMarkerAsync(run);

        // The replica answers again, and the lowered mode is lost, so a pass stores a confirmed one.
        run.Answers[RecordSide.Dst] = 1;
        await run.DeleteModeAsync(RecordSide.Dst);
        await run.StepsAsync();

        (await run.Kit.ReadStateAsync())!.Durable.Should().BeTrue();
        (await run.ModeAsync(RecordSide.Dst)).Should().Be("confirmed");
    }

    [Fact]
    public async Task A_durable_start_whose_check_failed_once_is_completed_by_a_later_pass()
    {
        await using var run = await RunAsync(fixture);
        run.Durable = true;
        run.AfterSwap = async side =>
        {
            await run.LateSwapAsync(side);
            run.FailSwaps = run.LateSwaps > 0;
        };

        await run.StartAsync();

        run.LateSwaps.Should().Be(1);
        (await run.Kit.ReadStateAsync())!.Durable.Should().BeFalse();
        run.FailSwaps = false;
        run.AfterSwap = null;

        await run.StepsAsync();

        (await run.Kit.ReadStateAsync())!.Durable.Should().BeTrue();
        (await run.ModeAsync(RecordSide.Src)).Should().Be("confirmed");
        (await run.ModeAsync(RecordSide.Dst)).Should().Be("confirmed");
    }

    [Theory]
    [InlineData("revert")]
    [InlineData("flag")]
    public async Task A_start_approved_unconfirmed_stays_refused_for_a_cache_made_durable(string way)
    {
        await using var run = await RunAsync(fixture);
        await StopBeforeTheMarkerAsync(run);

        // The lowered mode is lost, the replica answers again, and the cache is durable now.
        run.Answers[RecordSide.Dst] = 1;
        await run.DeleteModeAsync(RecordSide.Dst);
        await run.RedeployAsync(durable: true);
        await run.StepsAsync();

        (await run.Kit.ReadStateAsync())!.Durable.Should().BeFalse("the start approved the side as unconfirmed");
        run.AlertList.Should().Contain(alert => alert.Code == "stage_pending" && alert.Detail.EndsWith("instance.broadcast_durability:dst:wait_or_aof_unavailable:c1", StringComparison.Ordinal));
        (await run.ModeAsync(RecordSide.Dst)).Should().Be("confirmed");

        if (way == "revert")
        {
            await run.RedeployAsync(durable: false);
        }
        else
        {
            run.LowerFlag();
        }

        await run.StepsAsync();

        var state = (await run.Kit.ReadStateAsync())!;
        state.Durable.Should().BeTrue();
        state.State.Should().Be(way == "revert" ? KeyMoveStates.Preparing : KeyMoveStates.Off);
        (await run.ModeAsync(RecordSide.Dst)).Should().Be(way == "revert" ? "confirmed" : null);
    }

    [Fact]
    public async Task A_late_swap_that_raises_a_side_with_no_replica_is_undone_by_the_leader()
    {
        await using var run = await RunAsync(fixture);
        run.Answers[RecordSide.Dst] = 0;
        run.AfterSwap = side => run.LateSwapAsync(side, ReplicaMode.Confirmed);

        await run.StartAsync();

        run.LateSwaps.Should().Be(1);
        (await run.Kit.ReadStateAsync())!.Durable.Should().BeFalse("no replica of the side answers");
        (await run.ModeAsync(RecordSide.Dst)).Should().Be("confirmed");

        run.AfterSwap = null;
        await run.StepsAsync();

        (await run.Kit.ReadStateAsync())!.Durable.Should().BeTrue();
        (await run.ModeAsync(RecordSide.Dst)).Should().Be("unconfirmed");
    }

    [Fact]
    public async Task The_start_alerts_for_each_unconfirmed_side_once()
    {
        await using var run = await RunAsync(fixture);
        run.Answers[RecordSide.Dst] = 0;

        await run.StartAsync();
        await run.StepAsync();

        InstanceNodeTests.Alerts(run.AlertList, Alert).Should().ContainSingle()
            .Which.Detail.Should().Be("dst: no replica confirmed a write or the server refuses WAIT, a failover can lose the last writes of the move; to confirm, allow WAIT for the user before a new start");
    }

    [Fact]
    public async Task A_start_with_a_cache_that_accepts_a_refill_alerts_once_and_moves()
    {
        await using var run = await RunAsync(fixture);
        run.Refill = true;
        run.Answers[RecordSide.Dst] = 0;

        await run.StartAsync();
        await run.StepAsync();

        InstanceNodeTests.Alerts(run.AlertList, "refill_accepted").Should().ContainSingle().Which.Detail.Should().Be("c1");
        (await run.Kit.ReadStateAsync())!.State.Should().NotBe(KeyMoveStates.Off);
    }

    [Fact]
    public async Task A_start_that_stops_at_the_claim_tells_of_no_accepted_refill()
    {
        await using var run = await RunAsync(fixture);
        run.Refill = true;
        // The claim first writes its admission baseline, so a text there that is no baseline refuses it after its check passed.
        await run.Kit.RawDst.StringSetAsync(run.Kit.Placement.Names(RecordSide.Dst).Baseline(TwoServerKit.App, "dst"), "not a baseline");

        await run.StartAsync();
        await run.StepAsync();

        (await run.Kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Off);
        run.Refusals.Should().BeEmpty("the check before the claim passed");
        InstanceNodeTests.Alerts(run.AlertList, "start_blocked").Should().Contain(alert => alert.Detail.StartsWith("start.claim_available:", StringComparison.Ordinal));
        InstanceNodeTests.Alerts(run.AlertList, "refill_accepted").Should().BeEmpty();
    }

    [Theory]
    [InlineData("pend")]
    [InlineData("open")]
    public async Task A_start_does_not_lower_a_confirmed_side_while_another_group_moves(string status)
    {
        await using var run = await RunAsync(fixture);
        run.Answers[RecordSide.Dst] = 0;
        await run.StoreAsync(RecordSide.Dst, "confirmed");
        await run.Kit.RawDst.HashSetAsync(run.Kit.Placement.Claim(RecordSide.Dst).Key, "imd:other", $"{status}|{Token}|inst|");

        await run.StartAsync();

        run.Refusals.Should().ContainSingle().Which.Should().Contain("instance.replica_evidence:dst:was_confirmed");
        (await run.ModeAsync(RecordSide.Dst)).Should().Be("confirmed");
        run.Swaps.Should().BeEmpty();
    }

    [Fact]
    public async Task A_start_lowers_a_confirmed_side_when_no_other_group_moves()
    {
        await using var run = await RunAsync(fixture);
        run.Answers[RecordSide.Dst] = 0;
        await run.StoreAsync(RecordSide.Dst, "confirmed");

        await run.StartAsync();

        (await run.ModeAsync(RecordSide.Dst)).Should().Be("unconfirmed");
    }

    [Fact]
    public async Task A_start_raises_an_unconfirmed_side_that_confirms_again()
    {
        await using var run = await RunAsync(fixture);
        await run.StoreAsync(RecordSide.Dst, "unconfirmed");

        await run.StartAsync();

        (await run.ModeAsync(RecordSide.Dst)).Should().Be("confirmed");
        InstanceNodeTests.Alerts(run.AlertList, Alert).Should().BeEmpty();
    }

    [Theory]
    [InlineData("something else", 1L, "confirmed")]
    [InlineData("something else", 0L, "unconfirmed")]
    [InlineData("", 1L, "confirmed")]
    public async Task A_stored_text_that_is_no_mode_is_replaced_by_the_start(string text, long answer, string mode)
    {
        await using var run = await RunAsync(fixture);
        run.Answers[RecordSide.Dst] = answer;
        await run.StoreAsync(RecordSide.Dst, text);

        await run.StartAsync();

        (await run.ModeAsync(RecordSide.Dst)).Should().Be(mode);
        (await run.Kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Preparing);
    }

    [Theory]
    [InlineData(false, "changed")]
    [InlineData(true, "RedisTimeoutException")]
    public async Task A_mode_that_could_not_be_stored_stops_the_step(bool fails, string error)
    {
        await using var run = await RunAsync(fixture);
        run.RefuseSwaps = !fails;
        run.FailSwaps = fails;

        await run.StartAsync();

        var reason = "instance.replica_evidence:src:not_stored:" + error;
        run.Blocks.Should().Equal(reason);
        var state = (await run.Kit.ReadStateAsync())!;
        state.State.Should().Be(KeyMoveStates.Off);
        state.Field(StateFields.Blocked).Should().Be("start_blocked:" + reason);
        (await run.AllowedKeysStoredAsync()).Should().BeFalse();
        (await run.Kit.RawDst.HashExistsAsync(run.Kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + run.Kit.Group)).Should().BeFalse("the start gave back its pend");

        run.RefuseSwaps = run.FailSwaps = false;
        await run.StepAsync();

        (await run.ModeAsync(RecordSide.Dst)).Should().Be("confirmed");
        (await run.Kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Preparing);
    }

    [Fact]
    public async Task A_mode_that_changed_after_the_gate_read_it_is_not_overwritten()
    {
        await using var run = await RunAsync(fixture);
        run.Answers[RecordSide.Dst] = 0;
        var reads = 0;
        string? changed = null;
        run.AfterGateRead = async side =>
        {
            // Another leader stores the other mode behind the gate's read.
            if (side == RecordSide.Dst && ++reads == 1)
            {
                changed = await run.ModeAsync(side) == "confirmed" ? "unconfirmed" : "confirmed";
                await run.StoreAsync(side, changed);
            }
        };

        await run.StartAsync();

        changed.Should().NotBeNull();
        run.RefusedSwaps.Should().Equal([(RecordSide.Dst, changed)]);
        run.Blocks.Should().Equal("instance.replica_evidence:dst:not_stored:changed");
        (await run.Kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Off);
        (await run.AllowedKeysStoredAsync()).Should().BeFalse();
    }

    [Fact]
    public async Task A_leader_that_lost_its_lease_after_the_gate_stores_no_mode()
    {
        await using var run = await RunAsync(fixture);
        run.Answers[RecordSide.Dst] = 0;

        // A first start that stops at the store, so the node exists before the step that loses its lease.
        run.RefuseSwaps = true;
        await run.StartAsync();
        run.RefuseSwaps = false;
        var reads = 0;
        run.AfterGateRead = async side =>
        {
            if (side == RecordSide.Dst && ++reads == 1)
            {
                await run.ReleaseLeaseAsync();
            }
        };

        await run.StepAsync();

        reads.Should().BePositive();
        run.Refusals.Should().BeEmpty("the gate accepted before the lease was gone");
        run.Swaps.Should().BeEmpty();
        (await run.ModeAsync(RecordSide.Dst)).Should().BeNull();
        (await run.Kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Off);
        (await run.AllowedKeysStoredAsync()).Should().BeFalse();
    }

    [Fact]
    public async Task A_leader_that_loses_its_lease_between_the_two_modes_stores_no_more()
    {
        await using var run = await RunAsync(fixture);

        // A first start that stops at the store, so the node exists before the step that loses its lease.
        run.RefuseSwaps = true;
        await run.StartAsync();
        run.RefuseSwaps = false;
        var controlWaits = 0;
        run.AfterSwap = async side =>
        {
            if (side == RecordSide.Src)
            {
                await run.ReleaseLeaseAsync();
                controlWaits = run.ControlWaits.Count;
            }
        };

        await run.StepAsync();

        (await run.ModeAsync(RecordSide.Src)).Should().Be("confirmed");
        (await run.ModeAsync(RecordSide.Dst)).Should().BeNull();
        run.ControlWaits.Should().HaveCount(controlWaits, "no control write goes out after the lease is gone");
        (await run.Kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Off);
        (await run.AllowedKeysStoredAsync()).Should().BeFalse();
    }

    [Fact]
    public async Task One_unanswered_wait_at_the_start_leaves_the_side_confirmed()
    {
        await using var run = await RunAsync(fixture);
        run.ProbeAnswers[RecordSide.Dst] = number => number == 1 ? 0 : 1;

        await run.StartAsync();

        (await run.ModeAsync(RecordSide.Dst)).Should().Be("confirmed");
        run.Destination.Waits.Should().BeGreaterThan(1);
    }

    [Fact]
    public async Task A_swapped_mode_is_kept_for_a_read_that_fails_and_a_removed_one_is_not()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var rules = new ReplicaRules(kit.ModesOn(kit.DstDb), _ => false);
        var fail = false;
        kit.BeforeStringGetOf = (side, _) =>
        {
            if (fail && side == RecordSide.Dst)
            {
                throw new RedisTimeoutException(CommandFlags.None, "The destination does not answer.", CommandStatus.Sent);
            }
        };

        var claim = await kit.ModeClaimAsync();
        (await rules.SwapAsync(RecordSide.Src, ReplicaMode.Confirmed, null, claim, Ct)).Should().BeTrue();
        await kit.RawDst.KeyDeleteAsync(kit.Placement.Claim(RecordSide.Dst).Key);
        fail = true;
        (await rules.OfAsync(RecordSide.Src)).Should().Be(ReplicaRule.Acknowledged);
        fail = false;
        (await rules.ClearAsync(Ct)).Should().BeTrue();
        fail = true;
        (await rules.OfAsync(RecordSide.Src)).Should().Be(ReplicaRule.Unconfirmed);
    }

    // The destination is approved unconfirmed, the claim is open, and the check under it fails.
    internal static async Task StopBeforeTheMarkerAsync(Run run)
    {
        run.Answers[RecordSide.Dst] = 0;
        run.FailOpenReads = true;
        await run.StartAsync();
        run.FailOpenReads = false;

        var pending = (await run.Kit.ReadStateAsync())!;
        pending.Durable.Should().BeFalse();
        pending.Field(StateFields.CommitBegun).Should().NotBe(pending.Id);
    }

    internal static async Task<Run> RunAsync(TwoServerFixture fixture, TwoServerKit.KitOptions? options = null) => new(await TwoServerKit.CreateAsync(fixture, options));

    internal sealed record Swap(string State, string Claim, bool AllowedKeys);

    // One leader whose first step is the start. Both sides confirm unless the test says otherwise.
    internal sealed class Run(TwoServerKit kit) : IAsyncDisposable
    {
        private readonly SemaphoreSlim _stepped = new(0);
        private readonly List<NodeAdvert> _fleet = [];
        private KeyMoveNode? _node;
        private IRedisConnector? _connector;
        private HookedTopology? _source;
        private HookedTopology? _destination;

        public TwoServerKit Kit { get; } = kit;

        // How many replicas of each side answer a WAIT, for the probes and the control writes alike.
        public Dictionary<RecordSide, long> Answers { get; } = new() { [RecordSide.Src] = 1, [RecordSide.Dst] = 1 };

        // Given the number of the probe's WAIT from 1; a side without one answers as above.
        public Dictionary<RecordSide, Func<int, long>> ProbeAnswers { get; } = [];

        public HookedTopology Source => _source ??= Hooked(RecordSide.Src);

        public HookedTopology Destination => _destination ??= Hooked(RecordSide.Dst);

        public IKeyMoveOperations Operations => new KeyMoveOperations(
            new Router(new RouterCore(Kit.Time, TestSettings.Of(_ => true), NullLogger.Instance), Array.Empty<Func<RouterCore, (string Name, Type Type, object Cache)>>()) { KeyMove = _node },
            null!);

        public List<KeyMoveAlert> AlertList { get; } = [];

        public List<Swap> Swaps { get; } = [];

        // The side of each WAIT a control write sent.
        public System.Collections.Concurrent.ConcurrentQueue<RecordSide> ControlWaits { get; } = new();

        public List<(RecordSide Side, string? Stored)> RefusedSwaps { get; } = [];

        public bool RefuseSwaps { get; set; }

        public bool FailSwaps { get; set; }

        // The group's cache is durable.
        public bool Durable { get; set; }

        // A read of a mode under the open claim gets no answer.
        public bool FailOpenReads { get; set; }

        public int LateSwaps { get; private set; }

        // The probes' connections have a command map that disables WAIT.
        public bool WaitDisabled { get; set; }

        // The group's cache has no origin and accepts a refill.
        public bool Refill { get; set; }

        // Runs after the start gate has read a mode under its pend.
        public Func<RecordSide, Task>? AfterGateRead { get; set; }

        // Runs before a side is raised to confirmed under the open claim.
        public Func<RecordSide, Task>? BeforeRaise { get; set; }

        // Runs after a mode is stored.
        public Func<RecordSide, Task>? AfterSwap { get; set; }

        public IEnumerable<string> Refusals => InstanceNodeTests.Alerts(AlertList, "instance_gate_refused").Select(alert => alert.Detail);

        // The planner blocks a start too, while it waits for its inventory.
        public IEnumerable<string> Blocks => InstanceNodeTests.Alerts(AlertList, "start_blocked").Select(alert => alert.Detail).Where(detail => detail.StartsWith("instance.", StringComparison.Ordinal));

        public async Task StartAsync(bool seed = true)
        {
            if (Durable && TwoServerFixture.Replicas == "0")
            {
                Kit.Persistence = ScriptedPrimary.Persistence;
            }

            // On the pair with replicas a durable start expects ROLE to list one.
            if (Durable && TwoServerFixture.Replicas != "0")
            {
                Kit.ReplicaRole = _ => FakeRoles.Master(1);
            }

            // The plain pair has no replica, so a control write that waits for one gets the side's answer.
            Kit.WaitAcknowledgments = Acknowledge;
            (_node, _connector) = await InstanceNodeTests.StartReadyAsync(
                Kit, AlertList, _stepped, topology: side => side == RecordSide.Src ? Source : Destination, modes: modes => new Recording(modes, this), refill: Refill, durable: Durable, advertised: _fleet, seed: seed);

            // The start of the node sets its own for a durable cache on the plain pair.
            Kit.WaitAcknowledgments = Acknowledge;
        }

        // A step that renews moves the clock in parts of half a lifetime, so the lease never runs out. Any other step takes a lease that ran out.
        public async Task<StepOutcome?> StepAsync(TimeSpan later = default, bool renew = false)
        {
            var pause = later + InventoryMoverStatus.ReuseFor + TimeSpan.FromSeconds(1);
            for (var part = new KeyMoveStateOptions().LeaseTtl / 2; renew && pause > part; pause -= part)
            {
                await AdvanceAsync(part);
                (await _node!.HoldLeaseAsync(Kit.Group)).Should().BeTrue();
            }

            await AdvanceAsync(pause);
            (await _node!.HoldLeaseAsync(Kit.Group)).Should().BeTrue();
            return await _node.StepSettledAsync(Kit.Group, Ct);
        }

        public Task<bool> AcceptUnconfirmedWritesAsync(RecordSide side) =>
            _node!.Runtime!.Commands.AcceptUnconfirmedWritesAsync(side, ApprovalKinds.UnconfirmedWritesConfirmation, "alice", Ct);

        // Steps until the pending start completes, or a few times when it does not.
        public async Task StepsAsync()
        {
            for (var step = 0; step < 5 && !(await Kit.ReadStateAsync())!.Durable; step++)
            {
                await StepAsync(TimeSpan.FromMinutes(1), renew: true);
            }
        }

        // The same move under a new process, whose cache is durable or not.
        public async Task RedeployAsync(bool durable)
        {
            await _node!.StopAsync();
            _connector!.Dispose();
            _source = null;
            _destination = null;
            Durable = durable;
            Kit.Persistence = null;
            Kit.ReplicaRole = null;
            await StartAsync(seed: false);
        }

        // What both servers answer to ROLE.
        public void ShowReplicas(int listed)
        {
            Kit.ReplicaRole = _ => FakeRoles.Master(listed);
            Source.Role = Destination.Role = () => FakeRoles.Master(listed);
        }

        public void LowerFlag()
        {
            var lowered = Enumerable.Range(1, 2).Select(number => PlannerKit.Advert($"n{number}", fl: 0, ca: "c1", scope: "s1", group: Kit.Group)).ToArray();
            _fleet.Clear();
            _fleet.AddRange(lowered);
        }

        public async Task RaiseFlagAsync()
        {
            var state = (await Kit.ReadStateAsync())!;
            _fleet.Clear();
            _fleet.AddRange(InstanceNodeTests.Acknowledging(Kit, state));
            await Kit.RawDst.HashSetAsync(Kit.StateKey, StateFields.DryRun, new DryRunStamp(Kit.Time.GetUtcNow(), 1_000, "ok", state.Id).Encode());
        }

        // What the nodes advertise once they are ready for the step after the start.
        public async Task ReadyForNextStepAsync()
        {
            await RaiseFlagAsync();
            var state = (await Kit.ReadStateAsync())!;
            var ready = _fleet.Select(advert => advert with
            {
                Tokens = [.. advert.Tokens, InstanceMoveRegistrationEvidence.ReadsBoth(Kit.Group, state), InstanceMoveRegistrationEvidence.ReceivingGroupsReady(Kit.Group, state)],
            }).ToArray();
            _fleet.Clear();
            _fleet.AddRange(ready);
        }

        public Task<bool> DeleteModeAsync(RecordSide side) => Kit.RawDst.KeyDeleteAsync(ModeKey(side));

        // The swap a stalled leader of the same start sends late: its claim token is the same, and it lowers or raises the side.
        public async Task LateSwapAsync(RecordSide side, ReplicaMode late = ReplicaMode.Unconfirmed)
        {
            if (side != RecordSide.Dst || LateSwaps > 0)
            {
                return;
            }

            var field = (await Kit.RawDst.HashGetAsync(Kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + Kit.Group)).ToString().Split('|');
            var claim = new ReplicaModeClaim(Kit.Group, ClaimGrammar.Pending, field[1]);
            var replaced = late == ReplicaMode.Confirmed ? ReplicaMode.Unconfirmed : ReplicaMode.Confirmed;
            (await Kit.ModesOn(Kit.RawDst).SwapAsync(side, late, replaced, claim, Ct)).Should().BeTrue();
            LateSwaps++;
        }

        // The new driver takes a step of its own first, and no other one enters meanwhile.
        public async Task RewireAsync()
        {
            while (_stepped.Wait(0))
            {
                // A step of the driver that stops now.
            }

            await _node!.RewireNowAsync();
            await _stepped.WaitAsync(Ct);
        }

        public async Task LoseAndTakeLeaseAsync()
        {
            Kit.Time.Advance(new KeyMoveStateOptions().LeaseTtl);
            (await _node!.HoldLeaseAsync(Kit.Group)).Should().BeTrue();
        }

        public Task ReleaseLeaseAsync() => _node!.ReleaseLeaseAsync(Kit.Group);

        public Task<bool> AllowedKeysStoredAsync() => Kit.RawDst.KeyExistsAsync(new InstanceAllowedKeyRecords(Kit.Placement).Key(Kit.Group));

        public async Task<string?> ModeAsync(RecordSide side) => await Kit.RawDst.StringGetAsync(ModeKey(side));

        public async Task StoreAsync(RecordSide side, string text) => await Kit.RawDst.StringSetAsync(ModeKey(side), text);

        public async ValueTask DisposeAsync()
        {
            if (_node is not null)
            {
                await _node.StopAsync();
            }

            _connector?.Dispose();
            _stepped.Dispose();
            await Kit.DisposeAsync();
        }

        // A renewal of the lease loop that answers after a later move of the clock dates the lease back past its lifetime, so each one has ended before the clock moves again.
        private async Task AdvanceAsync(TimeSpan by)
        {
            Kit.Time.Advance(by);
            if (by >= InstanceNodeTests.LeaseRenew)
            {
                await InstanceNodeTests.LeaseLoopWaitsAsync(Kit.Time);
            }
        }

        private long Acknowledge(RecordSide side, int asked)
        {
            ControlWaits.Enqueue(side);
            return Answers[side] > 0 ? asked : 0;
        }

        private RedisKey ModeKey(RecordSide side) => Kit.Placement.Names(RecordSide.Dst).ReplicaMode(TwoServerKit.App, SideCapabilities.Label(side));

        private HookedTopology Hooked(RecordSide side) => WaitDisabled
            ? new(WithoutWait(side))
            : new(InstanceNodeTests.Topology(Kit, side))
            {
                // A durable start also reads each primary's policy and its append-only file.
                Probe = Durable ? _ => new MasterProbe(1, "noeviction") : null,
                Info = Durable && TwoServerFixture.Replicas == "0" ? (_, text) => ScriptedPrimary.Persistence + text : null,
                Wait = (_, number) => ProbeAnswers.TryGetValue(side, out var answer) ? answer(number) : Answers[side],
            };

        private MultiplexerTopology WithoutWait(RecordSide side) => new(
            Kit.Conns.Barrier(side).Multiplexer,
            side == RecordSide.Src ? Kit.Views.SourcePrefix : string.Empty,
            true,
            Kit.SrcCapabilities.Version,
            0,
            connect: async options =>
            {
                options.CommandMap = CommandMap.Create(["WAIT"], available: false);
                return await ConnectionMultiplexer.ConnectAsync(options);
            },
            barrierWait: Kit.Options.BarrierWait,
            time: Kit.Time);

        private sealed class Recording(IReplicaModes inner, Run run) : IReplicaModes
        {
            public async Task<ReplicaMode?> ReadAsync(RecordSide side, CancellationToken cancellationToken)
            {
                if (run.FailOpenReads && cancellationToken.CanBeCanceled && (await ClaimAsync()).StartsWith("open|", StringComparison.Ordinal))
                {
                    throw new RedisTimeoutException(CommandFlags.None, "The destination does not answer.", CommandStatus.Sent);
                }

                var read = await inner.ReadAsync(side, cancellationToken);

                // The rules read with no token, so this is a step's read.
                if (cancellationToken.CanBeCanceled && run.AfterGateRead is { } after && (await ClaimAsync()).StartsWith("pend|", StringComparison.Ordinal))
                {
                    await after(side);
                }

                return read;
            }

            public async Task<bool> SwapAsync(RecordSide side, ReplicaMode mode, ReplicaMode? replaces, ReplicaModeClaim claim, CancellationToken cancellationToken)
            {
                if (run.RefuseSwaps)
                {
                    return false;
                }

                if (run.FailSwaps)
                {
                    throw new RedisTimeoutException(CommandFlags.None, "The destination does not answer.", CommandStatus.Sent);
                }

                run.Swaps.Add(new((await run.Kit.ReadStateAsync())!.State, await ClaimAsync(), await run.AllowedKeysStoredAsync()));
                if (mode == ReplicaMode.Confirmed && claim.Status == ClaimGrammar.Open && run.BeforeRaise is { } before)
                {
                    await before(side);
                }

                var swapped = await inner.SwapAsync(side, mode, replaces, claim, cancellationToken);
                if (!swapped)
                {
                    run.RefusedSwaps.Add((side, await run.ModeAsync(side)));
                }
                else if (run.AfterSwap is { } after)
                {
                    await after(side);
                }

                return swapped;
            }

            public Task<bool> ClearAsync(CancellationToken cancellationToken) => inner.ClearAsync(cancellationToken);

            private async Task<string> ClaimAsync() =>
                (await run.Kit.RawDst.HashGetAsync(run.Kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + run.Kit.Group)).ToString();
        }
    }
}
