using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// One leader pass on the state it read: a new leader compares with the generations stored in the state, or else with the baselines it could read.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMovePassTests(TwoServerFixture fixture)
{
    private const string HealthyPersistence = "\r\naof_enabled:1\r\naof_last_write_status:ok\r\naof_last_bgrewrite_status:ok\r\naof_rewrite_in_progress:0\r\naof_rewrite_scheduled:0\r\n";
    private static readonly TimeSpan AdvertFresh = new StageDriverOptions().AdvertFresh;

    // Ends a test whose two calls never meet; a passing run does not wait for it.
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_baseline_that_could_not_be_read_ends_the_pass_and_the_next_pass_reads_it_again()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var fence = await FenceAsync(kit);
        var src = (await kit.Generations.ReadAsync(RecordSide.Src, Ct))!.Value;
        var baselines = Substitute.For<IAdmissionBaselines>();
        baselines.ReadSrcAsync(default!, Ct).ReturnsForAnyArgs(Task.FromResult<AdmissionBaseline?>(new AdmissionBaseline(src, "t1")));
        baselines.ReadDstAsync(default!, Ct).ReturnsForAnyArgs(
            Task.FromException<AdmissionBaseline?>(new TimeoutException("the baseline read timed out")),
            Task.FromResult<AdmissionBaseline?>(new AdmissionBaseline(new ServerGeneration("gone", "gone"), "t1")));
        await using var pass = Pass(kit, baselines);

        (await pass.RunAsync(kit.Group, state, fence, Ct)).Should().Be(InstancePassOutcome.Unseeded);
        (await pass.RunAsync(kit.Group, (await kit.ReadStateAsync())!, fence, Ct)).Should().Be(InstancePassOutcome.Written);

        (await kit.ReadStateAsync())!.HoldAuto.Should().Be("failure:dst:generation");
    }

    [Fact]
    public async Task A_malformed_baseline_seeds_nothing_and_the_pass_goes_on()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        await kit.RawDst.StringSetAsync(kit.Placement.Names(RecordSide.Dst).Baseline(TwoServerKit.App, "dst"), "malformed");
        await using var pass = Pass(kit, rk.Baselines);

        (await pass.RunAsync(kit.Group, state, await FenceAsync(kit), Ct)).Should().Be(InstancePassOutcome.Unchanged);
    }

    [Fact]
    public async Task A_failover_seen_under_a_hold_of_another_cause_still_counts_for_the_next_leader()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var fence = await FenceAsync(kit);
        await using (var first = Pass(kit, rk.Baselines))
        {
            await first.RunAsync(kit.Group, state, fence, Ct);
            kit.Generations.Change(RecordSide.Src);
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldAuto, "contract_broken:c1");
            (await first.RunAsync(kit.Group, (await kit.ReadStateAsync())!, fence, Ct)).Should().Be(InstancePassOutcome.Unchanged);
        }

        // The upkeep already moved the baseline to the new generation.
        var now = (await kit.Generations.ReadAsync(RecordSide.Src, Ct))!.Value;
        await rk.SeedBaselineAsync("src", new AdmissionBaseline(now, InstanceRecoveryKit.Token));
        await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.HoldAuto);
        await using var next = Pass(kit, rk.Baselines);

        await next.RunAsync(kit.Group, (await kit.ReadStateAsync())!, fence, Ct);

        (await kit.ReadStateAsync())!.HoldAuto.Should().Be("failure:src:generation");
    }

    [Fact]
    public async Task A_group_that_stopped_moving_closes_its_pause()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var fence = await FenceAsync(kit);
        await using var pass = Pass(kit, rk.Baselines);
        await pass.RunAsync(kit.Group, state, fence, Ct);
        pass.Kept.Should().Be(1);

        await pass.RunAsync(kit.Group, state with { State = KeyMoveStates.Done }, fence, Ct);

        pass.Kept.Should().Be(0);
    }

    [Fact]
    public async Task A_durable_group_that_has_not_started_gets_a_proof_when_the_start_asks_for_one()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await using var pass = DurablePass(kit, Replicated(kit));

        (await pass.ReadWaitProofAsync(kit.Group, RecordSide.Dst, Ct)).Should().NotBeNull();
    }

    [Fact]
    public async Task The_start_reuses_a_reading_younger_than_half_the_advert_window()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var topology = Replicated(kit);
        await using var pass = DurablePass(kit, topology);

        await pass.ReadWaitProofAsync(kit.Group, RecordSide.Dst, Ct);
        await pass.ReadWaitProofAsync(kit.Group, RecordSide.Dst, Ct);
        topology.Waits.Should().Be(1);
        kit.Time.Advance((AdvertFresh / 2) + TimeSpan.FromMilliseconds(1));
        await pass.ReadWaitProofAsync(kit.Group, RecordSide.Dst, Ct);

        topology.Waits.Should().Be(2);
    }

    [Fact]
    public async Task A_group_that_stays_off_and_is_not_asked_is_never_probed()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = (await MoveAsync(rk)) with { State = KeyMoveStates.Off };
        var fence = await FenceAsync(kit);
        var topology = Replicated(kit);
        await using var pass = DurablePass(kit, topology);

        for (var i = 0; i < 3; i++)
        {
            await pass.RunAsync(kit.Group, state, fence, Ct);
        }

        topology.Waits.Should().Be(0);
        topology.Opened.Should().Be(0);
        pass.Kept.Should().Be(0);
    }

    [Fact]
    public async Task The_probes_of_a_start_are_closed_when_the_node_stops_leading()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var topology = Replicated(kit);
        await using var pass = DurablePass(kit, topology);
        var primary = (await pass.ReadWaitProofAsync(kit.Group, RecordSide.Dst, Ct))!.Primaries[0];
        topology.ConnectionFor(primary).IsConnected.Should().BeTrue();

        await pass.ForgetAsync(kit.Group);

        topology.ConnectionFor(primary).IsConnected.Should().BeFalse();
    }

    [Fact]
    public async Task A_pass_at_off_keeps_the_probes_of_a_start_only_while_it_is_asked_for()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = (await MoveAsync(rk)) with { State = KeyMoveStates.Off };
        var fence = await FenceAsync(kit);
        var topology = Replicated(kit);
        await using var pass = DurablePass(kit, topology);
        var primary = (await pass.ReadWaitProofAsync(kit.Group, RecordSide.Dst, Ct))!.Primaries[0];

        kit.Time.Advance(AdvertFresh);
        await pass.RunAsync(kit.Group, state, fence, Ct);
        topology.ConnectionFor(primary).IsConnected.Should().BeTrue();
        kit.Time.Advance(TimeSpan.FromMilliseconds(1));
        await pass.RunAsync(kit.Group, state, fence, Ct);

        topology.ConnectionFor(primary).IsConnected.Should().BeFalse();
    }

    [Fact]
    public async Task A_started_move_probes_on_the_connections_the_start_opened()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var src = Replicated(kit, RecordSide.Src);
        var topology = Replicated(kit);
        await using var pass = DurablePass(kit, topology, src);
        await pass.ReadWaitProofAsync(kit.Group, RecordSide.Src, Ct);
        await pass.ReadWaitProofAsync(kit.Group, RecordSide.Dst, Ct);

        await pass.RunAsync(kit.Group, state, await FenceAsync(kit), Ct);

        (src.Waits, topology.Waits).Should().Be((2, 2));
        (src.Opened, topology.Opened).Should().Be((1, 1));
        (await pass.ReadWaitProofAsync(kit.Group, RecordSide.Dst, Ct)).Should().NotBeNull();
        topology.Waits.Should().Be(2);
    }

    [Fact]
    public async Task A_start_reading_that_fails_on_the_server_reaches_the_gate_with_its_reason()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var topology = Replicated(kit);
        topology.Layout = (_, _) => throw new RedisTimeoutException(CommandFlags.None, "The layout read timed out.", CommandStatus.Sent);
        await using var pass = DurablePass(kit, topology, topology);

        var ready = InstanceMoveGateTests.Ready();
        var input = ready with
        {
            Caches = [new InstanceMoveCacheRequirements("a", Durable: true)],
            Source = ready.Source with { ReadStartWait = (generation, ct) => pass.ReadStartAsync(kit.Group, RecordSide.Src, generation, ct) },
        };

        var decision = await InstanceMoveGates.BeforeStartAsync(input, PlannerKit.Defaults, Ct);

        decision.Failures.Should().Contain(new GateFailure("instance.replica_evidence", "src:unreadable:read_timeout"));
    }

    [Fact]
    public async Task A_durable_start_takes_its_proof_from_the_reading_that_gave_the_mode()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ready = InstanceMoveGateTests.Ready();
        var time = (ManualTimeProvider)ready.Time;
        var generations = new OneGeneration(ready.Source.CapabilityGeneration!.Value);
        var topology = Replicated(kit);
        var answer = 0;
        topology.Wait = (_, _) => answer;
        await using var pass = DurablePass(kit, topology, generations: generations, time: time);
        var endpoint = kit.DstMux.GetEndPoints()[0];

        // The kept reading expires, and the replica answers again, between the mode and the proof.
        var destination = ready.Destination with
        {
            ReadStartWait = (generation, ct) => pass.ReadStartAsync(kit.Group, RecordSide.Dst, generation, ct),
            ReadWaitProof = ct => pass.ReadWaitProofAsync(kit.Group, RecordSide.Dst, ct),
            ReadPreflight = _ =>
            {
                time.Advance(AdvertFresh);
                answer = 1;
                return Task.FromResult(new InstanceMovePreflight([], [new InstancePrimaryReading(RecordSide.Dst, time.GetUtcNow(), endpoint, 1, true)]));
            },
        };
        var input = ready with { Caches = [new InstanceMoveCacheRequirements("a", Durable: true)], Destination = destination, ReadPlainWritesDrained = _ => Task.FromResult(true) };

        var decision = await InstanceMoveGates.BeforeStartAsync(input, PlannerKit.Defaults, Ct);

        decision.Failures.Should().Contain(new GateFailure("instance.broadcast_durability", "dst:wait_or_aof_unavailable:a"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_missing_replica_answer_of_another_server_is_not_taken(bool refused)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var ready = InstanceMoveGateTests.Ready();
        var time = (ManualTimeProvider)ready.Time;

        // The shared connection already shows a new server, while the probe's own still reaches the one before.
        var generations = new DivergingGenerations(kit.Conns.Generations()) { Diverged = true };
        var topology = Replicated(kit);
        topology.Wait = (_, _) => refused ? throw new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'wait' command") : 0;
        await using var pass = DurablePass(kit, topology, generations: generations, time: time);
        var server = (await ((IGenerationSource)generations).ReadAsync(RecordSide.Dst, Ct))!.Value;

        var reading = await pass.ReadStartAsync(kit.Group, RecordSide.Dst, server, Ct);

        reading!.WaitConfirmed.Should().BeFalse();
        reading.Reason.Should().StartWith("generation_changed:");
        var refusal = ready with { Destination = ready.Destination with { ReadStartWait = (_, _) => Task.FromResult<InstanceDurabilityReading?>(reading with { Generation = ready.Destination.CapabilityGeneration }) } };
        var waiting = await InstanceMoveGates.BeforeStartAsync(refusal, PlannerKit.Defaults, Ct);
        waiting.Failures.Should().Contain(new GateFailure("instance.replica_evidence", "dst:unreadable:generation_changed"));
        waiting.Approval.Should().BeNull("a start without its approval stores no mode");
        var opened = topology.Opened;

        generations.Diverged = false;
        time.Advance(AdvertFresh);
        server = (await ((IGenerationSource)generations).ReadAsync(RecordSide.Dst, Ct))!.Value;
        var later = await pass.ReadStartAsync(kit.Group, RecordSide.Dst, server, Ct);

        later!.Reason.Should().StartWith("wait_unconfirmed:");
        topology.Opened.Should().BeGreaterThan(opened, "the connection that showed another server was dropped");
    }

    [Fact]
    public async Task A_start_reading_of_a_closed_pass_says_the_probe_is_closed()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var pass = DurablePass(kit, Replicated(kit));
        await pass.DisposeAsync();

        var reading = await pass.ReadStartAsync(kit.Group, RecordSide.Dst, null, Ct);

        reading.Should().NotBeNull();
        reading!.Reason.Should().Be(InstanceDurabilityProbe.Closed);
        reading.Proof.Should().BeNull();
    }

    [Fact]
    public async Task The_start_probes_of_a_group_that_is_not_durable_are_closed_while_it_moves()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var topology = Replicated(kit);
        await using var pass = DurablePass(kit, topology, durable: false);
        (await pass.ReadStartAsync(kit.Group, RecordSide.Dst, null, Ct)).Should().NotBeNull();
        var opened = topology.Opened;
        kit.Time.Advance(AdvertFresh + TimeSpan.FromSeconds(1));

        await pass.RunAsync(kit.Group, state, await FenceAsync(kit), Ct);
        await pass.ReadStartAsync(kit.Group, RecordSide.Dst, null, Ct);

        topology.Opened.Should().Be(opened * 2, "the pair nobody asked for was closed, so this reading opened another");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_leader_stores_a_lost_mode_again_when_a_write_is_confirmed(bool durable)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var modes = kit.ModesOn(kit.RawDst);
        await using var pass = DurablePass(kit, Replicated(kit), durable: durable, modes: modes);

        await pass.RunAsync(kit.Group, state, await FenceAsync(kit), Ct);

        (await modes.ReadAsync(RecordSide.Src, Ct)).Should().Be(ReplicaMode.Confirmed);
        (await modes.ReadAsync(RecordSide.Dst, Ct)).Should().Be(ReplicaMode.Confirmed);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_lost_mode_is_not_stored_as_unconfirmed_during_a_move(bool durable)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var fence = await FenceAsync(kit);
        var modes = kit.ModesOn(kit.RawDst);
        var topology = Replicated(kit);
        topology.Wait = (_, _) => 0;
        List<KeyMoveAlert> alerts = [];
        await using var pass = DurablePass(kit, topology, durable: durable, modes: modes, alert: alerts.Add);

        await pass.RunAsync(kit.Group, state, fence, Ct);
        kit.Time.Advance(AdvertFresh);
        await pass.RunAsync(kit.Group, (await kit.ReadStateAsync())!, fence, Ct);

        (await modes.ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();
        InstanceNodeTests.Alerts(alerts, "replica_unconfirmed").Should().ContainSingle()
            .Which.Detail.Should().Be("dst: the stored replica mode is lost and no replica confirmed a write");
    }

    [Theory]
    [InlineData(true, 1)]
    [InlineData(false, 0)]
    public async Task A_pass_with_both_modes_sends_no_extra_probe(bool durable, int waits)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var modes = kit.ModesOn(kit.RawDst);
        await kit.PlantModeAsync(RecordSide.Src, ReplicaMode.Confirmed);
        await kit.PlantModeAsync(RecordSide.Dst, ReplicaMode.Unconfirmed);
        var (src, dst) = (Replicated(kit, RecordSide.Src), Replicated(kit));
        await using var pass = DurablePass(kit, dst, src, durable, modes);

        await pass.RunAsync(kit.Group, state, await FenceAsync(kit), Ct);

        (src.Waits, dst.Waits).Should().Be((waits, waits));
        (await modes.ReadAsync(RecordSide.Dst, Ct)).Should().Be(ReplicaMode.Unconfirmed);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Only_a_reading_that_says_wait_fails_reports_a_lost_mode(bool durable)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var fence = await FenceAsync(kit);
        var topology = Replicated(kit);
        topology.BeforeWait = (_, _) => Task.FromException(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost"));
        List<KeyMoveAlert> alerts = [];
        await using var pass = DurablePass(kit, topology, durable: durable, modes: kit.ModesOn(kit.RawDst), alert: alerts.Add);

        await pass.RunAsync(kit.Group, state, fence, Ct);
        InstanceNodeTests.Alerts(alerts, "replica_unconfirmed").Should().BeEmpty("the reading says nothing about WAIT");
        topology.BeforeWait = null;
        topology.Wait = (_, _) => 0;
        kit.Time.Advance(AdvertFresh);
        await pass.RunAsync(kit.Group, (await kit.ReadStateAsync())!, fence, Ct);

        InstanceNodeTests.Alerts(alerts, "replica_unconfirmed").Should().ContainSingle();
    }

    [Fact]
    public async Task A_mode_that_is_found_and_lost_again_is_reported_again()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var fence = await FenceAsync(kit);
        var modes = kit.ModesOn(kit.RawDst);
        var topology = Replicated(kit);
        topology.Wait = (_, _) => 0;
        List<KeyMoveAlert> alerts = [];
        await using var pass = DurablePass(kit, topology, modes: modes, alert: alerts.Add);

        await pass.RunAsync(kit.Group, state, fence, Ct);
        await kit.PlantModeAsync(RecordSide.Dst, ReplicaMode.Confirmed);
        await pass.RunAsync(kit.Group, (await kit.ReadStateAsync())!, fence, Ct);
        await kit.RawDst.KeyDeleteAsync(kit.Placement.Names(RecordSide.Dst).ReplicaMode(TwoServerKit.App, "dst"));
        await pass.RunAsync(kit.Group, (await kit.ReadStateAsync())!, fence, Ct);

        InstanceNodeTests.Alerts(alerts, "replica_unconfirmed").Should().HaveCount(2);
    }

    [Fact]
    public async Task A_reading_is_handed_over_before_the_other_side_answers()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var (handed, answer) = (Signal(), Signal());
        var topology = Replicated(kit);
        topology.BeforeWait = (_, _) => answer.Task;
        await using var pass = DurablePass(kit, topology, readingTaken: reading =>
        {
            if (reading.Side == RecordSide.Src)
            {
                handed.TrySetResult();
            }
        });

        var run = pass.RunAsync(kit.Group, state, await FenceAsync(kit), Ct);
        try
        {
            await handed.Task.WaitAsync(Deadline, Ct);
            run.IsCompleted.Should().BeFalse("the destination has not answered");
        }
        finally
        {
            answer.TrySetResult();
            await run;
        }
    }

    [Fact]
    public async Task A_group_that_is_not_durable_probes_both_sides_at_the_same_time_for_lost_modes()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var (srcAsked, dstAsked) = (Signal(), Signal());
        var (src, dst) = (Replicated(kit, RecordSide.Src), Replicated(kit));
        src.BeforeWait = (_, _) => MeetAsync(srcAsked, dstAsked);
        dst.BeforeWait = (_, _) => MeetAsync(dstAsked, srcAsked);
        var modes = kit.ModesOn(kit.RawDst);
        await using var pass = DurablePass(kit, dst, src, durable: false, modes: modes);

        await pass.RunAsync(kit.Group, state, await FenceAsync(kit), Ct);

        (await modes.ReadAsync(RecordSide.Src, Ct)).Should().Be(ReplicaMode.Confirmed);
        (await modes.ReadAsync(RecordSide.Dst, Ct)).Should().Be(ReplicaMode.Confirmed);

        static Task MeetAsync(TaskCompletionSource mine, TaskCompletionSource other)
        {
            mine.TrySetResult();
            return other.Task.WaitAsync(Deadline, Ct);
        }
    }

    [Fact]
    public async Task A_restore_that_fails_is_reported_once_with_its_error()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var fence = await FenceAsync(kit);
        var modes = new FaultingModes(kit.ModesOn(kit.RawDst))
        {
            BeforeSwap = side =>
            {
                if (side == RecordSide.Dst)
                {
                    throw new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM no access to the key");
                }
            },
        };
        List<KeyMoveAlert> alerts = [];
        await using var pass = DurablePass(kit, Replicated(kit), modes: modes, alert: alerts.Add);

        await pass.RunAsync(kit.Group, state, fence, Ct);
        await pass.RunAsync(kit.Group, (await kit.ReadStateAsync())!, fence, Ct);

        InstanceNodeTests.Alerts(alerts, "replica_unconfirmed").Should().ContainSingle()
            .Which.Detail.Should().Be("dst: the stored replica mode could not be checked or restored: RedisServerException");
    }

    [Fact]
    public async Task A_restore_that_fails_again_after_the_mode_was_found_is_reported_again()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var fence = await FenceAsync(kit);
        var fail = true;
        var stored = kit.ModesOn(kit.RawDst);
        var modes = new FaultingModes(stored)
        {
            BeforeSwap = side =>
            {
                if (fail && side == RecordSide.Dst)
                {
                    throw new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM no access to the key");
                }
            },
        };
        List<KeyMoveAlert> alerts = [];
        await using var pass = DurablePass(kit, Replicated(kit), modes: modes, alert: alerts.Add);
        async Task PassAsync() => await pass.RunAsync(kit.Group, (await kit.ReadStateAsync())!, fence, Ct);

        await pass.RunAsync(kit.Group, state, fence, Ct);
        fail = false;
        await PassAsync();
        await PassAsync();
        (await stored.ReadAsync(RecordSide.Dst, Ct)).Should().Be(ReplicaMode.Confirmed);

        await kit.RawDst.KeyDeleteAsync(kit.Placement.Names(RecordSide.Dst).ReplicaMode(TwoServerKit.App, "dst"));
        fail = true;
        await PassAsync();

        InstanceNodeTests.Alerts(alerts, "replica_unconfirmed").Should().HaveCount(2);
    }

    [Fact]
    public async Task A_lease_lost_after_the_reading_stores_no_mode()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var held = true;
        var stored = kit.ModesOn(kit.RawDst);
        var modes = new FaultingModes(stored) { BeforeRead = () => held = false };
        await using var pass = DurablePass(kit, Replicated(kit), modes: modes, holdsLease: () => held);

        await pass.RunAsync(kit.Group, state, await FenceAsync(kit), Ct);

        held.Should().BeFalse();
        (await stored.ReadAsync(RecordSide.Src, Ct)).Should().BeNull();
        (await stored.ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_restore_after_the_end_of_the_move_leaves_no_mode(bool scripts)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var stored = kit.ModesOn(kit.RawDst, scripts);

        // The move ends between the read of the missing mode and the swap.
        var modes = new FaultingModes(stored) { BeforeSwap = _ => kit.RawDst.HashSet(rk.DstClaimKey, "imd:" + kit.Group, $"idle|{InstanceRecoveryKit.Token}|{InstanceMoveClaim.Descriptor}|") };
        await using var pass = DurablePass(kit, Replicated(kit), modes: modes);

        await pass.RunAsync(kit.Group, state, await FenceAsync(kit), Ct);

        (await stored.ReadAsync(RecordSide.Src, Ct)).Should().BeNull();
        (await stored.ReadAsync(RecordSide.Dst, Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData(0, 1)]
    [InlineData(1, 0)]
    public async Task A_start_reading_of_another_server_is_not_reused(long before, long after)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var generations = new ScriptedGenerations(kit.Conns.Generations());
        var topology = Replicated(kit);
        var answer = before;
        topology.Wait = (_, _) => answer;
        await using var pass = DurablePass(kit, topology, generations: generations);

        var old = await ((IGenerationSource)generations).ReadAsync(RecordSide.Dst, Ct);
        var first = await pass.ReadStartAsync(kit.Group, RecordSide.Dst, old, Ct);
        (await pass.ReadStartAsync(kit.Group, RecordSide.Dst, old, Ct)).Should().BeSameAs(first, "the same server is not probed again");
        first!.Generation.Should().Be(old);
        first.WaitConfirmed.Should().Be(before > 0);

        generations.Change(RecordSide.Dst);
        answer = after;
        var current = await ((IGenerationSource)generations).ReadAsync(RecordSide.Dst, Ct);
        var second = await pass.ReadStartAsync(kit.Group, RecordSide.Dst, current, Ct);

        second!.Generation.Should().Be(current);
        second.WaitConfirmed.Should().Be(after > 0);
    }

    // A stage check or a gate asks for it, not the watch of the pass.
    [Theory]
    [InlineData(1, false)]
    [InlineData(0, true)]
    public async Task A_reading_that_a_replica_answered_ends_its_absence_whoever_asked_for_it(long answer, bool counting)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await MoveAsync(rk);
        var topology = Replicated(kit);
        topology.Wait = (_, _) => answer;
        var count = new ReplicaAbsenceCount(kit.Time, () => 0);
        await using var pass = DurablePass(kit, topology, durable: false, absence: new ReplicaAbsence(count, (_, _, _) => Task.FromResult(false)));
        count.Unanswered(count.Begin(), null);

        (await pass.ReadStartAsync(kit.Group, RecordSide.Dst, null, Ct))!.WaitConfirmed.Should().Be(!counting);

        count.Counting.Should().Be(counting);
    }

    [Fact]
    public async Task A_moving_group_takes_a_new_reading_also_after_the_clock_went_back()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var fence = await FenceAsync(kit);
        var topology = Replicated(kit);
        var answer = 1L;
        topology.Wait = (_, _) => answer;
        await using var pass = DurablePass(kit, topology, durable: false);
        await pass.RunAsync(kit.Group, state, fence, Ct);
        (await pass.ReadStartAsync(kit.Group, RecordSide.Dst, null, Ct))!.WaitConfirmed.Should().BeTrue();

        answer = 0;
        kit.Time.JumpWall(TimeSpan.FromSeconds(-1));

        (await pass.ReadStartAsync(kit.Group, RecordSide.Dst, null, Ct))!.WaitConfirmed.Should().BeFalse();
    }

    [Theory]
    [InlineData(0, 1)]
    [InlineData(1, 0)]
    public async Task A_restore_does_not_take_a_reading_of_another_server(long before, long after)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var state = await MoveAsync(rk);
        var fence = await FenceAsync(kit);
        var generations = new ScriptedGenerations(kit.Conns.Generations());
        var topology = Replicated(kit);
        var answer = before;
        topology.Wait = (_, _) => answer;
        var modes = kit.ModesOn(kit.RawDst);

        // Not durable, so the restore takes the kept reading of a start.
        await using var pass = DurablePass(kit, topology, durable: false, modes: modes, generations: generations);
        await pass.ReadStartAsync(kit.Group, RecordSide.Dst, await ((IGenerationSource)generations).ReadAsync(RecordSide.Dst, Ct), Ct);

        generations.Change(RecordSide.Dst);
        answer = after;
        await pass.RunAsync(kit.Group, state, fence, Ct);

        (await modes.ReadAsync(RecordSide.Dst, Ct)).Should().Be(after > 0 ? ReplicaMode.Confirmed : null);
    }

    // A side as one replicated primary with a healthy append-only file, whatever the real server is.
    internal static HookedTopology Replicated(TwoServerKit kit, RecordSide side = RecordSide.Dst)
    {
        var (mux, capabilities) = side == RecordSide.Src ? (kit.SrcMux, kit.SrcCapabilities) : (kit.DstMux, kit.DstCapabilities);
        return new(new MultiplexerTopology(mux, string.Empty, true, capabilities.Version))
        {
            Probe = _ => new MasterProbe(1, "noeviction"),
            Info = (_, text) => HealthyPersistence + text,
            Wait = (_, _) => 1,
        };
    }

    internal static InstanceMovePass DurablePass(
        TwoServerKit kit, HookedTopology dst, HookedTopology? src = null, bool durable = true, IReplicaModes? modes = null, Action<KeyMoveAlert>? alert = null, Action<InstanceDurabilityReading>? readingTaken = null, Func<bool>? holdsLease = null, IGenerationSource? generations = null, TimeProvider? time = null, ReplicaAbsence? absence = null) =>
        new(new InstanceMovePassParts(
            kit.Placement,
            kit.DstCapabilities.MoveScriptsOn(kit.Views.Destination, "dst"),
            generations ?? kit.Generations,
            new InstanceRollWatch(),
            Substitute.For<IAdmissionBaselines>(),
            side => side == RecordSide.Src ? src ?? Replicated(kit, side) : dst,
            _ => durable,
            _ => holdsLease?.Invoke() ?? true,
            _ => new InstanceMovePauseSettings(),
            time ?? kit.Time)
        {
            StartReadingLife = AdvertFresh / 2,
            ProbeOptions = ProbeOptions(),
            Modes = modes,
            Alert = alert,
            ReadingTaken = readingTaken,
            Absence = absence is null ? null : _ => absence,
        });

    internal static async Task<LeaseFence> FenceAsync(TwoServerKit kit)
    {
        var fence = new LeaseFence(kit.Placement.Lead(kit.Group).Key, MoveScripts.NewNonce());
        await kit.RawDst.StringSetAsync(fence.Key, fence.Token);
        return fence;
    }

    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    // A move started by its first transition carries a move id, which the pause stores its generations under.
    private static async Task<StateRecord> MoveAsync(InstanceRecoveryKit rk)
    {
        var moved = await rk.MoveToS1Async();
        await rk.Kit.RawDst.HashSetAsync(rk.Kit.StateKey, StateFields.MoveId, moved.Ep);
        return (await rk.Kit.ReadStateAsync())!;
    }

    private static InstanceMovePass Pass(TwoServerKit kit, IAdmissionBaselines baselines) =>
        new(new InstanceMovePassParts(
            kit.Placement,
            kit.DstCapabilities.MoveScriptsOn(kit.Views.Destination, "dst"),
            kit.Generations,
            new InstanceRollWatch(),
            baselines,
            _ => Substitute.For<IStateTopology>(),
            _ => false,
            _ => true,
            _ => new InstanceMovePauseSettings(),
            kit.Time)
        {
            ProbeOptions = ProbeOptions(),
        });

    private static InstanceDurabilityProbeOptions ProbeOptions() => TwoServerFixture.ReplicaProbeWait is { } wait ? new() { Wait = wait } : new();

    // One generation for every side, which every proof of a write matches.
    private sealed class OneGeneration(ServerGeneration generation) : IGenerationSource
    {
        public Task<ServerGeneration?> ReadAsync(RecordSide side, CancellationToken cancellationToken) => Task.FromResult<ServerGeneration?>(generation);

        public bool MatchesProof(RecordSide side, ServerGeneration expected, ConnectionProof proof) => true;
    }

    // The real reader, or while diverged one that names a server no connection of the probe reaches.
    private sealed class DivergingGenerations(IGenerationSource real) : IGenerationSource
    {
        public bool Diverged { get; set; }

        public async Task<ServerGeneration?> ReadAsync(RecordSide side, CancellationToken cancellationToken) =>
            await real.ReadAsync(side, cancellationToken) is { } generation && Diverged ? generation with { RunId = "another" } : await real.ReadAsync(side, cancellationToken);
    }

    private sealed class FaultingModes(IReplicaModes inner) : IReplicaModes
    {
        public Action? BeforeRead { get; init; }

        public Action<RecordSide>? BeforeSwap { get; init; }

        public Task<ReplicaMode?> ReadAsync(RecordSide side, CancellationToken cancellationToken)
        {
            BeforeRead?.Invoke();
            return inner.ReadAsync(side, cancellationToken);
        }

        public Task<bool> SwapAsync(RecordSide side, ReplicaMode mode, ReplicaMode? replaces, ReplicaModeClaim claim, CancellationToken cancellationToken)
        {
            BeforeSwap?.Invoke(side);
            return inner.SwapAsync(side, mode, replaces, claim, cancellationToken);
        }

        public Task<bool> ClearAsync(CancellationToken cancellationToken) => inner.ClearAsync(cancellationToken);
    }
}
