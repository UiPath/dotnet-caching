using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A node given the parts of an instance move runs on both instances: its upkeep reads the records of each, and its claim is the instance move's.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceNodeTests(TwoServerFixture fixture)
{
    // No other loop of the node waits this long, so a timer due in it is the lease loop's.
    internal static readonly TimeSpan LeaseRenew = TimeSpan.FromSeconds(11);

    private const string OtherLeader = "another-node";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static bool PlainPair => TwoServerFixture.Replicas == "0";

    [Fact]
    public async Task The_upkeep_of_an_instance_node_finds_the_records_missing_on_the_source_and_rebuilds_them()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        var alerts = new List<KeyMoveAlert>();
        var node = Node(kit, alerts);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await node.StepUpkeepAsync(kit.Group, Ct);

            alerts.Should().Contain(alert => alert.Code == "src_records_missing" && alert.Detail == kit.Group);
            (await kit.ReadStateAsync())!.Ep.Should().Be(moved.Ep + 1);
            (await kit.RecordAsync(RecordSide.Src)).Should().ContainKey("ep");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task An_instance_node_takes_the_instance_claim_on_both_instances_and_never_a_router_claim()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var node = Node(kit, []);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            var fence = node.FenceOf(kit.Group);
            var claim = node.Claim!;
            var token = await claim.AcquireTokenAsync(kit.Group, fence, Ct);

            (await claim.PendAsync(kit.Group, token!, InstanceMoveClaim.Descriptor, fence, Ct)).Should().Be(ClaimOutcome.Done);

            node.ClaimConnection.Should().BeNull();
            (await kit.RawSrc.HashGetAsync(kit.Placement.Claim(RecordSide.Src).Key, "im:" + kit.Group)).ToString().Should().StartWith("pend|" + token);
            (await kit.RawDst.HashGetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).ToString().Should().StartWith("pend|" + token);
            (await kit.RawDst.HashExistsAsync(kit.Placement.Claim(RecordSide.Dst).Key, "rt:" + kit.Group)).Should().BeFalse();
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_monitor_of_an_instance_node_holds_the_source_record_against_the_state()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, [new("ep", moved.Ep + 1), new("id", "newer")]);
        var replaced = false;
        var source = InterceptingProxy.Wrap(kit.Views.SourcePrefixed, (_, _) => replaced ? throw new ObjectDisposedException("the replaced connection") : InterceptingProxy.Proceed);
        var views = MoveViews.Create(() => source, () => kit.Views.Destination, kit.Views.SourcePrefix, kit.Views.Changes);
        var node = Node(kit, [], views);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            // The sample of the source follows a replaced view, as a reconnect replaces it.
            replaced = true;
            source = kit.Views.SourcePrefixed;

            await node.Monitor.StepAsync(kit.Group, Ct);

            // Another identity on the source at a later epoch than the state is a conflict only a sample of the source can see.
            node.Monitor.RulesFor(kit.Group).Should().Match<GroupRules>(rules => rules.Writes == WriteRule.FailClosed && rules.Alerts.Contains("identity_conflict"));
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_upkeep_of_an_instance_node_reads_the_source_through_the_view_of_each_pass()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        var replaced = false;
        var old = InterceptingProxy.Wrap(kit.Views.SourcePrefixed, (_, _) => replaced ? throw new ObjectDisposedException("the replaced connection") : InterceptingProxy.Proceed);
        var source = old;
        var views = MoveViews.Create(() => source, () => kit.Views.Destination, kit.Views.SourcePrefix, kit.Views.Changes);
        var alerts = new List<KeyMoveAlert>();
        var node = Node(kit, alerts, views);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            replaced = true;
            source = kit.Views.SourcePrefixed;

            await node.StepUpkeepAsync(kit.Group, Ct);

            alerts.Should().Contain(alert => alert.Code == "src_records_missing");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_state_recovery_of_an_instance_node_reasserts_a_flushed_destination_and_rewrites_the_mirror()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        await rk.FlushStateAsync();
        var node = Node(kit, []);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            var result = await node.Runtime!.Recovery.ReassertAsync(kit.Group, "confirm", null, null, null, Ct);

            result.Outcome.Should().Be(RecoveryOutcome.Done);
            (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Ep > moved.Ep && state.Claim == InstanceRecoveryKit.Token);
            (await rk.MirrorFieldAsync()).Should().Be($"open|{InstanceRecoveryKit.Token}|inst|");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Theory]
    [InlineData(nameof(ReplicaMode.Confirmed), nameof(TransitionOutcome.BarrierStuck))]
    [InlineData(nameof(ReplicaMode.Unconfirmed), nameof(TransitionOutcome.Completed))]
    public async Task A_stored_mode_decides_the_rule_of_a_node(string mode, string outcome)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var seeded = await kit.SeedAsync();
        var stored = Enum.Parse<ReplicaMode>(mode);
        await kit.PlantModeAsync(RecordSide.Src, stored);
        await kit.PlantModeAsync(RecordSide.Dst, stored);

        var node = Node(kit, []);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            kit.WaitAcknowledgments = (_, _) => 0;
            var target = TwoServerKit.Target(seeded);

            var result = await node.Sequence!.RunAsync(kit.Group, StateExpectation.Holding(seeded.Ep, seeded.Id, 1), target, await kit.ApproveAsync(seeded, target), Ct);

            result.Outcome.Should().Be(Enum.Parse<TransitionOutcome>(outcome));
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task An_instance_node_refuses_a_gated_start_with_no_approval()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var seeded = await kit.SeedAsync();
        var node = Node(kit, []);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            var target = TwoServerKit.Target(seeded) with { Claim = InstanceRecoveryKit.Token, Move = InstanceMoveClaim.Descriptor };

            var result = await node.Sequence!.RunAsync(kit.Group, StateExpectation.Holding(seeded.Ep, seeded.Id, 1), target, new SequenceOptions(), Ct);

            result.Detail.Should().Contain("requires gate approval");
            (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Ep == seeded.Ep && state.State == seeded.State);
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task An_instance_rebuild_changes_the_managed_set_in_preparing_and_refuses_it_after()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var moved = await rk.MoveToS1Async();
        var caches = StateRecord.EncodeCaches(["c2", "c1"]);

        var result = await rk.Upkeep.RebuildAsync(rk.Kit.Group, moved, caches, null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        (await rk.Kit.ReadStateAsync())!.Caches.Should().Be(StateRecord.EncodeCaches(["c1", "c2"]));
        var frozen = moved with { State = KeyMoveStates.Copying, NPop = 1 };
        var act = () => rk.Upkeep.RebuildAsync(rk.Kit.Group, frozen, StateRecord.EncodeCaches(["c3"]), null, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*frozen*");
    }

    [Fact]
    public async Task The_replica_wait_goes_on_the_connection_of_the_scripts_it_is_given()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var waits = kit.DstCapabilities with { Masters = [.. kit.DstCapabilities.Masters.Select(master => master with { Wait = true })] };
        var placement = new MovePlacement(kit.Views, TwoServerKit.App, kit.LibraryPrefix, kit.SrcCapabilities, waits, dstCluster: false);
        await using var effects = await ConnectionMultiplexer.ConnectAsync(kit.RawDst.Multiplexer.Configuration);
        var scripts = new MoveScripts(effects.GetDatabase(), true, waits.Version);
        var wait = placement.DurableWait(new InstanceDurableWaitOptions { Retries = 0, Timeout = TimeSpan.FromMilliseconds(1) }, kit.Time, _ => scripts, new ConnectionChanges(effects));
        var id = (long)await effects.GetServer(effects.GetEndPoints()[0]).ExecuteAsync("CLIENT", "ID");

        await wait.ConfirmAsync(RecordSide.Dst, "w:" + kit.Group, wait.Mark(RecordSide.Dst), Ct);

        var clients = (string)(await kit.RawDst.Multiplexer.GetServer(kit.RawDst.Multiplexer.GetEndPoints()[0]).ExecuteAsync("CLIENT", "LIST"))!;
        clients.Split('\n').Should().Contain(line => line.StartsWith($"id={id} ", StringComparison.Ordinal) && line.Contains(" cmd=wait", StringComparison.Ordinal));
    }

    [Fact]
    public async Task An_instance_node_keeps_the_destination_prefix_on_every_key_and_record()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture, new TwoServerKit.KitOptions(DstPrefixed: true));
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        var alerts = new List<KeyMoveAlert>();
        var versioned = new KeyMoveCache("c1", kit.Group, false, false, false, null, "l:c1:*", k => "l:c1:" + k, k => k, "n:c1:*", k => "n:c1:" + k, k => k) { Version = "v1" };
        var node = Node(kit, alerts, caches: [versioned]);
        using var connector = Connector(kit);
        await node.StartAsync(connector, kit.DstPrefix, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await node.StepUpkeepAsync(kit.Group, Ct);

            alerts.Should().Contain(alert => alert.Code == "src_records_missing");
            (await kit.ReadStateAsync())!.Ep.Should().Be(moved.Ep + 1, "the node writes the state under the destination prefix");
            await node.DataAccess!.Db.StringSetAsync(kit.LibraryPrefix + "data", "d");
            await node.StepVersionsAsync(kit.Group, Ct);
            var keys = new List<string>();
            await foreach (var key in kit.DstMux.GetServer(kit.DstMux.GetEndPoints()[0]).KeysAsync(pattern: "*" + kit.LibraryPrefix + "*"))
            {
                keys.Add(key.ToString());
            }

            keys.Should().Contain(kit.DstPrefix + kit.Placement.Names(RecordSide.Dst).Versions(kit.Group, "c1").ToString()).And.Contain(kit.DstPrefix + kit.LibraryPrefix + "data").And.Contain(kit.DstPrefix + kit.Placement.Lead(kit.Group).Key.ToString()).And.Contain(kit.DstPrefix + kit.Placement.Control(RecordSide.Dst, kit.Group)[0].Key.ToString());
            keys.Should().OnlyContain(key => key.StartsWith(kit.DstPrefix, StringComparison.Ordinal) && !key.StartsWith(kit.DstPrefix + kit.DstPrefix, StringComparison.Ordinal));
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_rolled_side_holds_the_move_at_once_and_the_step_reads_the_hold_back()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        var rolls = new InstanceRollWatch();
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, [], rolls: rolls, stepped: stepped);
        using var connector = Connector(kit);
        await StartLeaderAsync(kit, node, connector, stepped);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            await node.StepDriverAsync(kit.Group, Ct);
            rolls.Report(kit.Group, "k1", RecordSide.Src);

            var outcome = await node.StepDriverAsync(kit.Group, Ct);

            (await kit.ReadStateAsync())!.HoldAuto.Should().Be("failure:src:rolled");
            outcome!.Plan.AlertList.Should().Contain(alert => alert.Code == "held" && alert.Detail == "auto:failure:src:rolled", "the step decides on the state it read back after the hold");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_new_leader_counts_a_failover_since_the_admission_baseline()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        await rk.SeedBaselineAsync("src", new AdmissionBaseline(new ServerGeneration("gone", "gone"), "t1"));
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, [], stepped: stepped);
        using var connector = Connector(kit);
        await StartLeaderAsync(kit, node, connector, stepped);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await node.StepDriverAsync(kit.Group, Ct);

            (await kit.ReadStateAsync())!.HoldAuto.Should().Be("failure:src:generation");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_leader_lifts_its_own_hold_after_the_quiet_time_of_the_live_settings()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldAuto, "failure:src:rolled");
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, [], pause: new InstanceMovePauseSettings(ResumeSoak: TimeSpan.FromSeconds(5)), stepped: stepped);
        using var connector = Connector(kit);
        await StartLeaderAsync(kit, node, connector, stepped);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            await node.StepDriverAsync(kit.Group, Ct);
            (await kit.ReadStateAsync())!.HoldAuto.Should().Be("failure:src:rolled");
            kit.Time.Advance(TimeSpan.FromSeconds(6));

            await node.StepDriverAsync(kit.Group, Ct);

            (await kit.ReadStateAsync())!.HoldAuto.Should().BeEmpty();
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_durable_group_is_held_when_a_side_has_no_replica_to_confirm_its_writes()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        using var stepped = new SemaphoreSlim(0);
        // Every WAIT answers that no replica acknowledged, whatever the pair has.
        var node = Node(kit, [], durable: true, stepped: stepped, topology: side => new HookedTopology(Topology(kit, side)) { Probe = _ => new MasterProbe(0, "noeviction"), Wait = (_, _) => 0 });
        using var connector = Connector(kit);
        await StartLeaderAsync(kit, node, connector, stepped);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await node.StepDriverAsync(kit.Group, Ct);

            (await kit.ReadStateAsync())!.HoldAuto.Should().MatchRegex("^durable:(src|dst):wait$");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_leader_hands_its_durability_readings_to_the_node_that_runs_it()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        using var stepped = new SemaphoreSlim(0);
        System.Collections.Concurrent.ConcurrentQueue<InstanceDurabilityReading> readings = new();
        var node = Node(kit, [], durable: true, stepped: stepped, readingTaken: readings.Enqueue);
        using var connector = Connector(kit);
        await StartLeaderAsync(kit, node, connector, stepped);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await node.StepDriverAsync(kit.Group, Ct);

            readings.Select(reading => reading.Side).Should().Contain([RecordSide.Src, RecordSide.Dst]);
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_leader_stores_a_replica_mode_again_that_was_deleted_during_a_move()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, [], durable: true, replicated: true, stepped: stepped);
        using var connector = Connector(kit);
        await StartLeaderAsync(kit, node, connector, stepped);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            await kit.RawDst.KeyDeleteAsync(kit.Placement.Names(RecordSide.Dst).ReplicaMode(TwoServerKit.App, "dst"));

            await node.StepDriverAsync(kit.Group, Ct);

            (await kit.ModesOn(kit.RawDst).ReadAsync(RecordSide.Dst, Ct)).Should().Be(ReplicaMode.Confirmed);
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_new_leader_counts_a_destination_failover_whose_baseline_already_moved()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await MoveAsync(rk);
        using var connector = Connector(kit);
        using var stepped = new SemaphoreSlim(0);
        var first = Node(kit, [], stepped: stepped);
        await StartLeaderAsync(kit, first, connector, stepped);
        try
        {
            (await first.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            await first.StepDriverAsync(kit.Group, Ct);
            (await kit.ReadStateAsync())!.HoldAuto.Should().BeEmpty();
            await first.ReleaseLeaseAsync(kit.Group);
        }
        finally
        {
            await first.StopAsync();
        }

        kit.Generations.Change(RecordSide.Dst);
        var next = Node(kit, [], stepped: stepped);
        await StartLeaderAsync(kit, next, connector, stepped);
        try
        {
            (await next.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            await next.StepUpkeepAsync(kit.Group, Ct);
            var now = (await kit.Generations.ReadAsync(RecordSide.Dst, Ct))!.Value;
            (await rk.Baselines.ReadDstAsync(TwoServerKit.App, Ct))!.Generation.Should().Be(now, "the upkeep moved the baseline before the pause ran");

            await next.StepDriverAsync(kit.Group, Ct);

            (await kit.ReadStateAsync())!.HoldAuto.Should().Be("failure:dst:generation");
        }
        finally
        {
            await next.StopAsync();
        }
    }

    [Fact]
    public async Task A_leader_that_lost_its_lease_counts_the_quiet_time_of_its_own_hold_again()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await MoveAsync(rk);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldAuto, "failure:src:rolled");
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, [], pause: new InstanceMovePauseSettings(ResumeSoak: TimeSpan.FromSeconds(5)), stepped: stepped);
        using var connector = Connector(kit);
        await StartLeaderAsync(kit, node, connector, stepped);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            await node.StepDriverAsync(kit.Group, Ct);
            await node.ReleaseLeaseAsync(kit.Group);
            (await node.StepDriverAsync(kit.Group, Ct)).Should().BeNull();
            kit.Time.Advance(TimeSpan.FromSeconds(6));
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await node.StepDriverAsync(kit.Group, Ct);

            (await kit.ReadStateAsync())!.HoldAuto.Should().Be("failure:src:rolled", "the quiet time ran while another node could lead");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_rewire_keeps_the_quiet_time_the_leader_counted()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await MoveAsync(rk);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldAuto, "failure:src:rolled");
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, [], pause: new InstanceMovePauseSettings(ResumeSoak: TimeSpan.FromSeconds(5)), stepped: stepped);
        using var connector = Connector(kit);
        await StartLeaderAsync(kit, node, connector, stepped);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            await node.StepDriverAsync(kit.Group, Ct);
            kit.Time.Advance(TimeSpan.FromSeconds(3));
            await node.RewireNowAsync();
            await stepped.WaitAsync(Ct);
            kit.Time.Advance(TimeSpan.FromSeconds(3));

            await node.StepDriverAsync(kit.Group, Ct);

            (await kit.ReadStateAsync())!.HoldAuto.Should().BeEmpty();
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_leader_builds_the_sides_again_when_the_source_view_moves_to_another_connection()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        var first = await ConnectionMultiplexer.ConnectAsync(kit.SrcMux.Configuration);
        var source = first.GetDatabase().WithKeyPrefix(kit.Views.SourcePrefix);
        var views = MoveViews.Create(() => source, () => kit.Views.Destination, kit.Views.SourcePrefix, kit.Views.Changes);
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, [], views, stepped: stepped, gates: Gates(kit, Adverts(() => []), await SnapshotAsync(kit, Ct), TimeSpan.Zero));
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, Adverts(() => []), "s1", Ct);
        try
        {
            await stepped.WaitAsync(Ct);
            var input = PlannerKit.Input((await kit.ReadStateAsync())!, fresh: []) with { Group = kit.Group };
            await StartScansAsync(await node.GateInputs!.ForAsync(input, Ct));
            node.GateInputs.StartSpan(kit.Group)!.Value.Changed.Should().BeNull();

            // A reconnect moves the view to a new connection and closes the old one.
            source = kit.Views.SourcePrefixed;
            await first.DisposeAsync();
            var rebuiltAt = kit.Time.GetTimestamp();
            var gate = await node.GateInputs.ForAsync(input, Ct);

            await gate.Source.Invoking(side => side.ReadState(kit.Group, Ct)).Should().NotThrowAsync();
            await StartScansAsync(gate);
            node.GateInputs.StartSpan(kit.Group)!.Value.Changed.Should().Be(rebuiltAt, "rebuilt sides void the start round of the old ones");
        }
        finally
        {
            await node.StopAsync();
            await first.DisposeAsync();
        }

        async Task StartScansAsync(InstanceMoveGateInput gate)
        {
            foreach (var side in new[] { gate.Source, gate.Destination })
            {
                await BackgroundInventory.ReadSettledAsync(() => side.Inventory(null, new(false), Ct), side.InventoryFlight!);
            }
        }
    }

    [Fact]
    public async Task The_gate_input_of_a_leader_reads_the_source_states_through_the_view_of_each_read()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        var replaced = false;
        var source = InterceptingProxy.Wrap(kit.Views.SourcePrefixed, (_, _) => replaced ? throw new ObjectDisposedException("the replaced connection") : InterceptingProxy.Proceed);
        var views = MoveViews.Create(() => source, () => kit.Views.Destination, kit.Views.SourcePrefix, kit.Views.Changes);
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, [], views, stepped: stepped, gates: Gates(kit, Adverts(() => []), await SnapshotAsync(kit, Ct), TimeSpan.Zero));
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, Adverts(() => []), "s1", Ct);
        try
        {
            await stepped.WaitAsync(Ct);
            var gate = await node.GateInputs!.ForAsync(PlannerKit.Input((await kit.ReadStateAsync())!, fresh: []) with { Group = kit.Group }, Ct);

            // A reconnect replaces the view after the input was built.
            replaced = true;
            source = kit.Views.SourcePrefixed;

            await gate.Source.Invoking(side => side.ReadState(kit.Group, Ct)).Should().NotThrowAsync();
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_gate_input_of_a_leader_reads_each_instance_on_its_own_connections_and_rereads_the_acks()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        await kit.RawSrc.HashSetAsync(kit.Placement.Claim(RecordSide.Src).Key, "x:mark", "src");
        await kit.RawDst.HashSetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "x:mark", "dst");
        var probed = await SnapshotAsync(kit, Ct);
        IReadOnlyList<NodeAdvert> fleet = [];
        IReadOnlyList<NodeAdvert> sourceFleet = [PlannerKit.Advert("on-src", group: kit.Group)];
        var hashes = new KeyMoveCache("c1", kit.Group, false, false, false, null, "*", key => key, key => key, "*", key => key, key => key) { Kind = KeyMoveKind.Hash };
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, [], caches: [hashes], stepped: stepped, gates: Gates(kit, Adverts(() => sourceFleet), probed, TimeSpan.FromSeconds(3)));
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, Adverts(() => fleet), "s1", Ct);
        try
        {
            // After the loop's first step the stored state no longer moves under the row.
            await stepped.WaitAsync(Ct);
            var state = (await kit.ReadStateAsync())!;
            fleet = [PlannerKit.Advert("on-dst", acks: state, group: kit.Group)];
            var gate = await node.GateInputs!.ForAsync(PlannerKit.Input(state, fresh: fleet) with { Group = kit.Group }, Ct);

            (await gate.Source.ReadClaim(Ct)).Raw.Should().Contain(new KeyValuePair<string, string>("x:mark", "src"));
            (await gate.Destination.ReadClaim(Ct)).Raw.Should().Contain(new KeyValuePair<string, string>("x:mark", "dst"));
            (await gate.Source.ReadView!(kit.Group, Ct)).Adverts.Select(advert => advert.Node).Should().Equal("on-src");
            (await gate.Destination.ReadView!(kit.Group, Ct)).Adverts.Select(advert => advert.Node).Should().Equal("on-dst");
            (await gate.Source.ReadPreflight(Ct)).Primaries.Select(reading => Port(reading.Endpoint)).Should().NotBeEmpty().And.AllBeEquivalentTo(Port(kit.SrcMux.GetEndPoints()[0]));
            (await gate.Destination.ReadPreflight(Ct)).Primaries.Select(reading => Port(reading.Endpoint)).Should().NotBeEmpty().And.AllBeEquivalentTo(Port(kit.DstMux.GetEndPoints()[0]));
            gate.Source.CapabilityGeneration.Should().Be(probed.Generations!.Value.Src);
            gate.Destination.CapabilityGeneration.Should().Be(probed.Generations!.Value.Dst);
            gate.DestinationClockRegressionBound.Should().Be(TimeSpan.FromSeconds(3));
            gate.DestinationBarrierAllowsAdmin.Should().BeTrue();
            gate.PriorGroups.Should().Equal(kit.Group);
            gate.OtherGroups.Should().Equal("other");
            gate.Caches.Should().ContainSingle().Which.Should().Be(new InstanceMoveCacheRequirements("c1", Streams: true, MaxHashFields: InstancePromotionOptions.DefaultMaxHashFields));
            gate.PlainWritesDrained.Should().BeTrue();
            (await gate.ReadPlainWritesDrained!(Ct)).Should().BeTrue();

            fleet = [.. fleet, new NodeAdvert("joined", TimeSpan.Zero, [])];

            (await gate.ReadPlainWritesDrained(Ct)).Should().BeFalse("a node that joined after the start read has not acknowledged the state");

            fleet = [fleet[0]];
            await kit.RawDst.HashSetAsync(kit.StateKey, "id", "moved");

            (await gate.ReadPlainWritesDrained(Ct)).Should().BeFalse("the stored state is read again, and no node acknowledges the one that replaced it");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_acknowledgement_read_of_the_destination_adverts_counts_as_a_sample_of_its_view(bool readFails)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        var probed = await SnapshotAsync(kit, Ct);
        IReadOnlyList<NodeAdvert> fleet = [];
        var failing = false;
        using var stepped = new SemaphoreSlim(0);
        var driver = new StageDriverOptions { StepInterval = TimeSpan.FromHours(1), AdvertFresh = TimeSpan.FromMinutes(10), NodeListStableWindow = TimeSpan.Zero, AckStableWindow = TimeSpan.Zero };
        var node = Node(kit, [], stepped: stepped, driver: driver, gates: Gates(kit, Adverts(() => []), probed, TimeSpan.FromSeconds(3)));
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, Adverts(() => failing ? throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the node list is down") : fleet), "s1", Ct);
        try
        {
            await stepped.WaitAsync(Ct);
            var state = (await kit.ReadStateAsync())!;
            var steady = PlannerKit.Advert("on-dst", acks: state, group: kit.Group);
            fleet = [steady];
            var gate = await node.GateInputs!.ForAsync(PlannerKit.Input(state, fresh: fleet) with { Group = kit.Group }, Ct);
            _ = await gate.Destination.ReadView!(kit.Group, Ct);
            kit.Time.Advance(TimeSpan.FromSeconds(60));

            // A node joins while the acknowledgements are read, or the read fails, and the view is as before when the gate reads it next.
            if (readFails)
            {
                failing = true;
                await gate.ReadPlainWritesDrained!.Invoking(read => read(Ct)).Should().ThrowAsync<RedisConnectionException>();
                failing = false;
            }
            else
            {
                fleet = [steady, new NodeAdvert("joined", TimeSpan.Zero, [])];
                (await gate.ReadPlainWritesDrained!(Ct)).Should().BeFalse();
                fleet = [steady];
            }

            _ = await gate.Destination.ReadView(kit.Group, Ct);
            kit.Time.Advance(TimeSpan.FromSeconds(5));

            (await gate.Destination.ReadView(kit.Group, Ct)).StableFor.Should().Be(TimeSpan.FromSeconds(5), "the view started over when the acknowledgements were read and did not hold the node list that was there before");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_planner_of_an_instance_move_takes_the_stable_time_of_the_destination_from_the_side_tracker_that_the_passes_feed()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        var probed = await SnapshotAsync(kit, Ct);
        IReadOnlyList<NodeAdvert> fleet = [];
        var driver = new StageDriverOptions { StepInterval = TimeSpan.FromHours(1), AdvertFresh = TimeSpan.FromMinutes(10), NodeListStableWindow = TimeSpan.Zero, AckStableWindow = TimeSpan.FromMinutes(5) };
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, [], stepped: stepped, driver: driver, facts: new FakeGroupFacts { Instance = true, OnInstances = true }, clockSkew: TimeSpan.FromDays(1), gates: Gates(kit, Adverts(() => []), probed, TimeSpan.FromSeconds(3)));
        await node.StartAsync(Connector(kit), string.Empty, Adverts(() => fleet), "s1", Ct);
        try
        {
            await stepped.WaitAsync(Ct);
            await LeadingStepAsync(node, kit);
            var state = (await kit.ReadStateAsync())!;
            fleet = [PlannerKit.Advert("steady", ca: string.Join(',', state.CacheIds), acks: state, group: kit.Group)];
            await LeadingStepAsync(node, kit);

            // The same node list at the next pass, but its advert could have expired and renewed in the eleven minutes between two looks, which the side tracker takes for a view that started over.
            kit.Time.Advance(TimeSpan.FromMinutes(11));
            var outcome = await LeadingStepAsync(node, kit);

            outcome.Plan.AlertList.Should().Contain(alert => alert.Code == "stage_pending" && alert.Detail == "ack_stable", "the view started over at this pass, and the window is five minutes");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_close_recheck_feeds_the_destination_tracker_that_the_planner_of_the_next_step_reads()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        var probed = await SnapshotAsync(kit, Ct);
        IReadOnlyList<NodeAdvert> fleet = [];
        var driver = new StageDriverOptions { StepInterval = TimeSpan.FromHours(1), AdvertFresh = TimeSpan.FromMinutes(30), NodeListStableWindow = TimeSpan.Zero, AckStableWindow = TimeSpan.FromMinutes(5) };
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, [], stepped: stepped, driver: driver, facts: new FakeGroupFacts { Instance = true, OnInstances = true }, clockSkew: TimeSpan.FromDays(1), gates: Gates(kit, Adverts(() => []), probed, TimeSpan.FromSeconds(3)));
        await node.StartAsync(Connector(kit), string.Empty, Adverts(() => fleet), "s1", Ct);
        try
        {
            await stepped.WaitAsync(Ct);
            await LeadingStepAsync(node, kit);
            var state = (await kit.ReadStateAsync())!;
            var steady = PlannerKit.Advert("steady", ca: string.Join(',', state.CacheIds), acks: state, group: kit.Group);
            fleet = [steady];
            await LeadingStepAsync(node, kit);
            kit.Time.Advance(TimeSpan.FromMinutes(3));

            // A node joins while the close rechecks the views and leaves again before the next step, which sees the list it saw before the recheck.
            fleet = [steady, steady with { Node = "visitor" }];
            _ = await node.RecheckCloseAsync(kit.Group, state.CacheIds, Ct);
            fleet = [steady];
            kit.Time.Advance(TimeSpan.FromMinutes(3));
            var outcome = await LeadingStepAsync(node, kit);

            outcome.Plan.AlertList.Should().Contain(alert => alert.Code == "stage_pending" && alert.Detail == "ack_stable", "the visitor restarted the view, so it has been stable for no time at this step, and the window is five minutes");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_close_recheck_refuses_once_a_node_registers_a_cache_the_move_did_not_copy()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        var probed = await SnapshotAsync(kit, Ct);
        IReadOnlyList<NodeAdvert> fleet = [];
        var driver = new StageDriverOptions { StepInterval = TimeSpan.FromHours(1), AdvertFresh = TimeSpan.FromMinutes(30), NodeListStableWindow = TimeSpan.Zero };
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, [], stepped: stepped, driver: driver, facts: new FakeGroupFacts { Instance = true, OnInstances = true }, clockSkew: TimeSpan.FromDays(1), gates: Gates(kit, Adverts(() => []), probed, TimeSpan.FromSeconds(3)));
        await node.StartAsync(Connector(kit), string.Empty, Adverts(() => fleet), "s1", Ct);
        try
        {
            await stepped.WaitAsync(Ct);
            var state = (await kit.ReadStateAsync())!;
            fleet = [PlannerKit.Advert("node", fl: 5, ca: string.Join(',', state.CacheIds), acks: state, group: kit.Group)];
            (await node.RecheckCloseAsync(kit.Group, state.CacheIds, Ct)).Should().BeNull();

            fleet = [PlannerKit.Advert("node", fl: 5, ca: string.Join(',', state.CacheIds.Append("zz")), acks: state, group: kit.Group)];
            (await node.RecheckCloseAsync(kit.Group, state.CacheIds, Ct))!.Outcome.Should().Be(TransitionOutcome.StateChanged);
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_leader_probes_the_capabilities_again_after_a_primary_change_and_the_gate_reads_them_with_the_new_generation()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var reprobes = 0;
        using var stepped = new SemaphoreSlim(0);
        var gates = Gates(kit, Adverts(() => []), await SnapshotAsync(kit, Ct), TimeSpan.Zero) with
        {
            Reprobe = ct =>
            {
                reprobes++;
                return SnapshotAsync(kit, ct);
            },
        };
        var node = Node(kit, [], stepped: stepped, gates: gates);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, Adverts(() => []), "s1", Ct);
        try
        {
            await stepped.WaitAsync(Ct);
            var input = PlannerKit.Input((await kit.ReadStateAsync())!) with { Group = kit.Group };
            var before = await node.GateInputs!.ForAsync(input, Ct);

            kit.Generations.Change(RecordSide.Dst);
            var after = await node.GateInputs.ForAsync(input, Ct);
            var again = await node.GateInputs.ForAsync(input, Ct);

            reprobes.Should().Be(1, "the generation changed once");
            after.Destination.CapabilityGeneration.Should().Be(await kit.Generations.ReadAsync(RecordSide.Dst, Ct)).And.NotBe(before.Destination.CapabilityGeneration);
            after.Source.CapabilityGeneration.Should().Be(before.Source.CapabilityGeneration);
            again.Destination.CapabilityGeneration.Should().Be(after.Destination.CapabilityGeneration);
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_probe_that_got_no_answer_after_a_primary_change_leaves_the_gate_without_evidence_and_the_next_pass_asks_again()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var reprobes = 0;
        using var stepped = new SemaphoreSlim(0);
        var gates = Gates(kit, Adverts(() => []), await SnapshotAsync(kit, Ct), TimeSpan.Zero) with
        {
            Reprobe = ct => ++reprobes == 1
                ? Task.FromException<CapabilitySnapshot>(new RedisTimeoutException(CommandFlags.None, "lost reply", CommandStatus.Sent))
                : SnapshotAsync(kit, ct),
        };
        var node = Node(kit, [], stepped: stepped, gates: gates);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, Adverts(() => []), "s1", Ct);
        try
        {
            await stepped.WaitAsync(Ct);
            var input = PlannerKit.Input((await kit.ReadStateAsync())!) with { Group = kit.Group };
            kit.Generations.Change(RecordSide.Dst);
            var changed = await kit.Generations.ReadAsync(RecordSide.Dst, Ct);

            var unanswered = await node.GateInputs!.ForAsync(input, Ct);
            var answered = await node.GateInputs.ForAsync(input, Ct);

            unanswered.Destination.CapabilityGeneration.Should().NotBe(changed, "every gate refuses capabilities of another generation");
            unanswered.Destination.Capabilities!.Scripts.Should().BeTrue("no answer is not a refusal");
            answered.Destination.CapabilityGeneration.Should().Be(changed);
            reprobes.Should().Be(2);
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task An_instance_leader_runs_the_start_gate_before_the_claim_and_takes_none_while_it_refuses()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var seeded = (await kit.ReadStateAsync())!;
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.DryRun, new DryRunStamp(kit.Time.GetUtcNow(), 1_000, "ok", seeded.Id).Encode());
        var state = (await kit.ReadStateAsync())!;
        IReadOnlyList<NodeAdvert> fleet = [PlannerKit.Advert("n1", fl: 5, ca: "c1", acks: state, scope: "s1", group: kit.Group), PlannerKit.Advert("n2", fl: 5, ca: "c1", acks: state, scope: "s1", group: kit.Group)];
        var alerts = new List<KeyMoveAlert>();
        var probed = await SnapshotAsync(kit, Ct);
        var driver = new StageDriverOptions { StepInterval = TimeSpan.FromHours(1), NodeListStableWindow = TimeSpan.Zero, AckStableWindow = TimeSpan.Zero };
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, alerts, gates: Gates(kit, Adverts(() => fleet), probed, TimeSpan.FromSeconds(3)), facts: new FakeGroupFacts { Claims = true, Instance = true }, stepped: stepped, driver: driver, clockSkew: Timeout.InfiniteTimeSpan);
        using var connector = Connector(kit);

        // The planner's start reads the destination's primaries for the standard inventory.
        connector.GetPrimaries().Returns(kit.DstMux.GetServers().Where(server => !server.IsReplica));
        await StartWithoutLeaseAsync(kit, node, connector, Adverts(() => fleet), stepped);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await node.StepSettledAsync(kit.Group, Ct);

            alerts.Where(alert => alert.Code == "instance_gate_refused").Select(alert => alert.Detail).Should().NotBeEmpty()
                .And.OnlyContain(detail => detail == "instance.prior_move:closed_swept_claims_required", "the node's driver runs its own gates");
            (await kit.RawSrc.HashGetAllAsync(kit.Placement.Claim(RecordSide.Src).Key)).Should().BeEmpty("the gate refused before the pend");
            (await kit.RawDst.HashGetAllAsync(kit.Placement.Claim(RecordSide.Dst).Key)).Should().BeEmpty();
            (await kit.ReadStateAsync())!.State.Should().Be("S0");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Theory]
    [InlineData("stale", true)]
    [InlineData("followed", false)]
    [InlineData("failed_over", true)]
    public async Task An_instance_leader_holds_a_stale_standard_count_only_while_start_scans_begun_after_it_carry_the_round(string scans, bool countedAgain)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var seeded = (await kit.ReadStateAsync())!;
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.DryRun, new DryRunStamp(kit.Time.GetUtcNow(), 1_000, "ok", seeded.Id).Encode());
        var state = (await kit.ReadStateAsync())!;
        IReadOnlyList<NodeAdvert> fleet = [PlannerKit.Advert("n1", fl: 5, ca: "c1", acks: state, scope: "s1", group: kit.Group), PlannerKit.Advert("n2", fl: 5, ca: "c1", acks: state, scope: "s1", group: kit.Group)];
        var alerts = new List<KeyMoveAlert>();
        var probed = await SnapshotAsync(kit, Ct);
        var driver = new StageDriverOptions { StepInterval = TimeSpan.FromHours(1), NodeListStableWindow = TimeSpan.Zero, AckStableWindow = TimeSpan.Zero };
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, alerts, gates: Gates(kit, Adverts(() => fleet), probed, TimeSpan.FromSeconds(3)), facts: new FakeGroupFacts { Claims = true, Instance = true }, stepped: stepped, driver: driver, clockSkew: Timeout.InfiniteTimeSpan);
        using var connector = Connector(kit);
        connector.GetPrimaries().Returns(kit.DstMux.GetServers().Where(server => !server.IsReplica));
        await StartWithoutLeaseAsync(kit, node, connector, Adverts(() => fleet), stepped);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            await node.StepSettledAsync(kit.Group, Ct);
            alerts.Should().Contain(alert => alert.Code == "instance_gate_refused", "the refused start keeps the group in Off with its scans read");
            node.InventoryUnread(kit.Group).Should().BeFalse();

            var gate = await node.GateInputs!.ForAsync(PlannerKit.Input(state, fresh: fleet) with { Group = kit.Group }, Ct);
            if (scans == "stale")
            {
                kit.Time.Advance(InventoryMoverStatus.ReuseFor * 2);
            }
            else
            {
                // The count ended at 0 s; the start scans run again at 20 s, and the step at 40 s finds the count a window old.
                kit.Time.Advance(TimeSpan.FromSeconds(20));
                await ScanAsync(gate.Source, new(Refresh: true, Fence: "again"));
                await ScanAsync(gate.Destination, new(Refresh: true, Fence: "again"));
                kit.Time.Advance(TimeSpan.FromSeconds(20));
                if (scans == "failed_over")
                {
                    kit.Generations.Change(RecordSide.Src);
                    await ScanAsync(gate.Source, new(false));
                }
            }

            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            await node.StepDriverAsync(kit.Group, Ct);

            node.InventoryUnread(kit.Group).Should().Be(countedAgain, "a stale count is held only while start scans begun within the window of its end run or are fresh, with no generation change since it began");
        }
        finally
        {
            await node.StopAsync();
        }

        async Task ScanAsync(InstanceMoveGateSide side, GateInventoryRead request)
        {
            await BackgroundInventory.ReadSettledAsync(() => side.Inventory(null, request, Ct), side.InventoryFlight!);
            await node.InventoryFlights(kit.Group);
        }
    }

    [Fact]
    public async Task An_instance_leader_with_no_dry_run_runs_its_own_over_the_source_and_then_starts()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var alerts = new List<KeyMoveAlert>();
        using var stepped = new SemaphoreSlim(0);
        var (node, connector) = await StartReadyAsync(kit, alerts, stepped, movers: true);
        using var _ = connector;
        try
        {
            var seeded = (await kit.ReadStateAsync())!;
            var stamp = DryRunStamp.TryParse((await kit.RawDst.HashGetAsync(kit.StateKey, StateFields.DryRun)).ToString());
            await node.StepSettledAsync(kit.Group, Ct);

            stamp.Should().NotBeNull("the leader ran the dry run itself, with no router dry run wired");
            stamp!.LeaderStateId.Should().Be(seeded.Id);
            stamp.Summary.Should().BeEmpty("the source holds no key of the group");
            alerts.Should().NotContain(alert => alert.Code == "instance_gate_refused", "the stored report is the group's own record, not a key on the destination");
            (await kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Preparing, "the stamp let the next step pass the start and X1");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Theory]
    [InlineData("fresh", null)]
    [InlineData("own", null)]
    [InlineData("never-knew", null)]
    [InlineData("below-clock", null)]
    [InlineData("stale", "stale:n2")]
    [InlineData("changing", "view_changed")]
    [InlineData("silent", "no_identity:n3")]
    [InlineData("no-identity", "no_epoch")]
    [InlineData("empty", "no_fresh_advert")]
    [InlineData("unreadable", "node_list_unreadable")]
    public async Task A_force_init_takes_its_epoch_floor_from_a_stable_fresh_node_list_and_its_own_epoch_and_refuses_without_one(string fleetKind, string? reason)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        // Epochs far above the server clock, so the floor and not the clock sets the new epoch.
        const long big = 1L << 61;
        var window = TimeSpan.FromSeconds(5);
        var driver = new StageDriverOptions { StepInterval = TimeSpan.FromHours(1), NodeListStableWindow = window };
        NodeAdvert Acting(string node, long ep, TimeSpan age) => new(node, age, [NodeAdvert.Identity(kit.Group, new AckedIdentity(ep, "id" + ep, KeyMoveStates.Copying, "fwd"))]);
        var reads = 0;
        IReadOnlyList<NodeAdvert> Fleet()
        {
            reads++;
            return fleetKind switch
            {
                "fresh" => [Acting("n1", big + 7, TimeSpan.Zero), Acting("n2", big + 9, driver.AdvertFresh)],
                "own" => [Acting("n1", 5, TimeSpan.Zero)],
                "below-clock" => [Acting("n1", 7, TimeSpan.Zero)],
                "stale" => [Acting("n1", big + 7, TimeSpan.Zero), Acting("n2", big + 9, driver.AdvertFresh + TimeSpan.FromSeconds(1))],
                "changing" => reads == 1 ? [Acting("n1", big + 7, TimeSpan.Zero)] : [Acting("n1", big + 7, TimeSpan.Zero), Acting("n2", big + 9, TimeSpan.Zero)],
                "silent" => [Acting("n1", big + 7, TimeSpan.Zero), new NodeAdvert("n3", TimeSpan.Zero, [$"kmg={kit.Group}", NodeAdvert.Identity(kit.Group, null), NodeAdvert.Snapshot(TimeSpan.Zero)])],
                "never-knew" => [new NodeAdvert("n1", TimeSpan.Zero, [$"kmg={kit.Group}", NodeAdvert.NoState(kit.Group), NodeAdvert.Snapshot(TimeSpan.Zero)])],
                "no-identity" => [new NodeAdvert("n1", TimeSpan.Zero, [NodeAdvert.Identity(kit.Group, null)])],
                "unreadable" => throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the node list is down"),
                _ => [],
            };
        }

        var alerts = new List<KeyMoveAlert>();
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, alerts, stepped: stepped, driver: driver);
        using var connector = Connector(kit);
        var seeded = fleetKind == "own" ? await kit.SeedAsync() : null;
        if (seeded is not null)
        {
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.Ep, big + 50);
        }

        await StartWithoutLeaseAsync(kit, node, connector, Adverts(Fleet), stepped);
        try
        {
            if (seeded is not null)
            {
                await node.Monitor.StepAsync(kit.Group, Ct);
                await kit.RawDst.KeyDeleteAsync([kit.StateKey, kit.DstRecord]);
                await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
            }

            reads = 0;
            var first = await ForceAsync();
            first.Code.Should().Be(MoveScripts.StateNotInitial, "this node starts the stability window on its first send");
            kit.Time.Advance(window);
            var result = await ForceAsync();

            var state = await kit.ReadStateAsync();
            var refusals = Alerts(alerts, InstanceTransitionSequence.ForceInitRefusedAlert);
            if (reason is null)
            {
                result.Code.Should().Be(MoveScripts.StateCreated);
                if (fleetKind is "never-knew" or "below-clock")
                {
                    state!.Ep.Should().BeInRange(1L << 40, big, "the epoch is the server clock's in microseconds when no epoch above it is known");
                }
                else
                {
                    state!.Ep.Should().Be(seeded is null ? big + 10 : big + 51, "the new epoch is above the highest one the node list acknowledges or this node acts on");
                }

                state!.Field(StateFields.ForceInitOperator).Should().Be("on-call");
                refusals.Should().ContainSingle().Which.Detail.Should().MatchRegex(@"^view_changed:stable=\d+s/5s$");
                Alerts(alerts, ApprovalKinds.ForceInit).Should().ContainSingle("the force init is reported once its state is written");
            }
            else
            {
                result.Code.Should().Be(MoveScripts.StateNotInitial);
                state.Should().BeNull("no floor is proved, so nothing is written");
                refusals[^1].Detail.Should().MatchRegex(reason == "view_changed" ? @"^view_changed:stable=\d+s/5s$" : "^" + System.Text.RegularExpressions.Regex.Escape(reason) + "$");
                Alerts(alerts, ApprovalKinds.ForceInit).Should().BeEmpty();
            }
        }
        finally
        {
            await node.StopAsync();
        }

        Task<InitResult> ForceAsync() => node.Runtime!.Commands.ForceInitializeAsync(kit.Group, ["c1"], ApprovalKinds.ForceInitConfirmation, "on-call", "the backup was lost", Ct);
    }

    [Theory]
    [InlineData("sampled", null)]
    [InlineData("blip", "view_changed")]
    [InlineData("read-error", "view_changed")]
    [InlineData("stateful", "view_changed")]
    public async Task A_force_init_window_follows_the_node_list_the_lease_loop_samples_between_sends(string kind, string? reason)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        const long big = 1L << 61;
        var driver = new StageDriverOptions { StepInterval = TimeSpan.FromHours(1), NodeListStableWindow = TimeSpan.FromSeconds(5) };
        NodeAdvert Acting(string node, long ep) => new(node, TimeSpan.Zero, [NodeAdvert.Identity(kit.Group, new AckedIdentity(ep, "id" + ep, KeyMoveStates.Copying, "fwd"))]);
        var blip = false;
        var failing = false;
        IReadOnlyList<NodeAdvert> Fleet() => failing
            ? throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the node list is down")
            : blip ? [Acting("n1", big + 7), Acting("n3", big + 7)] : [Acting("n1", big + 7)];
        var alerts = new List<KeyMoveAlert>();
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, alerts, stepped: stepped, driver: driver);
        using var connector = Connector(kit);
        await StartWithoutLeaseAsync(kit, node, connector, Adverts(Fleet), stepped);
        try
        {
            if (kind == "blip")
            {
                (await ForceAsync()).Code.Should().Be(MoveScripts.StateNotInitial);
                blip = true;
            }

            // A state seen during the window, then lost, starts the window over.
            var state = kind == "stateful" ? await kit.SeedAsync() : null;
            if (state is not null)
            {
                await node.Monitor.StepAsync(kit.Group, Ct);
            }

            failing = kind == "read-error";

            // The lease loop's next pass samples the node list between the sends.
            kit.Time.Advance(LeaseRenew);
            await LeaseLoopWaitsAsync(kit.Time);
            blip = false;
            failing = false;
            if (state is not null)
            {
                await kit.RawDst.KeyDeleteAsync([kit.StateKey, kit.DstRecord]);
                await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
                await node.Monitor.StepAsync(kit.Group, Ct);
            }

            var result = await ForceAsync();

            if (reason is null)
            {
                result.Code.Should().Be(MoveScripts.StateCreated, "the lease loop watched the node list for the whole window");
                (await kit.ReadStateAsync())!.Ep.Should().Be(big + 8);
            }
            else
            {
                result.Code.Should().Be(MoveScripts.StateNotInitial, "a node joined and left between the sends");
                Alerts(alerts, InstanceTransitionSequence.ForceInitRefusedAlert)[^1].Detail.Should().MatchRegex(reason == "view_changed" ? @"^view_changed:stable=\d+s/5s$" : "^" + System.Text.RegularExpressions.Regex.Escape(reason) + "$");
            }
        }
        finally
        {
            await node.StopAsync();
        }

        Task<InitResult> ForceAsync() => node.Runtime!.Commands.ForceInitializeAsync(kit.Group, ["c1"], ApprovalKinds.ForceInitConfirmation, "on-call", "the backup was lost", Ct);
    }

    [Fact]
    public async Task A_force_init_without_a_node_list_is_refused_and_names_the_reason()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var alerts = new List<KeyMoveAlert>();
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, alerts, stepped: stepped);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, "s1", Ct);
        try
        {
            var result = await node.Runtime!.Commands.ForceInitializeAsync(kit.Group, ["c1"], ApprovalKinds.ForceInitConfirmation, "on-call", "the backup was lost", Ct);

            result.Code.Should().Be(MoveScripts.StateNotInitial);
            (await kit.ReadStateAsync()).Should().BeNull();
            Alerts(alerts, InstanceTransitionSequence.ForceInitRefusedAlert).Should().ContainSingle().Which.Detail.Should().Be("no_node_list");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task An_instance_leader_after_a_closed_router_move_passes_the_start_and_X1_takes_its_claim()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var alerts = new List<KeyMoveAlert>();
        using var stepped = new SemaphoreSlim(0);
        var (node, connector) = await StartReadyAsync(kit, alerts, stepped);
        using var _ = connector;
        try
        {
            alerts.Should().NotContain(alert => alert.Code == "instance_gate_refused");
            var state = (await kit.ReadStateAsync())!;
            state.State.Should().Be(KeyMoveStates.Preparing, "the start check and the bound X1 gate both passed");
            (await ClaimOf(kit, RecordSide.Src)).Should().Be($"open|{state.Claim}|inst|");
            (await ClaimOf(kit, RecordSide.Dst)).Should().Be($"open|{state.Claim}|inst|");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_instance_leader_reports_the_foreign_gauges_only_when_foreign_keys_are_accepted(bool accept)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        KeyMoveTelemetry.ForgetLeader(kit.Group);
        using var reader = new ProgressReader("group", kit.Group);
        using var stepped = new SemaphoreSlim(0);
        var settings = new InstanceMoveGateSettings { AcceptForeignKeys = accept, MaxForeignKeys = accept ? 5 : null };

        var (node, connector) = await StartReadyAsync(kit, [], stepped, settings: settings);
        using var _ = connector;
        try
        {
            var observed = reader.Observe();
            var foreignKeys = observed.Where(m => m.Name == KeyMoveTelemetry.LeftoverKeysInstrument && m.Tags["kind"] == "foreign").Select(m => m.Value);
            var foreignCaps = observed.Where(m => m.Name == KeyMoveTelemetry.LeftoverCapInstrument && m.Tags["kind"] == "foreign").Select(m => m.Value);
            observed.Should().Contain(m => m.Name == KeyMoveTelemetry.LeftoverKeysInstrument && m.Tags["kind"] == "unclaimed", "the start gate read the source");
            foreignKeys.Should().Equal(accept ? [0d] : []);
            foreignCaps.Should().Equal(accept ? [5d] : []);
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task An_instance_leader_whose_gate_refuses_after_the_pend_drops_that_pend_on_both_instances()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var alerts = new List<KeyMoveAlert>();

        using var stepped = new SemaphoreSlim(0);

        // The destination's eviction policy turns unsafe once the pend is on the source, so only the bound start gate refuses.
        var (node, connector) = await StartReadyAsync(kit, alerts, stepped, topology: side => UnsafeWhen(Topology(kit, side), () => side == RecordSide.Dst && kit.RawSrc.HashExists(kit.Placement.Claim(RecordSide.Src).Key, "im:" + kit.Group)));
        using var _ = connector;
        try
        {
            alerts.Where(alert => alert.Code == "instance_gate_refused").Select(alert => alert.Detail).Should().ContainSingle()
                .Which.Should().Contain("eviction_policy");
            (await ClaimOf(kit, RecordSide.Src)).Should().BeNull("the refused start dropped its own pend");
            (await ClaimOf(kit, RecordSide.Dst)).Should().BeNull();
            (await kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Off);
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_durable_group_whose_start_was_refused_starts_once_the_cause_is_gone()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var alerts = new List<KeyMoveAlert>();
        using var stepped = new SemaphoreSlim(0);
        var evicting = true;
        var (node, connector) = await StartReadyAsync(kit, alerts, stepped, durable: true, topology: side =>
            UnsafeWhen(PlainPair ? Replicated(Topology(kit, side)) : Topology(kit, side), () => side == RecordSide.Dst && evicting));
        using var _ = connector;
        try
        {
            Alerts(alerts, "instance_gate_refused").Should().ContainSingle().Which.Detail.Should().Contain("eviction_policy");
            (await kit.RawDst.KeyExistsAsync(kit.Placement.Names(RecordSide.Dst).DurabilityProbe(kit.Group, 0))).Should().BeTrue("the refused start probed the destination");

            evicting = false;
            kit.Time.Advance(InventoryMoverStatus.ReuseFor + TimeSpan.FromSeconds(1));
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            await node.StepSettledAsync(kit.Group, Ct);

            (await kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Preparing, string.Join("; ", Alerts(alerts, "instance_gate_refused").Select(alert => alert.Detail)));
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_node_of_an_earlier_build_holds_the_step_out_of_preparing_and_only_alerts_later()
    {
        const string refused = "unsupported_cache_fleet:c1";
        const string alert = "older_node_refuses_writes";
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var alerts = new List<KeyMoveAlert>();
        using var stepped = new SemaphoreSlim(0);
        List<NodeAdvert> fleet = [];
        // A durable hash with an origin: its writes on an earlier build skip the wait, so it holds the step and is not told of as refused.
        var (node, connector) = await StartReadyAsync(kit, alerts, stepped, advertised: fleet, refill: true, durableHash: true);
        using var _ = connector;
        try
        {
            (await kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Preparing);

            await StepUntilAsync(true, () => Alerts(alerts, "instance_gate_refused").Any(a => a.Detail.Contains(refused, StringComparison.Ordinal) && a.Detail.Contains("unsupported_cache_fleet:h1", StringComparison.Ordinal)));
            Alerts(alerts, "instance_gate_refused").Should().Contain(a => a.Detail.Contains("unsupported_cache_fleet:h1", StringComparison.Ordinal));
            (await kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Preparing);
            Alerts(alerts, alert).Should().BeEmpty("the gate tells of it while the group prepares");

            await StepUntilAsync(false, () => State() == KeyMoveStates.Switching);
            State().Should().Be(KeyMoveStates.Switching);

            await StepUntilAsync(true, () => State() == KeyMoveStates.Copying);
            State().Should().Be(KeyMoveStates.Copying, "a node that joined while the writes are closed does not hold them closed");
            Alerts(alerts, alert).Should().NotBeEmpty("that step was taken after the alert, with the earlier node still there");
            await StepUntilAsync(true, () => Alerts(alerts, alert).Count > 1);
            Alerts(alerts, alert).Should().HaveCountGreaterThan(1).And.OnlyContain(a => a.Detail == refused);

            var told = Alerts(alerts, alert).Count;
            var steps = 0;
            await StepUntilAsync(true, () => steps++ == 3, age: TimeSpan.FromDays(1));
            Alerts(alerts, alert).Should().HaveCount(told, "a node that left is not told of");
        }
        finally
        {
            await node.StopAsync();
        }

        string State() => kit.RawDst.HashGet(kit.StateKey, StateFields.State).ToString();

        // Each step moves the clock past the alert's rate limit, and every node acknowledges the state the leader holds.
        async Task StepUntilAsync(bool earlier, Func<bool> done, TimeSpan age = default)
        {
            for (var step = 0; step < 12 && !done(); step++)
            {
                var state = (await kit.ReadStateAsync())!;
                var members = Acknowledging(kit, state, "c1,h1").Select(advert => advert with
                {
                    Tokens = [.. advert.Tokens, InstanceMoveRegistrationEvidence.ReadsBoth(kit.Group, state), InstanceMoveRegistrationEvidence.ReceivingGroupsReady(kit.Group, state)],
                }).ToArray();
                fleet.Clear();
                fleet.AddRange(members);
                if (earlier)
                {
                    fleet.Add(PlannerKit.Earlier(members[0] with { Node = "earlier", Age = age }));
                }

                await node.InventoryFlights(kit.Group);
                kit.Time.Advance(TimeSpan.FromSeconds(61));
                (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
                await node.StepSettledAsync(kit.Group, Ct);
            }
        }
    }

    [Fact]
    public async Task The_copy_gate_of_a_durable_group_does_not_count_the_probe_key_its_passes_write()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var alerts = new List<KeyMoveAlert>();
        using var stepped = new SemaphoreSlim(0);
        List<NodeAdvert> fleet = [];
        var (node, connector) = await StartReadyAsync(kit, alerts, stepped, durable: true, advertised: fleet);
        using var _ = connector;
        try
        {
            (await kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Preparing);
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            await node.StepSettledAsync(kit.Group, Ct);
            (await kit.RawDst.KeyExistsAsync(kit.Placement.Names(RecordSide.Dst).DurabilityProbe(kit.Group, 0))).Should().BeTrue();
            var state = (await kit.ReadStateAsync())!;
            fleet.Clear();
            fleet.AddRange(Acknowledging(kit, state));
            var gate = await node.GateInputs!.ForAsync(PlannerKit.Input(state, fresh: fleet) with { Group = kit.Group }, Ct);

            var options = new StageDriverOptions();
            var decision = await InstanceMoveGates.BeforeCopyAsync(gate, options, Ct, TwoServerKit.Target(state, "S2"));
            for (var reads = 0; reads < 8 && decision.Failures.Any(NotYetRead); reads++)
            {
                // The scans end, and the views stand for the stability window, read often enough to stay continuous.
                await node.InventoryFlights(kit.Group);
                kit.Time.Advance(options.AdvertFresh / 2);
                decision = await InstanceMoveGates.BeforeCopyAsync(gate, options, Ct, TwoServerKit.Target(state, "S2"));
            }

            decision.Failures.Should().NotContain(failure => NotYetRead(failure), "the gate has to get as far as both inventories");
            decision.Failures.Should().NotContain(failure => failure.Gate == "instance.destination_empty");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task An_in_place_group_with_gates_wired_takes_its_claim_and_reads_no_instance_gate()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var seeded = (await kit.ReadStateAsync())!;
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.DryRun, new DryRunStamp(kit.Time.GetUtcNow(), 1_000, "ok", seeded.Id).Encode());
        var state = (await kit.ReadStateAsync())!;
        IReadOnlyList<NodeAdvert> fleet = [PlannerKit.Advert("n1", fl: 5, ca: "c1", acks: state, scope: "s1", group: kit.Group), PlannerKit.Advert("n2", fl: 5, ca: "c1", acks: state, scope: "s1", group: kit.Group)];
        var alerts = new List<KeyMoveAlert>();
        var probed = await SnapshotAsync(kit, Ct);
        var driver = new StageDriverOptions { StepInterval = TimeSpan.FromHours(1), NodeListStableWindow = TimeSpan.Zero, AckStableWindow = TimeSpan.Zero };
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, alerts, gates: Gates(kit, Adverts(() => fleet), probed, TimeSpan.FromSeconds(3)), facts: new FakeGroupFacts { Claims = true, Instance = false }, stepped: stepped, driver: driver, clockSkew: Timeout.InfiniteTimeSpan);
        using var connector = Connector(kit);

        // The planner's start reads the destination's primaries for the standard inventory.
        connector.GetPrimaries().Returns(kit.DstMux.GetServers().Where(server => !server.IsReplica));
        await StartWithoutLeaseAsync(kit, node, connector, Adverts(() => fleet), stepped);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            await node.StepSettledAsync(kit.Group, Ct);

            alerts.Should().NotContain(alert => alert.Code == "instance_gate_refused", "a group that is not an instance move reads no instance gate");
            (await kit.RawSrc.HashGetAsync(kit.Placement.Claim(RecordSide.Src).Key, "im:" + kit.Group)).ToString().Should().StartWith("pend|", "X1 takes the group's claim");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_gated_transition_of_an_instance_leader_runs_its_gate_with_the_target_and_takes_no_step_while_it_refuses()
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        await rk.MoveToS1Async();
        var state = (await kit.ReadStateAsync())!;
        IReadOnlyList<NodeAdvert> fleet = [PlannerKit.Advert("n1", fl: 5, ca: "c1", acks: state, scope: "s1", group: kit.Group), PlannerKit.Advert("n2", fl: 5, ca: "c1", acks: state, scope: "s1", group: kit.Group)];
        var alerts = new List<KeyMoveAlert>();
        var probed = await SnapshotAsync(kit, Ct);
        var driver = new StageDriverOptions { StepInterval = TimeSpan.FromHours(1), NodeListStableWindow = TimeSpan.Zero, AckStableWindow = TimeSpan.Zero };
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, alerts, gates: Gates(kit, Adverts(() => fleet), probed, TimeSpan.FromSeconds(3)), facts: new FakeGroupFacts { Claims = true, Instance = true }, stepped: stepped, driver: driver, clockSkew: Timeout.InfiniteTimeSpan, stages: new IntFlagStageSource((_, _, _) => ValueTask.FromResult(5)));
        using var connector = Connector(kit);

        // The planner reads the destination's primaries for the standard inventory.
        connector.GetPrimaries().Returns(kit.DstMux.GetServers().Where(server => !server.IsReplica));
        await StartWithoutLeaseAsync(kit, node, connector, Adverts(() => fleet), stepped);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            await node.StepSettledAsync(kit.Group, Ct);

            alerts.Where(alert => alert.Code == "instance_gate_refused").Select(alert => alert.Detail).Should().NotBeEmpty()
                .And.OnlyContain(detail => detail.StartsWith("instance.", StringComparison.Ordinal), "the transition's own gate refused it");
            (await kit.ReadStateAsync())!.State.Should().Be(KeyMoveStates.Preparing, "a refused gate takes no step");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    internal static KeyMoveNode Node(TwoServerKit kit, List<KeyMoveAlert> alerts, MoveViews? views = null, InstanceRollWatch? rolls = null, IMigrationStageSource? stages = null, bool durable = false, IReadOnlyList<KeyMoveCache>? caches = null, SemaphoreSlim? stepped = null, InstanceGateParts? gates = null, FakeGroupFacts? facts = null, StageDriverOptions? driver = null, TimeSpan? clockSkew = null, InstanceMovePauseSettings? pause = null, bool movers = false, bool replicated = false, Func<RecordSide, IStateTopology>? topology = null, Func<IReplicaModes, IReplicaModes>? modes = null, Action<InstanceDurabilityReading>? readingTaken = null) =>
        new(
            new KeyMoveSetup(
                [new GroupRegistration(kit.Group, true, true, ["c1"], InstanceMove: true)],
                stages ?? new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)),
                facts ?? new FakeGroupFacts(),
                SpaceOf(kit, movers),
                new FakeMoveClaim(),
                kit.LibraryPrefix)
            {
                RouterClaimKey = kit.Placement.Claim(RecordSide.Dst).Key.ToString(),
                ReplicaProbeWait = TwoServerFixture.ReplicaProbeWait,
                // The test servers run without replicas, as the kit's own writers are told.
                State = kit.Options with { ExpectedReplicasPerMaster = replicated && !PlainPair ? 1 : 0, LeaseRenewInterval = LeaseRenew, ClockSkewBound = clockSkew ?? kit.Options.ClockSkewBound },
                Caches = caches ?? (durable ? [new KeyMoveCache("c1", kit.Group, false, false, false, null, "*", key => key, key => key, "*", key => key, key => key) { Durable = true }] : []),
                Driver = driver ?? new StageDriverOptions { StepInterval = TimeSpan.FromHours(1) },
                DriverStepped = _ => stepped?.Release(),
                PauseSettings = pause is null ? null : () => pause,
                Alert = alert =>
                {
                    lock (alerts)
                    {
                        alerts.Add(alert);
                    }

                    // A loop step that failed ends with this alert and no step.
                    if (alert.Code == "step_failed")
                    {
                        stepped?.Release();
                    }
                },
            },
            kit.Time)
        {
            // The rows advance the fake clock only where they test it, so the dry run does not wait between pages.
            DryRunPace = TimeSpan.Zero,
            InstanceParts = new InstanceNodeParts(
                kit.Placement,
                views ?? kit.Views,
                kit.Conns,
                kit.Generations,
                kit.SrcCapabilities,
                kit.DstCapabilities,
                rolls ?? new InstanceRollWatch(),
                topology?.Invoke(RecordSide.Src) ?? (replicated && PlainPair ? Replicated(Topology(kit, RecordSide.Src)) : Topology(kit, RecordSide.Src)),
                topology?.Invoke(RecordSide.Dst) ?? (replicated && PlainPair ? Replicated(Topology(kit, RecordSide.Dst)) : Topology(kit, RecordSide.Dst)))
            {
                Modes = modes,
                ReadingTaken = readingTaken,
                Gates = gates,
                Movers = movers ? MoverParts(kit) : null,
            },
        };

    internal static MultiplexerTopology Topology(TwoServerKit kit, RecordSide side) =>
        new(kit.Conns.Barrier(side).Multiplexer, side == RecordSide.Src ? kit.Views.SourcePrefix : string.Empty, true, kit.SrcCapabilities.Version, 0, barrierWait: kit.Options.BarrierWait, time: kit.Time);

    internal static IEnumerable<NodeAdvert> Acknowledging(TwoServerKit kit, StateRecord state, string caches = "c1") =>
        Enumerable.Range(1, 2).Select(number => PlannerKit.Advert($"n{number}", fl: 5, ca: caches, acks: state, scope: "s1", group: kit.Group))
            .Select(advert => advert with { Tokens = [.. advert.Tokens, InstanceMoveRegistrationEvidence.OldLibraryRemoved, InstanceMoveRegistrationEvidence.SlotIndependent] });

    // The row reads the one pass it steps itself: the loop's own first step ran without the lease, and the long interval keeps the loop from stepping again.
    // With movers the node runs its own dry run on the first step, so no stamp is seeded.
    internal static async Task<(KeyMoveNode Node, IRedisConnector Connector)> StartReadyAsync(TwoServerKit kit, List<KeyMoveAlert> alerts, SemaphoreSlim stepped, bool movers = false, bool durable = false, List<NodeAdvert>? advertised = null, Func<RecordSide, IStateTopology>? topology = null, Func<IReplicaModes, IReplicaModes>? modes = null, bool refill = false, bool seed = true, InstanceMoveGateSettings? settings = null, bool durableHash = false)
    {
        var replicated = durable || durableHash;
        if (seed)
        {
            await kit.SeedAsync();
            if (durableHash)
            {
                await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.Caches, StateRecord.EncodeCaches(["c1", "h1"]));
            }
        }

        var seeded = (await kit.ReadStateAsync())!;
        if (seed && !movers)
        {
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.DryRun, new DryRunStamp(kit.Time.GetUtcNow(), 1_000, "ok", seeded.Id).Encode());
        }

        await kit.RawSrc.HashSetAsync(kit.Placement.Claim(RecordSide.Src).Key, "rt:" + kit.Group, "closed|aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa|rt|1:S5");
        if (replicated && PlainPair)
        {
            kit.WaitAcknowledgments = (_, asked) => asked;
            kit.Persistence = ScriptedPrimary.Persistence;
        }

        var state = (await kit.ReadStateAsync())!;
        var fleet = advertised ?? [];
        if (seed)
        {
            fleet.AddRange(Acknowledging(kit, state, durableHash ? "c1,h1" : "c1").Select(advert => settings?.AdvertisedLeftoverCaps is { } caps ? advert with { Tokens = [.. advert.Tokens, NodeAdvert.LeftoverCapsPrefix + caps] } : advert));
        }

        var probed = await CapabilitySnapshot.ReadAsync(kit.Generations, (side, _) => Task.FromResult(Full(side == RecordSide.Src ? kit.SrcCapabilities : kit.DstCapabilities)), Ct);
        KeyMoveCache[] caches = [new KeyMoveCache("c1", kit.Group, refill, false, refill, null, "l:c1:*", k => "l:c1:" + k, k => k, "n:c1:*", k => "n:c1:" + k, k => k) { Durable = durable }];
        if (durableHash)
        {
            caches = [.. caches, new KeyMoveCache("h1", kit.Group, false, false, false, null, "l:h1:*", k => "l:h1:" + k, k => k, "n:h1:*", k => "n:h1:" + k, k => k, Kind: KeyMoveKind.Hash) { Durable = true }];
        }
        var driver = new StageDriverOptions { StepInterval = TimeSpan.FromHours(1), NodeListStableWindow = TimeSpan.Zero, AckStableWindow = TimeSpan.Zero };

        // The server clocks run on while the test clock stands, so the rows do not check the skew.
        var node = Node(kit, alerts, gates: Gates(kit, Adverts(() => fleet), probed, TimeSpan.FromSeconds(3)) with { Settings = settings ?? new InstanceMoveGateSettings() }, facts: new FakeGroupFacts { Claims = true, Instance = true, NoOrigin = refill }, driver: driver, caches: caches, stepped: stepped, clockSkew: Timeout.InfiniteTimeSpan, movers: movers, replicated: replicated, topology: topology, modes: modes);
        var connector = Connector(kit);
        connector.GetPrimaries().Returns(kit.DstMux.GetServers().Where(server => !server.IsReplica));
        await StartWithoutLeaseAsync(kit, node, connector, Adverts(() => fleet), stepped);
        (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
        await node.StepSettledAsync(kit.Group, Ct);
        return (node, connector);
    }

    internal static List<KeyMoveAlert> Alerts(List<KeyMoveAlert> alerts, string code)
    {
        lock (alerts)
        {
            return [.. alerts.Where(alert => alert.Code == code)];
        }
    }

    // A move started by its first transition carries a move id, which the pause stores its generations under.
    internal static InstanceGateParts Gates(TwoServerKit kit, IAdvertSource sourceAdverts, CapabilitySnapshot probed, TimeSpan? bound) => new(
        sourceAdverts,
        new InstanceSide(kit.Views, RecordSide.Src, kit.Placement.Names(RecordSide.Src), kit.SrcCapabilities, [kit.LibraryPrefix]),
        new InstanceSide(kit.Views, RecordSide.Dst, kit.Placement.Names(RecordSide.Dst), kit.DstCapabilities, [kit.LibraryPrefix]),
        new InstanceKeyRegistration((_, _) => null),
        new InstanceMoveGateSettings(),
        new InstanceMoveBroadcast(InstanceBroadcast.Streams, InstanceBroadcast.Streams, false, false),
        KeySpacesValid: true,
        bound,
        probed,
        ct => SnapshotAsync(kit, ct),
        [kit.Group, "other"],
        _ => new InstanceMaintainerPatterns(string.Empty, null, "st:*", "st:", "st:s"),
        _ => ["st:s"],
        new HashSet<string>(["c1"], StringComparer.Ordinal));

    internal static Task<CapabilitySnapshot> SnapshotAsync(TwoServerKit kit, CancellationToken cancellationToken) =>
        CapabilitySnapshot.ReadAsync(kit.Generations, (side, _) => Task.FromResult(side == RecordSide.Src ? kit.SrcCapabilities : kit.DstCapabilities), cancellationToken);

    internal static IAdvertSource Adverts(Func<IReadOnlyList<NodeAdvert>> read)
    {
        var adverts = Substitute.For<IAdvertSource>();
        adverts.ReadAsync(default).ReturnsForAnyArgs(_ => read());
        return adverts;
    }

    // The lease loop arms its delay only after an attempt ended, so none is on its way once the delay is there.
    internal static Task LeaseLoopWaitsAsync(ManualTimeProvider time) => time.WaitForTimersAsync(() => time.HasTimerDueIn(LeaseRenew));

    // A step the node leads: the loop's own first step may hold the group for a moment, which a step called at the same time does not wait for.
    private static async Task<StepOutcome> LeadingStepAsync(KeyMoveNode node, TwoServerKit kit)
    {
        using var pause = new SemaphoreSlim(0);
        for (var attempt = 0; attempt < 50; attempt++)
        {
            if (await node.HoldLeaseAsync(kit.Group) && await node.StepDriverAsync(kit.Group, Ct) is { } outcome)
            {
                return outcome;
            }

            await pause.WaitAsync(TimeSpan.FromMilliseconds(100), Ct);
        }

        throw new InvalidOperationException("The node did not lead a step.");
    }

    private static async Task MoveAsync(InstanceRecoveryKit rk)
    {
        var moved = await rk.MoveToS1Async();
        await rk.Kit.RawDst.HashSetAsync(rk.Kit.StateKey, StateFields.MoveId, moved.Ep);
    }

    // The driver's own loop steps once when it starts. The row steps only after that step ended, and the long interval keeps the loop from stepping again.
    // The lease loop's first attempt has ended too, so it cannot take the lease back after a row released it.
    private static async Task StartLeaderAsync(TwoServerKit kit, KeyMoveNode node, IRedisConnector connector, SemaphoreSlim stepped)
    {
        await node.StartAsync(connector, string.Empty, NoAdverts(), "s1", Ct);
        await stepped.WaitAsync(Ct);
        await LeaseLoopWaitsAsync(kit.Time);
    }

    // The driver runs only on a node with an advert source; a fleet of one reads no other node.
    private static IAdvertSource NoAdverts()
    {
        var adverts = Substitute.For<IAdvertSource>();
        adverts.ReadAsync(default).ReturnsForAnyArgs([]);
        return adverts;
    }

    private static int Port(System.Net.EndPoint endpoint) => endpoint is System.Net.DnsEndPoint dns ? dns.Port : ((System.Net.IPEndPoint)endpoint).Port;

    private static IRedisConnector Connector(TwoServerKit kit)
    {
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(kit.RawDst);
        connector.Version.Returns(kit.DstCapabilities.Version);
        return connector;
    }

    // A group that is off whose start gates pass: a closed router move before it, both registration evidence tokens, and full capabilities.
    // The lead key names another node until the loop's own first step ended, so that step holds no lease and takes nothing whatever the lease loop's timing.
    // The lease loop's refused first attempt has ended too, so it cannot drop the lease the row takes next.
    // The server clocks run on while the test clock stands, so the rows that start this way do not check the skew.
    private static async Task StartWithoutLeaseAsync(TwoServerKit kit, KeyMoveNode node, IRedisConnector connector, IAdvertSource adverts, SemaphoreSlim stepped)
    {
        var lead = kit.Placement.Names(RecordSide.Dst).Lead(kit.Group);
        await kit.RawDst.StringSetAsync(lead, OtherLeader);
        await node.StartAsync(connector, string.Empty, adverts, "s1", Ct);
        await stepped.WaitAsync(Ct);
        await LeaseLoopWaitsAsync(kit.Time);
        (await kit.RawDst.StringGetAsync(lead)).ToString().Should().Be(OtherLeader, "the loop's first step ran without the lease");
        await kit.RawDst.KeyDeleteAsync(lead);
    }

    // A durable group needs a replica and an append-only file on both sides; a pair without them is made to report both.
    private static HookedTopology Replicated(IStateTopology real) => new HookedTopology(real)
    {
        Probe = _ => new MasterProbe(1, "noeviction"),
        Info = (_, text) => ScriptedPrimary.Persistence + text,
        Wait = (_, _) => 1,
    };

    private static HookedTopology UnsafeWhen(IStateTopology real, Func<bool> evicting) => new(real)
    {
        Probe = _ => evicting() ? new MasterProbe(1, "allkeys-lru") : null,
    };

    private static bool NotYetRead(GateFailure failure) =>
        failure.ToString().Contains("inventory_pending", StringComparison.Ordinal) || failure.ToString().Contains("view_changed", StringComparison.Ordinal);

    private static async Task<string?> ClaimOf(TwoServerKit kit, RecordSide side) =>
        await (side == RecordSide.Src ? kit.RawSrc : kit.RawDst).HashGetAsync(kit.Placement.Claim(side).Key, (side == RecordSide.Src ? "im:" : "imd:") + kit.Group);

    private static SideCapabilities Full(SideCapabilities caps) => caps with
    {
        Masters = [.. caps.Masters.Select(m => m with { PExpireTime = true, HashScan = true, HashFieldTtl = true, Streams = true })],
        TypedScan = true,
        PubSub = true,
    };

    private static FakeKeySpace SpaceOf(TwoServerKit kit, bool movers)
    {
        var space = new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix);
        if (movers)
        {
            space.CachesByGroup.TryAdd(kit.Group, ["c1"]);
        }

        return space;
    }

    private static InstanceMoverParts MoverParts(TwoServerKit kit)
    {
        var rolls = new InstanceRollWatch();
        var witness = new InstanceWitness(kit.Placement, side => side == RecordSide.Src ? kit.SrcCapabilities.MoveScriptsOn(kit.RawSrc, "src") : kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst"), kit.Generations, kit.Time, rolls.Report);
        var sides = new InstanceMoverSides(
            new InstanceSide(kit.Views, RecordSide.Src, kit.Placement.Names(RecordSide.Src), kit.SrcCapabilities, [kit.LibraryPrefix]),
            new InstanceSide(kit.Views, RecordSide.Dst, kit.Placement.Names(RecordSide.Dst), kit.DstCapabilities, [kit.LibraryPrefix]),
            (side, _) =>
            {
                var mux = side == RecordSide.Src ? kit.SrcMux : kit.DstMux;
                return Task.FromResult<IReadOnlyList<IServer>>([mux.GetServer(mux.GetEndPoints()[0])]);
            },
            kit.Generations,
            kit.Views.Changes,
            rolls);
        return new InstanceMoverParts(witness, sides, kit.Views.Changes);
    }
}
