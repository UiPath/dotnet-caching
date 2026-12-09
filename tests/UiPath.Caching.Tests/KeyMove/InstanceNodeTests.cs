using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.KeyMove;

// A node given the parts of an instance move runs on both instances: its upkeep reads the records of each, and its claim is the instance move's.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceNodeTests(TwoServerFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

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
        await StartLeaderAsync(node, connector, stepped);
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
        await StartLeaderAsync(node, connector, stepped);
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
        var node = Node(kit, [], stages: new SettingsStages(new InstanceMovePauseSettings(ResumeSoak: TimeSpan.FromSeconds(5))), stepped: stepped);
        using var connector = Connector(kit);
        await StartLeaderAsync(node, connector, stepped);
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
        var node = Node(kit, [], durable: true, stepped: stepped);
        using var connector = Connector(kit);
        await StartLeaderAsync(node, connector, stepped);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await node.StepDriverAsync(kit.Group, Ct);

            (await kit.ReadStateAsync())!.HoldAuto.Should().StartWith("durable:");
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
        await StartLeaderAsync(first, connector, stepped);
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
        await StartLeaderAsync(next, connector, stepped);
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
        var node = Node(kit, [], stages: new SettingsStages(new InstanceMovePauseSettings(ResumeSoak: TimeSpan.FromSeconds(5))), stepped: stepped);
        using var connector = Connector(kit);
        await StartLeaderAsync(node, connector, stepped);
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
        var node = Node(kit, [], stages: new SettingsStages(new InstanceMovePauseSettings(ResumeSoak: TimeSpan.FromSeconds(5))), stepped: stepped);
        using var connector = Connector(kit);
        await StartLeaderAsync(node, connector, stepped);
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
            await node.GateInputs!.ForAsync(input, Ct);

            // A reconnect moves the view to a new connection and closes the old one.
            source = kit.Views.SourcePrefixed;
            await first.DisposeAsync();
            var gate = await node.GateInputs.ForAsync(input, Ct);

            await gate.Source.Invoking(side => side.ReadRawPeerState!(kit.Group, Ct)).Should().NotThrowAsync();
        }
        finally
        {
            await node.StopAsync();
            await first.DisposeAsync();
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
            (await gate.Source.ReadPreflight(Ct)).Memory.Select(reading => Port(reading.Memory.Endpoint)).Should().NotBeEmpty().And.AllBeEquivalentTo(Port(kit.SrcMux.GetEndPoints()[0]));
            (await gate.Destination.ReadPreflight(Ct)).Memory.Select(reading => Port(reading.Memory.Endpoint)).Should().NotBeEmpty().And.AllBeEquivalentTo(Port(kit.DstMux.GetEndPoints()[0]));
            gate.Source.CapabilityGeneration.Should().Be(probed.Generations!.Value.Src);
            gate.Destination.CapabilityGeneration.Should().Be(probed.Generations!.Value.Dst);
            gate.DestinationClockRegressionBound.Should().Be(TimeSpan.FromSeconds(3));
            gate.DestinationBarrierAllowsAdmin.Should().BeTrue();
            gate.PriorGroups.Should().Equal(kit.Group);
            gate.OtherGroups.Should().Equal("other");
            gate.Caches.Should().ContainSingle().Which.Should().Be(new InstanceMoveCacheRequirements("c1", HashFieldsExpire: true, Streams: true));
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

    private static async Task MoveAsync(InstanceRecoveryKit rk)
    {
        var moved = await rk.MoveToS1Async();
        await rk.Kit.RawDst.HashSetAsync(rk.Kit.StateKey, StateFields.MoveId, moved.Ep);
    }

    // The driver's own loop steps once when it starts. The row steps only after that step ended, and the long interval keeps the loop from stepping again.
    private static async Task StartLeaderAsync(KeyMoveNode node, IRedisConnector connector, SemaphoreSlim stepped)
    {
        await node.StartAsync(connector, string.Empty, NoAdverts(), "s1", Ct);
        await stepped.WaitAsync(Ct);
    }

    // The driver runs only on a node with an advert source; a fleet of one reads no other node.
    private static IAdvertSource NoAdverts()
    {
        var adverts = Substitute.For<IAdvertSource>();
        adverts.ReadAsync(default).ReturnsForAnyArgs(Array.Empty<NodeAdvert>());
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

    private static KeyMoveNode Node(TwoServerKit kit, List<KeyMoveAlert> alerts, MoveViews? views = null, InstanceRollWatch? rolls = null, IMigrationStageSource? stages = null, bool durable = false, IReadOnlyList<KeyMoveCache>? caches = null, SemaphoreSlim? stepped = null, InstanceGateParts? gates = null) =>
        new(
            new KeyMoveSetup(
                [new GroupRegistration(kit.Group, true, true, ["c1"], InstanceMove: true)],
                stages ?? new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)),
                new FakeGroupFacts(),
                new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix),
                new FakeMoveClaim(),
                kit.LibraryPrefix)
            {
                RouterClaimKey = kit.Placement.Claim(RecordSide.Dst).Key.ToString(),
                // The test servers run without replicas, as the kit's own writers are told.
                State = kit.Options with { ExpectedReplicasPerMaster = 0 },
                Caches = caches ?? (durable ? [new KeyMoveCache("c1", kit.Group, false, false, false, null, "*", key => key, key => key, "*", key => key, key => key) { Durable = true }] : []),
                Driver = new StageDriverOptions { StepInterval = TimeSpan.FromHours(1) },
                DriverStepped = _ => stepped?.Release(),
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
            InstanceParts = new InstanceNodeParts(
                kit.Placement,
                views ?? kit.Views,
                kit.Conns,
                kit.Generations,
                kit.SrcCapabilities,
                kit.DstCapabilities,
                rolls ?? new InstanceRollWatch(),
                Topology(kit, RecordSide.Src),
                Topology(kit, RecordSide.Dst))
            {
                Gates = gates,
            },
        };

    private static MultiplexerTopology Topology(TwoServerKit kit, RecordSide side) =>
        new(kit.Conns.Barrier(side).Multiplexer, side == RecordSide.Src ? kit.Views.SourcePrefix : string.Empty, true, kit.SrcCapabilities.Version, 0, barrierWait: kit.Options.BarrierWait, time: kit.Time);

    private sealed class SettingsStages(InstanceMovePauseSettings settings) : IMigrationStageSource, IInstanceMoveSettingsSource
    {
        public ValueTask<int?> GetStageAsync(string group, CancellationToken cancellationToken) => ValueTask.FromResult<int?>(0);

        public InstanceMovePauseSettings PauseSettings(string group) => settings;
    }
}
