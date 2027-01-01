using System.Collections.Concurrent;
using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The leader of an instance group copies, sweeps and drains: the node runs the mover over the host's parts, and the driver reads its certificate.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceNodeMoverTests(TwoServerFixture fixture)
{
    private const int MaxSteps = 200;
    private const string Stream = "orders";
    private const string SetCache = "queue";
    private static readonly TimeSpan WaitBound = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan ReuseFor = new StageDriverOptions().AdvertFresh / 2;
    private static readonly TimeSpan DryRunPace = TimeSpan.FromMilliseconds(50);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_mover_of_an_instance_node_copies_the_group_and_its_certificate_is_the_drain_until_an_instance_fails_over()
    {
        await using var kit = await CopyingAsync();
        var state = await AcknowledgeAsync(kit);
        var key = kit.LibraryPrefix + "c1:k1";
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, key), "v1");
        var node = Node(kit);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await StepUntilAsync(node, kit, InstanceMoverStepKind.Drained);

            (await kit.RawDst.StringGetAsync(Data(kit, RecordSide.Dst, key))).Should().Be((RedisValue)"v1");
            var drain = await node.MoverDrain!.DrainAsync(kit.Group, state, Ct);
            drain!.Passed.Should().BeTrue();
            drain.Residue.Should().Equal(new Dictionary<string, long> { ["c1"] = 0 });

            kit.Generations.Change(RecordSide.Src);
            (await node.MoverDrain.DrainAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse("a failover since the confirming pass voids the certificate");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_mover_of_an_instance_node_counts_each_key_it_moves_by_its_cache()
    {
        await using var kit = await CopyingAsync();
        await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:k1"), "v1");
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:k2"), "v2");
        var node = Node(kit);
        var moved = new System.Collections.Concurrent.ConcurrentQueue<(string Cache, string Group)>();
        node.CountMoved = (cache, group) => moved.Enqueue((cache, group));
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await StepUntilAsync(node, kit, InstanceMoverStepKind.Drained);

            moved.Should().Equal(("c1", kit.Group), ("c1", kit.Group));
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public void A_pace_slice_under_one_millisecond_is_refused_since_its_delay_would_set_no_timer()
    {
        var options = new InstanceMoverOptions(new InstancePromotionOptions(InstanceWriter.FenceLife, TimeSpan.FromMilliseconds(500)))
        {
            Pace = new InstanceMoverPace(new RecordingPace(), new ManualTimeProvider(DateTimeOffset.UnixEpoch), TimeSpan.FromTicks(TimeSpan.TicksPerMillisecond - 1)),
        };

        options.Invoking(o => o.Validate()).Should().Throw<ArgumentOutOfRangeException>();
    }

    [Theory]
    [InlineData(1)]
    [InlineData(16)]
    public async Task The_mover_of_an_instance_node_reserves_each_key_and_the_bytes_of_the_value_before_it_against_the_node_pace(int width)
    {
        await using var kit = await CopyingAsync();
        await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:k1"), "v1");
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:k2"), "v2");
        var pace = new RecordingPace();
        var node = Node(kit);
        node.InstancePace = pace;
        node.InstanceKeyConcurrency = width;
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await StepUntilAsync(node, kit, InstanceMoverStepKind.Drained);

            var unit = "instance:" + kit.Group;
            if (width == 1)
            {
                // One key at a time, the bytes of a value are known before the next key is reserved.
                pace.Reserved.Should().Equal((unit, 1, 0L), (unit, 1, 2L), (unit, 0, 2L));
            }
            else
            {
                // Keys in flight have reserved before a value was read, so its bytes go to a later reservation, and which one is not fixed. Every key and every byte is charged once,
                // and the bytes still owed are paid by a reservation of no key, which the pass waits out before it ends.
                var reserved = pace.Reserved.ToArray();
                reserved.Should().OnlyContain(r => r.Unit == unit);
                reserved.Sum(r => r.Keys).Should().Be(2);
                reserved.Sum(r => r.Bytes).Should().Be(4);
                reserved.Count(r => r.Keys == 1).Should().Be(2);
                reserved[^1].Keys.Should().Be(0);
            }

            pace.Moved.Should().Be(2);
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_leader_dry_run_of_an_instance_node_reports_the_movable_keys_by_cache()
    {
        await using var kit = await CopyingAsync();
        var state = await AcknowledgeAsync(kit);
        using var reader = new ProgressReader("group", kit.Group);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:k1"), "v1");
        var names = kit.Placement.Names(RecordSide.Dst);
        var store = new StateStore(kit.RawDst, names, new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version), null!, kit.Time);
        var fence = new LeaseFence(names.Lead(kit.Group).ToString() + ":test", "leader");
        await kit.RawDst.StringSetAsync(fence.Key, fence.Token);
        // A counter of the row's own: the kit's follows every client event on its multiplexers, and a stray one voids the pass.
        using var changes = new ConnectionChanges(Array.Empty<IConnectionMultiplexer>());
        var node = Node(kit, changes: changes);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            (await node.LeaderDryRun!(store, kit.Group, state.Id, fence, Ct)).Should().BeTrue();

            Totals(reader.Observe()).Should().BeEquivalentTo(new Dictionary<string, double> { ["c1"] = 1 });
            (await kit.RawDst.HashGetAsync(names.DryRun(kit.Group), "c1:movable")).Should().Be((RedisValue)1);
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task An_instance_node_drops_a_mirror_left_after_a_lost_state_once_its_source_authority_settled()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await kit.SeedAsync();
        var node = Node(kit);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            const string Token = "0123456789abcdef0123456789abcdef";
            var mirror = $"open|{Token}|inst|";
            await kit.RawSrc.HashSetAsync(kit.Placement.Claim(RecordSide.Src).Key, "im:" + kit.Group, $"closed|{Token}|inst|7:S5");
            await kit.RawDst.HashSetAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group, mirror);

            (await node.CertifyClaimAsync(kit.Group, mirror, "n", Ct)).Should().Be(ClaimCommandOutcome.Refused);
            (await node.ReleaseClaimAsync(kit.Group, mirror, "n", Ct)).Should().Be(ClaimCommandOutcome.Done);

            (await kit.RawDst.HashExistsAsync(kit.Placement.Claim(RecordSide.Dst).Key, "imd:" + kit.Group)).Should().BeFalse();
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_mover_of_an_instance_node_sweeps_the_source_once_done_and_stores_the_sweep()
    {
        await using var kit = await CopyingAsync();
        await SetAllAsync(kit, StateFields.State, KeyMoveStates.Done);
        var state = await AcknowledgeAsync(kit);
        var key = kit.LibraryPrefix + "c1:k1";
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, key), "old");
        var node = Node(kit);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await StepUntilAsync(node, kit, InstanceMoverStepKind.Swept);

            (await kit.RawSrc.KeyExistsAsync(Data(kit, RecordSide.Src, key))).Should().BeFalse();
            (await kit.ReadStateAsync())!.Swept.Should().Be(state.Id);
        }
        finally
        {
            await node.StopAsync();
        }
    }

    // A node started long after the sweep was stored confirms it on its first pass and raises no sweep_pending, with or without a prefix on the destination connection.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_node_started_after_the_sweep_was_stored_confirms_it_and_raises_no_sweep_pending(bool dstPrefixed)
    {
        await using var kit = await CopyingAsync(new TwoServerKit.KitOptions(DstPrefixed: dstPrefixed));
        await SetAllAsync(kit, StateFields.State, KeyMoveStates.Done);
        var doneAt = kit.Time.GetUtcNow() - new KeyMoveStateOptions().SweepPendingAlert - TimeSpan.FromMinutes(1);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.DoneAt, doneAt.ToUnixTimeMilliseconds());
        var state = await AcknowledgeAsync(kit);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.Swept, state.Id);
        var alerts = new System.Collections.Concurrent.ConcurrentQueue<KeyMoveAlert>();
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, stepped: stepped, movers: false, alert: alerts.Enqueue);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, AdvertsOf(kit, state, 0), "s1", Ct);
        await stepped.WaitAsync(Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            // The driver raises a direct alert at most once a minute, so each pass comes a minute after the last.
            for (var pass = 0; pass < 3; pass++)
            {
                kit.Time.Advance(TimeSpan.FromSeconds(61));
                (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
                await node.StepDriverAsync(kit.Group, Ct);
            }

            alerts.Where(alert => alert.Code is "sweep_pending" or "sweep_failed").Should().BeEmpty("the stored sweep is confirmed on the first pass");
            (await kit.ReadStateAsync())!.Swept.Should().Be(state.Id);
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_node_that_loses_the_lease_drops_the_pass_and_a_later_lease_starts_a_full_one()
    {
        await using var kit = await CopyingAsync();
        var state = await AcknowledgeAsync(kit);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:k1"), "v1");
        var node = Node(kit);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            await StepUntilAsync(node, kit, InstanceMoverStepKind.Drained);
            await node.ReleaseLeaseAsync(kit.Group);

            (await node.StepMoverAsync(kit.Group, Ct)).Should().BeNull("a node that does not lead runs no step");
            (await node.MoverDrain!.DrainAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse("the certificate went with the pass");
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            var steps = await StepUntilAsync(node, kit, InstanceMoverStepKind.PassEnded);

            steps[^1].Ended!.Confirming.Should().BeFalse("the pass after a new lease is a full one");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_set_left_on_the_source_is_the_drained_side_an_instance_node_approves_a_discard_of()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        await CopiedAsync(kit);
        await kit.RawSrc.SetAddAsync(kit.LibraryPrefix + SetCache, ["a", "b"]);
        var node = Node(kit, SetOnly(kit));
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            var approved = await node.Runtime!.Commands.ApproveAsync(kit.Group, ApprovalKinds.DrainDiscard, ApprovalKinds.ConfirmTexts[ApprovalKinds.DrainDiscard], "op", Ct);

            approved.Should().Be(ApproveResult.Stored, "the source holds the set the old side leaves behind");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_stream_left_on_the_drained_side_holds_the_close_until_it_is_retired_and_marked()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await CopiedAsync(kit);
        var drain = new InstanceStreamDrain(new StreamDrainGate(kit.Placement, kit.Time), _ => [Stream]);
        var entry = await kit.RawSrc.StreamAddAsync(Stream, "f", "1");

        (await drain.LeftAsync(kit.Group, state, Ct)).Should().Be($"{Stream}={StreamRetireOutcome.NotDrained}");
        await kit.RawSrc.StreamDeleteAsync(Stream, [entry]);
        (await drain.LeftAsync(kit.Group, state, Ct)).Should().BeNull();

        var marked = (await kit.ReadStateAsync())!;
        StreamDrainGate.IsDrained(marked, Stream).Should().BeTrue();
        (await drain.LeftAsync(kit.Group, marked, Ct)).Should().BeNull("a marked stream is not retired again");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_close_gate_input_of_an_instance_leader_reads_the_close_canary_of_its_own_mover(bool mover)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await CopiedAsync(kit);
        using var stepped = new SemaphoreSlim(0);
        using var changes = new ConnectionChanges(Array.Empty<IConnectionMultiplexer>());
        var gates = InstanceNodeTests.Gates(kit, InstanceNodeTests.Adverts(() => []), await InstanceNodeTests.SnapshotAsync(kit, Ct), TimeSpan.Zero);
        var node = Node(kit, stepped: stepped, gates: gates, movers: mover, changes: changes);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, InstanceNodeTests.Adverts(() => []), "s1", Ct);
        try
        {
            await stepped.WaitAsync(Ct);
            var gate = await node.GateInputs!.ForAsync(PlannerKit.Input(state, fresh: []) with { Group = kit.Group }, Ct);

            var read = await gate.ReadCanary!(kit.Group, state, Ct);

            if (mover)
            {
                read.Should().BeSameAs(await node.ReadCanary!(kit.Group, state, Ct), "the close gate reads the canary of the node's own mover");
                read!.StateIdentity.Should().Be(state.Identity);
            }
            else
            {
                read.Should().BeNull("a node without a mover has no canary, so the close gate refuses");
            }
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_leader_reads_its_own_allowed_key_lists_only_for_a_fresh_start(bool fresh)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = fresh ? PlannerKit.State(KeyMoveStates.Off) : await CopiedAsync(kit);
        using var stepped = new SemaphoreSlim(0);
        using var changes = new ConnectionChanges(Array.Empty<IConnectionMultiplexer>());

        // A reserved name with a malformed group in this node's own list: it must not stop a replacement leader from carrying on a move that stored its keys.
        var malformed = kit.LibraryPrefix + "mg:{not a group}:state:write-deadline:" + new string('a', 32);
        var gates = InstanceNodeTests.Gates(kit, InstanceNodeTests.Adverts(() => []), await InstanceNodeTests.SnapshotAsync(kit, Ct), TimeSpan.Zero) with
        {
            Settings = new InstanceMoveGateSettings(AllowedSourceKeys: [malformed]),
        };
        var node = Node(kit, stepped: stepped, gates: gates, movers: true, changes: changes);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, InstanceNodeTests.Adverts(() => []), "s1", Ct);
        try
        {
            await stepped.WaitAsync(Ct);

            var gate = await node.GateInputs!.ForAsync(PlannerKit.Input(state, fresh: []) with { Group = kit.Group }, Ct);

            if (fresh)
            {
                gate.AllowedKeyRefusal.Should().Be(new GateFailure(KeyMoveGateIds.StartAllowedKey, $"src:malformed_library_name:{malformed}"));
                gate.ApprovedAllowedKeys.Should().NotBeNull();
            }
            else
            {
                gate.AllowedKeyRefusal.Should().BeNull("a move that holds a record carries the keys its start stored");
                gate.ApprovedAllowedKeys.Should().BeNull();
            }
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_close_canary_of_an_instance_node_finds_a_key_written_to_the_source_after_the_copy()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await CopiedAsync(kit);
        var key = Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:late");
        await kit.RawSrc.StringSetAsync(key, "v1");
        // A counter of the row's own: the kit's follows every client event on its multiplexers, and a stray one voids the pass.
        using var changes = new ConnectionChanges(Array.Empty<IConnectionMultiplexer>());
        var node = Node(kit, changes: changes);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            var late = (await node.ReadCanary!(kit.Group, state, Ct))!;
            await kit.RawSrc.KeyDeleteAsync(key);
            kit.Time.Advance(ReuseFor - TimeSpan.FromTicks(1));
            var reused = (await node.ReadCanary(kit.Group, state, Ct))!;
            kit.Time.Advance(TimeSpan.FromTicks(1));
            var clean = (await node.ReadCanary(kit.Group, state, Ct))!;
            var generations = (await ((IGenerationSource)kit.Generations).ReadPairAsync(Ct))!.Value;
            kit.Generations.Change(RecordSide.Src);
            var failedOver = (await node.ReadCanary(kit.Group, state, Ct))!;

            late.Report.Should().Match<DrainReport>(report => !report.Passed && report.Canary == 1);
            reused.Should().BeSameAs(late, "a pass is reused within the window");
            ReuseFor.Should().BeLessThan(new StageDriverOptions().AdvertFresh, "the gate never reads reused evidence it calls expired");
            clean.Report.Passed.Should().BeTrue();
            clean.StateIdentity.Should().Be(state.Identity);
            clean.Generations.Should().Be(generations);
            failedOver.Generations.Should().NotBe(generations, "a pass of other generations is never reused");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task Keys_the_close_canary_finds_are_told_at_most_once_a_minute_with_the_count_and_no_key()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await CopiedAsync(kit);
        RedisKey[] keys = [Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:late1"), Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:late2")];
        foreach (var key in keys)
        {
            await kit.RawSrc.StringSetAsync(key, "v1");
        }

        // A counter of the row's own: the kit's follows every client event on its multiplexers, and a stray one voids the pass.
        using var changes = new ConnectionChanges(Array.Empty<IConnectionMultiplexer>());
        var alerts = new ConcurrentQueue<KeyMoveAlert>();
        var node = Node(kit, changes: changes, alert: alerts.Enqueue);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            await node.ReadCanary!(kit.Group, state, Ct);
            await node.ReadCanary(kit.Group, state, Ct);
            var afterReuse = Found();
            kit.Time.Advance(ReuseFor);
            await node.ReadCanary(kit.Group, state, Ct);
            var afterSecondPass = Found();
            kit.Time.Advance(StageDriver.DirectAlertEvery);
            await node.ReadCanary(kit.Group, state, Ct);
            var afterAMinute = Found();
            await kit.RawSrc.KeyDeleteAsync(keys);
            kit.Time.Advance(ReuseFor);
            await node.ReadCanary(kit.Group, state, Ct);

            using var scope = new AwesomeAssertions.Execution.AssertionScope();
            afterReuse.Should().ContainSingle("a reused pass is not told again").Which.Should().Match<KeyMoveAlert>(a => a.Group == kit.Group && a.Detail.StartsWith("src: up to 2 "));
            afterReuse.Should().OnlyContain(a => !a.Detail.Contains("late") && !a.Detail.Contains(kit.LibraryPrefix));
            afterSecondPass.Should().ContainSingle("the passes come every few seconds");
            afterAMinute.Should().HaveCount(2);
            Found().Should().HaveCount(2, "a clean pass tells nothing");
        }
        finally
        {
            await node.StopAsync();
        }

        KeyMoveAlert[] Found() => [.. alerts.Where(a => a.Code == "canary_keys_found")];
    }

    [Fact]
    public async Task The_close_canary_leaves_out_a_source_key_the_stored_record_allows_and_gives_no_evidence_without_a_readable_record()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await CopiedAsync(kit);
        var key = Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:allowed");
        await kit.RawSrc.StringSetAsync(key, "v1");
        await kit.WriteAllowedAsync(keys: ("v1:" + Convert.ToHexString(System.Text.Encoding.UTF8.GetBytes(kit.SrcPrefix + (string)key!)), "v1:"));
        var allowed = (await kit.ReadStateAsync())!;
        // A counter of the row's own: the kit's follows every client event on its multiplexers, and a stray one voids the pass.
        using var changes = new ConnectionChanges(Array.Empty<IConnectionMultiplexer>());
        var node = Node(kit, changes: changes);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            var evidence = await node.ReadCanary!(kit.Group, allowed, Ct);
            await kit.RawSrc.KeyDeleteAsync(kit.AllowedKey(RecordSide.Src));
            var unreadable = await node.ReadCanary(kit.Group, (await kit.ReadStateAsync())!, Ct);

            evidence!.Report.Passed.Should().BeTrue("the move leaves an allowed key where it is, so it is no late write");
            unreadable.Should().BeNull();
            state.Identity.Should().Be(allowed.Identity);
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_close_canary_does_not_reuse_evidence_read_for_other_allowed_keys_or_before_the_record_stopped_reading()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var before = await CopiedAsync(kit);
        var key = Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:late");
        await kit.RawSrc.StringSetAsync(key, "v1");
        var node = Node(kit);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            // A read that meets a capability or generation change while the node is still settling answers null, as it must: the test asks again until the node is quiet.
            async Task<InstanceCanaryEvidence> SettledAsync(StateRecord record)
            {
                for (var attempt = 0; attempt < 5000; attempt++)
                {
                    if (await node.ReadCanary!(kit.Group, record, Ct) is { } evidence)
                    {
                        return evidence;
                    }

                    await Task.Yield();
                }

                throw new TimeoutException("The canary never answered.");
            }

            var late = await SettledAsync(before);
            var keys = ("v1:" + Convert.ToHexString(System.Text.Encoding.UTF8.GetBytes(kit.SrcPrefix + (string)key!)), "v1:");
            await kit.WriteAllowedAsync(keys: keys);
            var allowed = (await kit.ReadStateAsync())!;
            var other = await SettledAsync(allowed);
            var reused = (await node.ReadCanary!(kit.Group, allowed, Ct))!;
            await kit.AllowedRecords.DeleteAsync(kit.Group, Ct);
            var unreadable = await node.ReadCanary(kit.Group, (await kit.ReadStateAsync())!, Ct);
            await kit.WriteAllowedAsync(keys: keys);
            var restored = await SettledAsync((await kit.ReadStateAsync())!);

            late.Report.Canary.Should().Be(1);
            other.Should().NotBeSameAs(late);
            other.Report.Passed.Should().BeTrue("the key is allowed by the set the record stores now");
            reused.Should().BeSameAs(other, "the same set within the window is still reused");
            unreadable.Should().BeNull();
            restored.Should().NotBeSameAs(other, "a record that stopped reading drops the cached evidence");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Theory]
    [InlineData(MoverPasses.Forward)]
    [InlineData(MoverPasses.Reverse)]
    public async Task A_group_of_set_caches_only_walks_an_empty_plan_and_its_certificate_is_the_drain_both_ways(string direction)
    {
        await using var kit = await CopyingAsync();
        await SetAllAsync(kit, StateFields.Direction, direction);
        var state = await AcknowledgeAsync(kit);
        var node = Node(kit, SetOnly(kit), new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix) { SetsOnly = true });
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await StepUntilAsync(node, kit, InstanceMoverStepKind.Drained);

            (await node.MoverDrain!.DrainAsync(kit.Group, state, Ct))!.Passed.Should().BeTrue("an empty plan certifies, so X4 and X9 are not held for ever");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_group_of_set_caches_only_stores_its_sweep_once_done()
    {
        await using var kit = await CopyingAsync();
        await SetAllAsync(kit, StateFields.State, KeyMoveStates.Done);
        var state = await AcknowledgeAsync(kit);
        var node = Node(kit, SetOnly(kit), new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix) { SetsOnly = true });
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await StepUntilAsync(node, kit, InstanceMoverStepKind.Swept);

            (await kit.ReadStateAsync())!.Swept.Should().Be(state.Id);
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_driver_waits_for_the_confirming_pass_then_takes_x4_on_the_mover_certificate()
    {
        await using var kit = await CopyingAsync();
        var state = await AcknowledgeAsync(kit);
        using var stepped = new SemaphoreSlim(0);
        var node = Node(kit, stages: new IntFlagStageSource((_, _, _) => ValueTask.FromResult(4)), stepped: stepped);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, AdvertsOf(kit, state, 4), "s1", Ct);
        await stepped.WaitAsync(Ct);
        try
        {
            // With nothing to move, the node's own loop waits a poll after its first pass, which the test's clock never gives: only the test's steps confirm.
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            var waiting = (await node.StepDriverAsync(kit.Group, Ct))!;
            await StepUntilAsync(node, kit, InstanceMoverStepKind.Drained);

            var copied = (await node.StepDriverAsync(kit.Group, Ct))!;

            waiting.Plan.AlertList.Should().Contain(alert => alert.Detail.Contains(KeyMoveGateIds.DrainConfirmingPass));
            copied.Plan.Spec!.Code.Should().Be("X4");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_mover_loop_waits_one_poll_after_a_pass_that_moved_nothing_before_the_confirming_pass()
    {
        await using var kit = await CopyingAsync();
        await AcknowledgeAsync(kit);
        var poll = kit.Options.PollInterval;
        var clock = new ManualTimeProvider();
        using var group = GroupMover(kit, _ => kit.ReadStateAsync());
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = group.LoopAsync(() => true, poll, clock, stop.Token);

        await clock.WaitForTimersAsync(1);
        var afterFirst = group.Certificate;
        clock.Advance(poll - TimeSpan.FromTicks(1));
        var beforePoll = group.Certificate;
        clock.Advance(TimeSpan.FromTicks(1));
        await clock.WaitForTimersAsync(2);

        afterFirst.Should().BeNull("the full pass moved nothing, so the loop waits before the confirming pass");
        beforePoll.Should().BeNull();
        group.Certificate.Should().NotBeNull("one poll later the confirming pass ran");
        await stop.CancelAsync();
        await loop;
    }

    [Fact]
    public async Task The_leader_of_an_instance_node_sweeps_an_orphan_marker_of_its_group_on_its_own_loop_and_leaves_another_groups()
    {
        // The cleanup reads the control records, so the copied state comes from a transition, not from fields set by hand.
        await using var kit = await CopyingAsync();
        var copying = (await kit.ReadStateAsync())!;
        (await kit.RunAsync(copying, TwoServerKit.Target(copying, KeyMoveStates.Copied) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;
        var (own, foreign) = (kit.LibraryPrefix + "c1:marked", kit.LibraryPrefix + "c2:marked");
        foreach (var key in new[] { own, foreign })
        {
            await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, key), "old");
            await kit.RawDst.StringSetAsync(Data(kit, RecordSide.Dst, key), "written");
            await kit.RawDst.StringSetAsync(Marker(kit, key), "m1");
        }

        // The copied state stops the mover, so only the sweeper cleans. A pass runs every upkeep interval, set to the orphan time, well inside the lease.
        using var scheduled = new SemaphoreSlim(0);
        var upkeep = kit.Options.MarkerOrphanAfter;
        var node = Node(
            kit,
            stages: new IntFlagStageSource((_, _, _) => ValueTask.FromResult(4)),
            markerScheduled: _ => scheduled.Release(),
            options: options => options with { UpkeepInterval = upkeep });
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, AdvertsOf(kit, state, 4), "s1", Ct);
        try
        {
            // Each signal comes once the sweeper's wait is armed on the test's clock. The first pass as leader dates the marker, and the next one cleans it.
            (await scheduled.WaitAsync(WaitBound, Ct)).Should().BeTrue("the node starts the sweeper's loop");
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            for (var pass = 0; pass < 2; pass++)
            {
                kit.Time.Advance(upkeep);
                (await scheduled.WaitAsync(WaitBound, Ct)).Should().BeTrue();
            }

            using var scope = new AssertionScope();
            (await kit.RawDst.KeyExistsAsync(Marker(kit, own))).Should().BeFalse();
            (await kit.RawSrc.KeyExistsAsync(Data(kit, RecordSide.Src, own))).Should().BeFalse();
            (await kit.RawDst.StringGetAsync(Marker(kit, foreign))).Should().Be((RedisValue)"m1", "the key belongs to a cache of another group");
            (await kit.RawSrc.KeyExistsAsync(Data(kit, RecordSide.Src, foreign))).Should().BeTrue();
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_marker_sweeper_of_an_instance_node_abandons_a_cleanup_that_meets_a_connection_change_and_keeps_the_marker()
    {
        await using var kit = await CopyingAsync();
        var copying = (await kit.ReadStateAsync())!;
        (await kit.RunAsync(copying, TwoServerKit.Target(copying, KeyMoveStates.Copied) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;
        var own = kit.LibraryPrefix + "c1:reconnected";
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, own), "old");
        await kit.RawDst.StringSetAsync(Data(kit, RecordSide.Dst, own), "written");
        await kit.RawDst.StringSetAsync(Marker(kit, own), "m1");

        // The destination connection changes before each cleanup's first call to the source.
        var changed = 0;
        var cleaned = Data(kit, RecordSide.Src, own);
        var src = InterceptingProxy.Wrap(kit.RawSrc, (_, args) =>
        {
            if (args is [_, RedisKey[] keys, ..] && keys.Contains(cleaned))
            {
                Interlocked.Increment(ref changed);
                kit.Views.Changes.Observe(RecordSide.Dst);
            }

            return InterceptingProxy.Proceed;
        });
        using var scheduled = new SemaphoreSlim(0);
        var upkeep = kit.Options.MarkerOrphanAfter;
        var node = Node(
            kit,
            stages: new IntFlagStageSource((_, _, _) => ValueTask.FromResult(4)),
            markerScheduled: _ => scheduled.Release(),
            options: options => options with { UpkeepInterval = upkeep },
            src: src);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, AdvertsOf(kit, state, 4), "s1", Ct);
        try
        {
            (await scheduled.WaitAsync(WaitBound, Ct)).Should().BeTrue("the node starts the sweeper's loop");
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            for (var pass = 0; pass < 2; pass++)
            {
                kit.Time.Advance(upkeep);
                (await scheduled.WaitAsync(WaitBound, Ct)).Should().BeTrue();
            }

            using var scope = new AssertionScope();
            changed.Should().BeGreaterThan(0, "the cleanup ran");
            (await kit.RawDst.StringGetAsync(Marker(kit, own))).Should().Be((RedisValue)"m1");
            (await kit.RawSrc.KeyExistsAsync(Data(kit, RecordSide.Src, own))).Should().BeTrue();
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_mover_of_an_instance_node_leaves_a_key_only_other_groups_own_on_the_source()
    {
        await using var kit = await CopyingAsync();
        await AcknowledgeAsync(kit);
        var (own, foreign) = (kit.LibraryPrefix + "c1:k1", kit.LibraryPrefix + "c2:k1");
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, own), "v1");
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, foreign), "v2");
        var node = Node(kit);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();

            await StepUntilAsync(node, kit, InstanceMoverStepKind.Drained);

            (await kit.RawDst.StringGetAsync(Data(kit, RecordSide.Dst, own))).Should().Be((RedisValue)"v1");
            (await kit.RawSrc.StringGetAsync(Data(kit, RecordSide.Src, foreign))).Should().Be((RedisValue)"v2");
            (await kit.RawDst.KeyExistsAsync(Data(kit, RecordSide.Dst, foreign))).Should().BeFalse();
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_close_canary_of_an_instance_node_counts_no_key_only_other_groups_own_but_counts_a_shared_one()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await CopiedAsync(kit);
        var space = new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix);
        var shared = kit.LibraryPrefix + "c1:shared";
        space.OwnersByKey[shared] = ["c1", "c2"];
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c2:late"), "v1");
        // A counter of the row's own: the kit's follows every client event on its multiplexers, and a stray one voids the pass.
        using var changes = new ConnectionChanges(Array.Empty<IConnectionMultiplexer>());
        var node = Node(kit, space: space, changes: changes);
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            var foreignOnly = (await node.ReadCanary!(kit.Group, state, Ct))!;
            await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, shared), "v2");
            kit.Time.Advance(ReuseFor);
            var withShared = (await node.ReadCanary(kit.Group, state, Ct))!;

            foreignOnly.Report.Passed.Should().BeTrue("another group's move takes the key");
            withShared.Report.Passed.Should().BeFalse("no move takes a shared key, so the close waits");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task The_instance_dry_run_counts_the_keys_its_mover_moves_and_the_shared_ones_it_would_fail_on()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var space = new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix);
        space.CachesByGroup.TryAdd(kit.Group, ["c1"]);
        var shared = kit.LibraryPrefix + "c1:shared";
        space.OwnersByKey[shared] = ["c1", "c2"];
        var owned = new[] { kit.LibraryPrefix + "c1:a", kit.LibraryPrefix + "c1:bb" };
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, owned[0]), "12345");
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, owned[1]), "123");
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c2:other"), "foreign");
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, shared), "both");
        await kit.RawDst.StringSetAsync(Data(kit, RecordSide.Dst, kit.LibraryPrefix + "c1:dst"), "destination");

        using var changes = new ConnectionChanges(Array.Empty<IConnectionMultiplexer>());

        var tally = await DryRun(kit, space, MoverParts(kit, changes: changes).Sides).ScanAsync(kit.Group, Ct);

        tally.Summary().Should().Be("movable=2,ambiguous=1");
        tally.Movable.Should().Be(2, "only the source is scanned, and a key only another group owns is that group's");
        tally.Ambiguous.Should().Be(1, "the mover fails its pass on a key shared across groups");
        tally.Bytes.Should().Be(5 + 3 + owned.Sum(key => kit.Views.SourcePrefix.Length + key.Length));
        tally.Summary().Should().Be("movable=2,ambiguous=1");
        new DryRunStamp(kit.Time.GetUtcNow(), tally.Bytes, tally.Summary()).Unsettled.Should().Be("ambiguous=1", "the start waits on a key the mover cannot move");
    }

    [Fact]
    public async Task The_leaders_instance_dry_run_stores_and_reports_the_movable_keys_by_cache_and_a_later_run_with_none_clears_them()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        using var reader = new ProgressReader("group", kit.Group);
        var state = await kit.SeedAsync();
        var names = kit.Placement.Names(RecordSide.Dst);
        names.State(kit.Group).Should().Be(kit.StateKey);
        var store = new StateStore(kit.RawDst, names, new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version), null!, kit.Time);
        var fence = new LeaseFence(names.Lead(kit.Group), "leader");
        await kit.RawDst.StringSetAsync(fence.Key, fence.Token);
        var space = Space(kit);
        using var changes = new ConnectionChanges(Array.Empty<IConnectionMultiplexer>());
        var owned = new[] { kit.LibraryPrefix + "c1:a", kit.LibraryPrefix + "c1:b" };
        foreach (var key in owned)
        {
            await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, key), "v");
        }

        (await DryRun(kit, space, MoverParts(kit, changes: changes).Sides, byCache: true).RunBeforeStartAsync(store, kit.Group, state.Id, fence, Ct)).Should().BeTrue();
        var first = Totals(reader.Observe());
        var stored = await kit.RawDst.HashGetAsync(names.DryRun(kit.Group), "c1:movable");
        await kit.RawSrc.KeyDeleteAsync([.. owned.Select(key => Data(kit, RecordSide.Src, key))]);
        (await DryRun(kit, space, MoverParts(kit, changes: changes).Sides, byCache: true).RunBeforeStartAsync(store, kit.Group, state.Id, fence, Ct)).Should().BeTrue();

        first.Should().BeEquivalentTo(new Dictionary<string, double> { ["c1"] = 2 });
        stored.Should().Be((RedisValue)2);
        Totals(reader.Observe()).Should().BeEmpty("the later run found no key to move");
        (await kit.RawDst.HashExistsAsync(names.DryRun(kit.Group), "c1:movable")).Should().BeFalse();
    }

    [Fact]
    public async Task An_instance_dry_run_that_meets_an_instance_change_counts_nothing_and_is_unsettled()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var space = new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix);
        space.CachesByGroup.TryAdd(kit.Group, ["c1"]);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:a"), "v");
        var (_, sides) = MoverParts(kit, primaries: side =>
        {
            kit.Generations.Change(RecordSide.Src);
            return [kit.SrcMux.GetServer(kit.SrcMux.GetEndPoints()[0])];
        });

        var tally = await DryRun(kit, space, sides).ScanAsync(kit.Group, Ct);

        tally.Movable.Should().Be(0);
        tally.Summary().Should().Be("unavailable=1");
        new DryRunStamp(kit.Time.GetUtcNow(), tally.Bytes, tally.Summary()).Unsettled.Should().Be("unavailable=1", "a scan with no coverage on the new server is run again");
    }

    [Fact]
    public async Task The_instance_dry_run_counts_a_hash_as_movable_and_one_over_the_field_limit_as_one_its_mover_fails_on()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var space = Space(kit);
        space.Kinds["c1"] = KeyMoveKind.Hash;
        await kit.RawSrc.HashSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:h"), [new HashEntry("f", "v"), new HashEntry("g", "w")]);
        await kit.RawSrc.HashSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:wide"), [new HashEntry("a", "1"), new HashEntry("b", "2"), new HashEntry("c", "3")]);

        using var changes = new ConnectionChanges(Array.Empty<IConnectionMultiplexer>());

        var tally = await DryRun(kit, space, MoverParts(kit, changes: changes).Sides, maxHashFields: 2).ScanAsync(kit.Group, Ct);

        tally.Summary().Should().Be("movable=1,hash=1");
        tally.Movable.Should().Be(1);
        tally.HashFields.Should().Be(2);
        tally.RefusedHashes.Should().Be(1, "the copy takes no hash over the field limit");
        new DryRunStamp(kit.Time.GetUtcNow(), tally.Bytes, tally.Summary()).Unsettled.Should().Be("hash=1");
    }

    [Fact]
    public async Task An_instance_dry_run_that_meets_a_connection_change_after_a_page_stops_and_is_unsettled()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var space = Space(kit);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:a"), "v");

        // The lease is read after each page, so the change lands between the page and its check.
        var tally = await DryRun(kit, space, holdsLease: _ =>
        {
            kit.Views.Changes.Observe(RecordSide.Src);
            return true;
        }).ScanAsync(kit.Group, Ct);

        tally.Movable.Should().Be(0);
        tally.Summary().Should().Be("unavailable=1", "a scan over a connection that changed has no coverage");
    }

    [Fact]
    public async Task An_instance_dry_run_with_an_unreadable_generation_counts_nothing_and_is_unsettled()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var space = Space(kit);
        await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:a"), "v");
        kit.Generations.Unknown(RecordSide.Src, true);

        var tally = await DryRun(kit, space).ScanAsync(kit.Group, Ct);

        tally.Movable.Should().Be(0);
        tally.Summary().Should().Be("unavailable=1");
    }

    [Fact]
    public async Task An_instance_dry_run_waits_its_pace_between_pages_and_stops_at_the_page_after_a_lost_lease()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var space = Space(kit);
        for (var i = 0; i < 40; i++)
        {
            await kit.RawSrc.StringSetAsync(Data(kit, RecordSide.Src, kit.LibraryPrefix + "c1:k" + i), "v");
        }

        var leads = true;
        // A counter of its own, so a stray client event on the kit's connections cannot void the pass before its first pace.
        using var changes = new ConnectionChanges(Array.Empty<IConnectionMultiplexer>());
        var run = DryRun(kit, space, MoverParts(kit, changes: changes).Sides, holdsLease: _ => Volatile.Read(ref leads), count: 1, pace: DryRunPace).ScanAsync(kit.Group, Ct);
        await kit.Time.WaitForTimerAsync(Ct);
        var waited = run.IsCompleted;
        Volatile.Write(ref leads, false);
        kit.Time.Advance(DryRunPace);
        var tally = await run.WaitAsync(WaitBound, Ct);

        waited.Should().BeFalse("the next page waits the pace on the node's clock");
        tally.LeaseLost.Should().BeTrue("the lease is checked after each page");
        tally.Scanned.Should().BeLessThan(40);
    }

    [Fact]
    public async Task An_instance_dry_run_whose_lease_fence_moved_stores_no_stamp()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var state = await kit.SeedAsync();
        var node = Node(kit, space: Space(kit));
        using var connector = Connector(kit);
        await node.StartAsync(connector, string.Empty, null, null, Ct);
        try
        {
            (await node.HoldLeaseAsync(kit.Group)).Should().BeTrue();
            var stale = new LeaseFence(kit.Placement.Lead(kit.Group).Key, "a-token-another-node-replaced");

            var stored = await node.LeaderDryRun!(node.Runtime!.Store, kit.Group, state.Id, stale, Ct);

            stored.Should().BeFalse();
            (await kit.RawDst.HashGetAsync(kit.StateKey, StateFields.DryRun)).IsNull.Should().BeTrue("the store is fenced by the lease the pass ran under");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_mover_that_keeps_failing_raises_its_alert_once_per_run_of_failed_steps()
    {
        await using var kit = await CopyingAsync();
        var alerts = new List<string>();
        var failing = true;
        Task<StateRecord?> ReadAsync(CancellationToken cancellationToken) =>
            failing ? throw new InvalidOperationException("disposed") : Task.FromResult<StateRecord?>(null);
        using var group = GroupMover(kit, ReadAsync, (kind, _) => alerts.Add(kind));

        await group.StepAsync(true, Ct);
        await group.StepAsync(true, Ct);
        failing = false;
        await group.StepAsync(true, Ct);
        failing = true;
        await group.StepAsync(true, Ct);

        alerts.Should().Equal(InstanceGroupMover.FailedAlert, InstanceGroupMover.FailedAlert);
    }

    // A leader's group mover over the kit, as the node builds it, reading the state through readState.
    private static InstanceGroupMover GroupMover(TwoServerKit kit, Func<CancellationToken, Task<StateRecord?>> readState, Action<string, string>? report = null)
    {
        var (witness, sides) = MoverParts(kit);
        var options = new InstanceMoverOptions(new InstancePromotionOptions(InstanceWriter.FenceLife, TimeSpan.FromMilliseconds(500)));
        (InstanceMover, InstanceSweeper) Build()
        {
            var mover = new InstanceMover(kit.Group, witness, sides, MoveScan.For(new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix), kit.Group, MoveSide.Standard), readState, options, kit.AllowedRecords);
            return (mover, new InstanceSweeper(kit.Group, mover, witness, kit.Generations, readState, new InstanceSweepStore(kit.Placement.WitnessScripts(RecordSide.Dst), kit.StateKey, null, () => true)));
        }

        return new InstanceGroupMover(kit.Group, Build, report);
    }

    // Unpaced unless a row asks, so a source with many pages never waits on the fake clock.
    private static InstanceDryRun DryRun(
        TwoServerKit kit, FakeKeySpace space, InstanceMoverSides? sides = null, Func<string, bool>? holdsLease = null, int count = 500, TimeSpan? pace = null, int maxHashFields = InstancePromotionOptions.DefaultMaxHashFields, bool byCache = false) =>
        new(sides ?? MoverParts(kit).Sides, group => MoveScan.For(space, group, MoveSide.Standard), group => InstanceKeyOwners.Of(space, group), holdsLease ?? (_ => true), kit.Time, TimeSpan.FromDays(1), pace ?? TimeSpan.Zero, count, maxHashFields, byCache ? group => InstanceKeyOwners.CacheOf(space, group) : null);

    private static Dictionary<string, double> Totals(IEnumerable<(string Name, double Value, IReadOnlyDictionary<string, string?> Tags)> observed) =>
        observed.Where(m => m.Name == KeyMoveTelemetry.KeysTotalInstrument).ToDictionary(m => m.Tags["cache"]!, m => m.Value);

    private static FakeKeySpace Space(TwoServerKit kit)
    {
        var space = new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix);
        space.CachesByGroup.TryAdd(kit.Group, ["c1"]);
        return space;
    }

    private static RedisKey Data(TwoServerKit kit, RecordSide side, string logical) => kit.Placement.Names(side).WitnessRecords(side, kit.Group, logical).Effect.Data;

    private static RedisKey Marker(TwoServerKit kit, string logical) => kit.Placement.Names(RecordSide.Dst).WitnessRecords(RecordSide.Dst, kit.Group, logical).Effect.Marker;

    private static KeyMoveCache[] SetOnly(TwoServerKit kit)
    {
        var prefix = kit.LibraryPrefix;
        return [new(SetCache, kit.Group, true, false, false, null, prefix + SetCache + "*", key => prefix + key, key => key[prefix.Length..], prefix + SetCache + "*", key => prefix + key, key => key[prefix.Length..], Kind: KeyMoveKind.Set)];
    }

    private static async Task SetAllAsync(TwoServerKit kit, string field, string value)
    {
        foreach (var (database, record) in new[] { (kit.RawDst, kit.StateKey), (kit.RawSrc, kit.SrcRecord), (kit.RawDst, kit.DstRecord) })
        {
            await database.HashSetAsync(record, field, value);
        }
    }

    // A fleet of one fresh node at the flag that acknowledged the state, with no promotion running.
    private static IAdvertSource AdvertsOf(TwoServerKit kit, StateRecord state, int flag)
    {
        var adverts = Substitute.For<IAdvertSource>();
        var group = kit.Group;
        string[] tokens = ["km", $"kmg={group}", $"ca={group}:{string.Join(',', state.CacheIds)}", $"pi={group}:0", NodeAdvert.Flag(group, flag), NodeAdvert.Identity(group, new AckedIdentity(state.Ep, state.Id, state.State, state.Direction))];
        NodeAdvert[] fleet = [new("s1", TimeSpan.Zero, tokens)];
        adverts.ReadAsync(default).ReturnsForAnyArgs(fleet);
        return adverts;
    }

    private static async Task<StateRecord> AcknowledgeAsync(TwoServerKit kit)
    {
        var state = (await kit.ReadStateAsync())!;
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.AllAck, state.Id);
        return (await kit.ReadStateAsync())!;
    }

    // Copied forward, acknowledged by every node, with the source's control record of the same identity.
    private static async Task<StateRecord> CopiedAsync(TwoServerKit kit)
    {
        var seeded = await kit.SeedAsync();
        HashEntry[] fields = [new(StateFields.State, KeyMoveStates.Copied), new(StateFields.Direction, MoverPasses.Forward), new(StateFields.NPop, 1), new(StateFields.MoveId, "7"), new(StateFields.AllAck, seeded.Id)];
        await kit.RawDst.HashSetAsync(kit.StateKey, fields);
        await kit.WriteAllowedAsync();
        HashEntry[] control = [new(StateFields.Id, seeded.Id), new(StateFields.Durable, "1"), new(StateFields.RecordNPop, "1"), new(StateFields.Direction, MoverPasses.Forward), new(StateFields.State, KeyMoveStates.Copied)];
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, control);
        return (await kit.ReadStateAsync())!;
    }

    private static async Task<List<InstanceMoverStep>> StepUntilAsync(KeyMoveNode node, TwoServerKit kit, InstanceMoverStepKind kind)
    {
        var steps = new List<InstanceMoverStep>();
        for (var i = 0; i < MaxSteps; i++)
        {
            var step = (await node.StepMoverAsync(kit.Group, Ct))!;
            steps.Add(step);
            if (step.Kind == kind)
            {
                return steps;
            }
        }

        throw new InvalidOperationException($"No {kind} step in {MaxSteps}: {string.Join(", ", steps.TakeLast(5))}");
    }

    private static IRedisConnector Connector(TwoServerKit kit)
    {
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(kit.RawDst);
        connector.Version.Returns(kit.DstCapabilities.Version);
        return connector;
    }

    private static MultiplexerTopology Topology(TwoServerKit kit, RecordSide side) =>
        new(kit.Conns.Barrier(side).Multiplexer, kit.Views.Prefix(side), true, kit.SrcCapabilities.Version, 0, barrierWait: kit.Options.BarrierWait, time: kit.Time);

    private static (InstanceWitness Witness, InstanceMoverSides Sides) MoverParts(TwoServerKit kit, InstanceRollWatch? watch = null, Func<RecordSide, IReadOnlyList<IServer>>? primaries = null, IDatabase? src = null, ConnectionChanges? changes = null)
    {
        var rolls = watch ?? new InstanceRollWatch();
        var witness = new InstanceWitness(kit.Placement, side => side == RecordSide.Src ? kit.SrcCapabilities.MoveScriptsOn(src ?? kit.RawSrc, "src") : kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst"), kit.Generations, kit.Time, rolls.Report);
        var sides = new InstanceMoverSides(
            new InstanceSide(kit.Views, RecordSide.Src, kit.Placement.Names(RecordSide.Src), kit.SrcCapabilities, [kit.LibraryPrefix]),
            new InstanceSide(kit.Views, RecordSide.Dst, kit.Placement.Names(RecordSide.Dst), kit.DstCapabilities, [kit.LibraryPrefix]),
            (side, _) =>
            {
                var mux = side == RecordSide.Src ? kit.SrcMux : kit.DstMux;
                return Task.FromResult(primaries?.Invoke(side) ?? [mux.GetServer(mux.GetEndPoints()[0])]);
            },
            kit.Generations,
            changes ?? kit.Views.Changes,
            rolls);
        return (witness, sides);
    }

    private static KeyMoveNode Node(
        TwoServerKit kit,
        IReadOnlyList<KeyMoveCache>? caches = null,
        FakeKeySpace? space = null,
        IMigrationStageSource? stages = null,
        SemaphoreSlim? stepped = null,
        InstanceGateParts? gates = null,
        bool movers = true,
        Func<RecordSide, IReadOnlyList<IServer>>? primaries = null,
        Action<KeyMoveAlert>? alert = null,
        Action<Task>? markerScheduled = null,
        Func<KeyMoveStateOptions, KeyMoveStateOptions>? options = null,
        IDatabase? src = null,
        ConnectionChanges? changes = null)
    {
        var rolls = new InstanceRollWatch();
        var (witness, sides) = MoverParts(kit, rolls, primaries, src, changes);
        space ??= new FakeKeySpace(kit.LibraryPrefix, kit.LibraryPrefix);
        space.CachesByGroup.TryAdd(kit.Group, ["c1"]);
        return new(
            new KeyMoveSetup(
                [new GroupRegistration(kit.Group, true, true, ["c1"], InstanceMove: true)],
                stages ?? new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)),
                new FakeGroupFacts(),
                space,
                new FakeMoveClaim(),
                kit.LibraryPrefix)
            {
                RouterClaimKey = kit.Placement.Claim(RecordSide.Dst).Key.ToString(),
                ReplicaProbeWait = TwoServerFixture.ReplicaProbeWait,
                State = (options ?? (state => state))(kit.Options with { ExpectedReplicasPerMaster = 0 }),
                Caches = caches ?? [],
                Driver = new StageDriverOptions { StepInterval = TimeSpan.FromHours(1) },
                DriverStepped = _ => stepped?.Release(),
                Alert = raised =>
                {
                    // A loop step that failed ends with this alert and no step.
                    if (raised.Code == "step_failed")
                    {
                        stepped?.Release();
                    }

                    alert?.Invoke(raised);
                },
                MarkerSweepScheduled = markerScheduled,
            },
            kit.Time)
        {
            // The rows advance the fake clock only where they test it, so the dry run does not wait between pages.
            DryRunPace = TimeSpan.Zero,
            InstanceParts = new InstanceNodeParts(
                kit.Placement,
                kit.Views,
                kit.Conns,
                kit.Generations,
                kit.SrcCapabilities,
                kit.DstCapabilities,
                rolls,
                Topology(kit, RecordSide.Src),
                Topology(kit, RecordSide.Dst))
            {
                Movers = movers ? new InstanceMoverParts(witness, sides, changes ?? kit.Views.Changes) : null,
                Gates = gates,
            },
        };
    }

    private async Task<TwoServerKit> CopyingAsync(TwoServerKit.KitOptions? options = null)
    {
        var kit = await TwoServerKit.CreateAsync(fixture, options);
        try
        {
            var state = await kit.SeedAsync();
            (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copying) with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
            var copying = (await kit.ReadStateAsync())!;
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.MoveId, copying.Ep);
            return kit;
        }
        catch
        {
            await kit.DisposeAsync();
            throw;
        }
    }

    // Answers every reservation at once and records it.
    private sealed class RecordingPace : IMovePace
    {
        private int _moved;
        private long _owed;

        public System.Collections.Concurrent.ConcurrentQueue<(string Unit, int Keys, long Bytes)> Reserved { get; } = new();

        public int Moved => Volatile.Read(ref _moved);

        public ValueTask EvaluateAsync(string unit, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public void Owe(string unit, long bytes) => Interlocked.Add(ref _owed, bytes);

        public long TakeDebt(string unit) => Interlocked.Exchange(ref _owed, 0);

        public TimeSpan Reserve(string unit, int keys, long bytes)
        {
            Reserved.Enqueue((unit, keys, bytes));
            return TimeSpan.Zero;
        }

        public TimeSpan? Remaining(string unit) => TimeSpan.Zero;

        public void Begin(string unit)
        {
        }

        public void Observed(string unit, bool moved, TimeSpan elapsed)
        {
            if (moved)
            {
                Interlocked.Increment(ref _moved);
            }
        }
    }
}
