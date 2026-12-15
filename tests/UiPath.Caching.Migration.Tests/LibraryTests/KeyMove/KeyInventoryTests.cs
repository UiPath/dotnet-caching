using System.Globalization;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class KeyInventoryTests(RedisContainerFixture fixture)
{
    private static readonly TimeSpan WaitBound = TimeSpan.FromSeconds(30);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_inventory_counts_owned_source_keys_per_cache_with_a_zero_for_a_cache_that_holds_none()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        await kit.SetAsync(MoveSide.InPlace, "a", "k1");
        await kit.SetAsync(MoveSide.InPlace, "a", "mv2");
        await kit.SetAsync(MoveSide.InPlace, "c", "k3");
        await kit.SetAsync(MoveSide.Standard, "b", "k4");

        var inventory = (await kit.Inventory.RunAsync(kit.Group, Ct))!;

        inventory.Residue.Should().BeEquivalentTo(new Dictionary<string, long> { ["a"] = 2, ["b"] = 0 });
        inventory.Movable.Should().Be(1);
    }

    [Fact]
    public async Task A_reverse_inventory_counts_standard_keys_without_measuring_a_canary()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        using var counted = new KeyMoveMeterRecorder(KeyMoveTelemetry.CanaryKeysInstrument, kit.Group);
        kit.Space.MaxTtl["b"] = TimeSpan.FromMinutes(10);
        await kit.SetAsync(MoveSide.Standard, "b", "k1", TimeSpan.FromHours(1));
        await kit.SetAsync(MoveSide.Standard, "b", "mv2");
        await kit.SetAsync(MoveSide.InPlace, "b", "k2");
        kit.Kit.Time.Advance(TimeSpan.FromMinutes(1));
        var state = await kit.MoveToAsync("S4", "rev", 1);
        var t3 = kit.Kit.Time.GetUtcNow().ToUnixTimeMilliseconds();
        (await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, state.Id, [(StateFields.T3At, t3.ToString(CultureInfo.InvariantCulture)), (StateFields.AllAck, state.Id)], [])).Should().Be(1);

        var inventory = (await kit.Inventory.RunAsync(kit.Group, Ct))!;

        inventory.Residue["b"].Should().Be(2);
        inventory.Movable.Should().Be(1);
        KeyInventory.SourceOf(state).Should().Be(MoveSide.Standard);
        inventory.Canary.Should().BeNull();
        counted.Measured.Should().BeEmpty();
    }

    [Fact]
    public async Task The_canary_counts_keys_whose_life_says_they_were_written_after_S3_and_needs_the_time_of_S3()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        using var counted = new KeyMoveMeterRecorder(KeyMoveTelemetry.CanaryKeysInstrument, kit.Group);
        kit.Kit.Time.Advance(TimeSpan.FromDays(1));
        kit.Space.MaxTtl["a"] = TimeSpan.FromMinutes(10);
        await kit.SetAsync(MoveSide.InPlace, "a", "long", TimeSpan.FromHours(1));
        await kit.SetAsync(MoveSide.InPlace, "a", "longer", TimeSpan.FromHours(2));
        await kit.SetAsync(MoveSide.InPlace, "a", "short", TimeSpan.FromSeconds(30));
        await kit.SetAsync(MoveSide.InPlace, "a", "never");
        (await kit.Inventory.RunAsync(kit.Group, Ct))!.Canary.Should().BeNull("no S3 time, no evidence");

        var state = await kit.StateAsync();
        var t3 = kit.Kit.Time.GetUtcNow().AddMinutes(-2).ToUnixTimeMilliseconds();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, state.Id, [(StateFields.T3At, t3.ToString(CultureInfo.InvariantCulture)), (StateFields.AllAck, state.Id)], []);

        (await kit.Inventory.RunAsync(kit.Group, Ct))!.Canary.Should().Be(2, "both long-lived keys exceed the source life bound");
        counted.Measured.Select(m => m.Value).Should().Equal(2L);
        (await kit.Inventory.RunAsync(kit.Group, Ct))!.Canary.Should().Be(2);
        counted.Measured.Select(m => m.Value).Should().Equal([2L, 2L], "each pass counts its canary keys, and a pass with no evidence counts none");
    }

    [Fact]
    public async Task The_drain_report_never_passes_without_a_mover_pass_and_then_needs_nothing_movable()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = await kit.StateAsync();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, state.Id, [(StateFields.T3At, "1"), (StateFields.AllAck, state.Id)], []);
        state = await kit.StateAsync();
        await kit.SetAsync(MoveSide.InPlace, "a", "k1");

        (await new InventoryMoverStatus(kit.Inventory, kit.Kit.Time).DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse("only the mover can say its pass finished");
        (await new InventoryMoverStatus(kit.Inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(true)).DrainSettledAsync(kit.Group, state, Ct))!.Should().Match<DrainReport>(r => r.Passed && r.Residue["a"] == 1 && r.Canary == 0);
        await kit.SetAsync(MoveSide.InPlace, "a", "mv2");
        (await new InventoryMoverStatus(kit.Inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(true)).DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse("a movable key is left");
    }

    // A value the codec refuses for good (a null N does not cache, one above the cap) is dropped by a delete: it stays in the residue and is counted apart, so it does not keep the drain from passing.
    // The verdict comes from the stored length alone: no value is read.
    [Fact]
    public async Task A_droppable_value_stays_in_the_residue_is_counted_apart_does_not_block_the_drain_and_is_never_read()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = await kit.StateAsync();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, state.Id, [(StateFields.T3At, "1"), (StateFields.AllAck, state.Id)], []);
        state = await kit.StateAsync();
        var calls = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var spy = InterceptingProxy.Wrap(kit.Kit.Db, (method, _) =>
        {
            calls.Enqueue(method.Name);
            return InterceptingProxy.Proceed;
        });
        var lengths = new System.Collections.Concurrent.ConcurrentBag<long>();
        var inventory = new KeyInventory(kit.Scanner, kit.Space, kit.Kit.Store, spy, kit.Prefix, kit.Kit.Time, values: new DropsAtLength(lengths));
        var movable = await kit.SetAsync(MoveSide.InPlace, "a", "mv1");
        await kit.SetAsync(MoveSide.InPlace, "a", "mv2", value: string.Empty);
        await kit.SetAsync(MoveSide.InPlace, "a", "mv3", value: new string('x', 11));
        var status = new InventoryMoverStatus(inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(true));

        var before = (await inventory.RunAsync(kit.Group, Ct))!;
        var blocked = await status.DrainSettledAsync(kit.Group, state, Ct);
        await kit.Kit.Db.KeyDeleteAsync(kit.Prefix + movable);
        status = new InventoryMoverStatus(inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(true));
        var drained = await status.DrainSettledAsync(kit.Group, state, Ct);

        before.Should().Match<InventoryResult>(r => r.Movable == 1 && r.Droppable == 2 && r.Residue["a"] == 3);
        blocked!.Passed.Should().BeFalse("a movable key is left");
        drained!.Should().Match<DrainReport>(r => r.Passed && r.Residue["a"] == 2, "only droppable keys remain, and they are still the residue");
        calls.Should().NotContain(name => name.StartsWith("StringGet", StringComparison.Ordinal), "a value is never fetched to be classified");
        calls.Should().Contain("StringLengthAsync");
        lengths.Should().Contain([0L, 1L, 11L]);
    }

    [Fact]
    public async Task A_scan_with_no_classifier_asks_for_no_length_and_no_value()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var calls = new System.Collections.Concurrent.ConcurrentQueue<string>();
        var spy = InterceptingProxy.Wrap(kit.Kit.Db, (method, _) =>
        {
            calls.Enqueue(method.Name);
            return InterceptingProxy.Proceed;
        });
        var inventory = new KeyInventory(kit.Scanner, kit.Space, kit.Kit.Store, spy, kit.Prefix, kit.Kit.Time);
        await kit.SetAsync(MoveSide.InPlace, "a", "mv1");

        (await inventory.RunAsync(kit.Group, Ct))!.Residue["a"].Should().Be(1);

        calls.Should().NotContain(name => name.StartsWith("StringGet", StringComparison.Ordinal) || name.StartsWith("StringLength", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Drain_confirmation_requires_an_inventory_started_after_the_replica_lag_window()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = await kit.StateAsync();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, state.Id, [(StateFields.T3At, "1"), (StateFields.AllAck, state.Id)], []);
        state = await kit.StateAsync();
        await kit.SetAsync(MoveSide.InPlace, "a", "k1");
        var clean = true;
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(clean), TimeSpan.FromSeconds(10));

        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse("the passes were just seen");
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(9));
        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse("not a replica lag yet");
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(2));
        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeTrue("the inventory cached before the wait is not the confirmation, and a fresh one agrees");

        clean = false;
        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse();
        clean = true;
        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse("the wait starts again when the passes stop being clean");
    }

    [Fact]
    public async Task A_new_state_id_restarts_confirmation_when_the_mover_stays_clean()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = (await kit.StateAsync()) with { Direction = "rev" };
        var wait = TimeSpan.FromSeconds(10);
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(true), wait);

        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse();
        kit.Kit.Time.Advance(wait);
        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeTrue();

        var next = state with { Id = "next" };
        (await status.DrainSettledAsync(kit.Group, next, Ct))!.Passed.Should().BeFalse();
        kit.Kit.Time.Advance(wait - TimeSpan.FromSeconds(1));
        (await status.DrainSettledAsync(kit.Group, next, Ct))!.Passed.Should().BeFalse();
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(1));
        (await status.DrainSettledAsync(kit.Group, next, Ct))!.Passed.Should().BeTrue();
    }

    [Fact]
    public async Task Changed_evidence_restarts_the_wait_and_invalidates_the_previous_inventory()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = await kit.StateAsync();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, state.Id, [(StateFields.T3At, "1"), (StateFields.AllAck, state.Id)], []);
        state = await kit.StateAsync();
        await kit.SetAsync(MoveSide.InPlace, "a", "k1");
        string? evidence = "topology-one";
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time, null, TimeSpan.FromSeconds(10), (_, _, _) => Task.FromResult<string?>(evidence));

        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse("the passes were just seen");
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(9));
        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse("not a replica lag yet");

        // A primary joined and finished its pass between two looks: the passes are the same as far as the count of a clean group goes, but they are not the ones the wait began for.
        evidence = "topology-two";
        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse("the evidence changed, so the wait begins again");
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(2));
        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse("only two seconds since the new evidence, though eleven since the first");
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(9));
        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeTrue("a replica lag after the new evidence was first seen");

        evidence = null;
        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse("no evidence");
    }

    [Fact]
    public async Task A_forward_report_is_null_without_the_time_of_S3_and_the_residue_inventory_still_answers()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        await kit.SetAsync(MoveSide.InPlace, "b", "k1");
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time);

        var state = await kit.StateAsync();
        (await status.DrainAsync(kit.Group, state, Ct)).Should().BeNull();
        status.Unread(kit.Group).Should().BeFalse("a forward inventory before S3 cannot report, so none starts for the drain");
        (await status.ResidueSettledAsync(kit.Group, state, Ct))!["b"].Should().Be(1);
    }

    [Fact]
    public async Task A_reverse_report_in_copying_back_starts_no_scan_before_the_time_of_S3()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        await kit.SetAsync(MoveSide.Standard, "b", "k1");
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time);
        var state = (await kit.StateAsync()) with { Direction = "rev", State = KeyMoveStates.Copying };

        (await status.DrainAsync(kit.Group, state, Ct)).Should().BeNull();
        status.Unread(kit.Group).Should().BeFalse("a reverse scan begun before T3 is no evidence once T3 is stamped");

        var acknowledged = state with { AllAck = state.Id, Values = new Dictionary<string, string> { [StateFields.T3At] = "1" } };
        (await status.DrainSettledAsync(kit.Group, acknowledged, Ct))!.Residue["b"].Should().Be(1);
        (await status.DrainSettledAsync(kit.Group, state with { State = KeyMoveStates.Copied, AllAck = state.Id }, Ct)).Should().NotBeNull("the reverse drain after copying back needs no T3");
    }

    [Fact]
    public async Task A_reverse_report_in_copied_back_starts_no_scan_before_the_acknowledgement_and_scans_once_after_it()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        await kit.SetAsync(MoveSide.Standard, "b", "k1");
        var scans = 0;
        kit.Space.OnOwnerOf = _ => scans++;
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time);
        var state = (await kit.StateAsync()) with { Direction = "rev", State = KeyMoveStates.Copied, AllAck = "copying-back" };

        (await status.DrainAsync(kit.Group, state, Ct)).Should().BeNull();
        status.Unread(kit.Group).Should().BeFalse("the acknowledgement brings back the time of S3, which changes what a scan counts for");

        var acknowledged = state with { AllAck = state.Id, Values = new Dictionary<string, string> { [StateFields.T3At] = "1" } };
        (await status.DrainSettledAsync(kit.Group, acknowledged, Ct))!.Residue["b"].Should().Be(1);
        (await status.DrainSettledAsync(kit.Group, acknowledged, Ct))!.Residue["b"].Should().Be(1);
        scans.Should().Be(1, "one scan begun after the acknowledgement serves the release");
    }

    [Fact]
    public async Task A_time_of_S3_that_no_acknowledgement_of_the_current_identity_stands_behind_is_no_time()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        kit.Space.MaxTtl["a"] = TimeSpan.FromMinutes(10);
        var state = await kit.StateAsync();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, state.Id, [(StateFields.T3At, "1"), (StateFields.AllAck, "an-older-identity")], []);

        (await kit.Inventory.RunAsync(kit.Group, Ct))!.Canary.Should().BeNull("the time is an older move's");
    }

    [Fact]
    public async Task The_drain_report_reuses_one_inventory_for_thirty_seconds_and_asks_the_mover_first()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = await kit.StateAsync();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, state.Id, [(StateFields.T3At, "1"), (StateFields.AllAck, state.Id)], []);
        state = await kit.StateAsync();
        await kit.SetAsync(MoveSide.InPlace, "a", "k1");
        var events = new List<string>();
        kit.Space.OnOwnerOf = _ => events.Add("scan");
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time, (_, _, _) =>
        {
            events.Add("mover");
            return Task.FromResult(false);
        });

        await status.DrainSettledAsync(kit.Group, state, Ct);
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(1));
        await status.DrainSettledAsync(kit.Group, state, Ct);
        events.Count(e => e == "scan").Should().Be(1, "the second report reuses the inventory");
        events[0].Should().Be("mover");
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(31));
        await status.DrainSettledAsync(kit.Group, state, Ct);

        events.Count(e => e == "scan").Should().Be(2);
    }

    [Fact]
    public async Task An_inventory_that_ran_longer_than_the_reuse_window_is_reused_from_its_end_and_not_started_again_on_the_next_step()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = (await kit.StateAsync()) with { Direction = "rev" };
        await kit.SetAsync(MoveSide.Standard, "b", "k1");
        var scans = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            scans++;
            kit.Kit.Time.Advance(InventoryMoverStatus.ReuseFor + TimeSpan.FromSeconds(10));
        };
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(true));

        await status.DrainSettledAsync(kit.Group, state, Ct);
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(2));
        await status.DrainSettledAsync(kit.Group, state, Ct);
        scans.Should().Be(1, "a scan of a large key space outlasts the reuse window, and the next step must not start it again at once");
        kit.Kit.Time.Advance(InventoryMoverStatus.ReuseFor);
        await status.DrainSettledAsync(kit.Group, state, Ct);

        scans.Should().Be(2);
    }

    [Theory]
    [InlineData("fwd")]
    [InlineData("rev")]
    public async Task Before_the_mover_finished_its_pass_an_inventory_waits_four_times_as_long_as_it_took_so_the_scans_leave_the_server_to_the_mover(string direction)
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = Acknowledged(await kit.StateAsync(), KeyMoveStates.Copying, direction);
        await kit.SetAsync(direction == "fwd" ? MoveSide.InPlace : MoveSide.Standard, "b", "k1");
        var took = InventoryMoverStatus.ReuseFor + TimeSpan.FromSeconds(10);
        var scans = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            scans++;
            kit.Kit.Time.Advance(took);
        };
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(false));

        await status.DrainSettledAsync(kit.Group, state, Ct);
        kit.Kit.Time.Advance(InventoryMoverStatus.ReuseFor + TimeSpan.FromSeconds(2));
        await status.DrainSettledAsync(kit.Group, state, Ct);
        scans.Should().Be(1, "while the mover copies, a scan of 40 s is not run again 30 s after its end");
        kit.Kit.Time.Advance((took * 4) - InventoryMoverStatus.ReuseFor - TimeSpan.FromSeconds(3));
        await status.DrainSettledAsync(kit.Group, state, Ct);
        scans.Should().Be(1, "nor a second before four times its length has passed");
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(1));
        await status.DrainSettledAsync(kit.Group, state, Ct);

        scans.Should().Be(2, "the canary is still watched while the mover copies");
    }

    [Theory]
    [InlineData("fwd")]
    [InlineData("rev")]
    public async Task In_copied_an_inventory_is_run_again_thirty_seconds_after_its_end_however_long_it_took_as_the_close_reads_it(string direction)
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = Acknowledged(await kit.StateAsync(), KeyMoveStates.Copied, direction);
        await kit.SetAsync(direction == "fwd" ? MoveSide.InPlace : MoveSide.Standard, "b", "k1");
        var scans = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            scans++;
            kit.Kit.Time.Advance(InventoryMoverStatus.ReuseFor + TimeSpan.FromSeconds(10));
        };
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(false));

        await status.DrainSettledAsync(kit.Group, state, Ct);
        kit.Kit.Time.Advance(InventoryMoverStatus.ReuseFor - TimeSpan.FromSeconds(1));
        await status.DrainSettledAsync(kit.Group, state, Ct);
        scans.Should().Be(1);
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(1));
        await status.DrainSettledAsync(kit.Group, state, Ct);

        scans.Should().Be(2, "no mover pass competes after copying, and the close reads this scan");
    }

    [Fact]
    public async Task Before_the_pass_the_wait_after_a_long_inventory_ends_after_five_minutes_so_a_canary_write_is_seen_within_them()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = Acknowledged(await kit.StateAsync(), KeyMoveStates.Copying, "rev");
        await kit.SetAsync(MoveSide.Standard, "b", "k1");
        var scans = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            scans++;
            kit.Kit.Time.Advance(TimeSpan.FromSeconds(100));
        };
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(false));

        await status.DrainSettledAsync(kit.Group, state, Ct);
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(299));
        await status.DrainSettledAsync(kit.Group, state, Ct);
        scans.Should().Be(1);
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(1));
        await status.DrainSettledAsync(kit.Group, state, Ct);

        scans.Should().Be(2, "a scan of 100 s waits 5 minutes, not four times its length");
    }

    [Fact]
    public async Task A_new_state_id_rescans_at_once_though_a_long_scan_spaced_the_last_one()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = Acknowledged(await kit.StateAsync(), KeyMoveStates.Copying, "rev");
        await kit.SetAsync(MoveSide.Standard, "b", "k1");
        var scans = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            scans++;
            kit.Kit.Time.Advance(InventoryMoverStatus.ReuseFor + TimeSpan.FromSeconds(10));
        };
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(false));

        await status.DrainSettledAsync(kit.Group, state, Ct);
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(1));
        await status.DrainSettledAsync(kit.Group, state with { Id = "next", AllAck = "next" }, Ct);

        scans.Should().Be(2, "a scan of another state is no evidence, however long the spacing after it");
    }

    [Fact]
    public async Task The_residue_read_runs_the_inventory_again_thirty_seconds_after_its_end_while_the_drain_check_waits_longer()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = Acknowledged(await kit.StateAsync(), KeyMoveStates.Copying, "rev");
        await kit.SetAsync(MoveSide.Standard, "b", "k1");
        var scans = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            scans++;
            kit.Kit.Time.Advance(InventoryMoverStatus.ReuseFor + TimeSpan.FromSeconds(10));
        };
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(false));

        await status.DrainSettledAsync(kit.Group, state, Ct);
        kit.Kit.Time.Advance(InventoryMoverStatus.ReuseFor);
        await status.DrainSettledAsync(kit.Group, state, Ct);
        scans.Should().Be(1, "the drain check spaces the scan of 40 s while the mover copies");
        await status.ResidueSettledAsync(kit.Group, state, Ct);

        scans.Should().Be(2, "the residue read keeps the 30 s window");
    }

    [Fact]
    public async Task A_held_inventory_waits_for_a_pending_confirmation_so_a_long_drain_takes_two_scans_and_not_three()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = await ConfirmableStateAsync(kit);
        var scans = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            scans++;
            kit.Kit.Time.Advance(TimeSpan.FromMinutes(60));
        };
        var clean = false;
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(clean), TimeSpan.FromSeconds(30));

        await status.DrainSettledAsync(kit.Group, state, Ct);
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(2));
        await status.DrainSettledAsync(kit.Group, state, Ct);
        clean = true;
        DrainReport? report = null;
        for (var step = 0; step < 50 && report?.Passed != true; step++)
        {
            kit.Kit.Time.Advance(TimeSpan.FromSeconds(2));
            report = await status.DrainSettledAsync(kit.Group, state, Ct);
        }

        report!.Passed.Should().BeTrue();
        scans.Should().Be(2, "the first scan is held until a scan begun now can confirm, so its reuse window does not start a scan that cannot");
    }

    [Fact]
    public async Task A_scan_that_began_before_the_confirmation_time_does_not_confirm_though_it_ended_after_it()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = await ConfirmableStateAsync(kit);
        var scans = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            scans++;
            kit.Kit.Time.Advance(TimeSpan.FromMinutes(60));
        };

        // A scan's key reads wait until the drain that started it has returned, so no scan can finish inside that drain and be read by it.
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = InterceptingProxy.Wrap(kit.Kit.Db, (method, args) => method.Name != nameof(IDatabase.KeyTypeAsync)
            ? InterceptingProxy.Proceed
            : hold.Task.ContinueWith(_ => kit.Kit.Db.KeyTypeAsync((RedisKey)args[0]!, (CommandFlags)args[1]!), TaskScheduler.Default).Unwrap());
        var inventory = new KeyInventory(kit.Scanner, kit.Space, kit.Kit.Store, held, kit.Prefix, kit.Kit.Time);
        var status = new InventoryMoverStatus(inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(true), TimeSpan.FromSeconds(30));

        (await status.DrainAsync(kit.Group, state, Ct)).Should().BeNull("no scan has finished");
        hold.SetResult();
        await status.Flight(kit.Group).WaitAsync(WaitBound, Ct);
        hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        (await status.DrainAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse("the scan began inside the replica lag window");
        hold.SetResult();
        await status.Flight(kit.Group).WaitAsync(WaitBound, Ct);
        (await status.DrainAsync(kit.Group, state, Ct))!.Passed.Should().BeTrue();
        scans.Should().Be(2);
    }

    [Fact]
    public async Task The_drain_report_never_waits_for_a_running_inventory()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = await ConfirmableStateAsync(kit);
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stalled = InterceptingProxy.Wrap(kit.Kit.Db, (method, _) =>
        {
            if (method.Name != nameof(IDatabase.KeyTypeAsync))
            {
                return InterceptingProxy.Proceed;
            }

            reached.TrySetResult();
            return release.Task.ContinueWith(_ => RedisType.String, TaskScheduler.Default);
        });
        var inventory = new KeyInventory(kit.Scanner, kit.Space, kit.Kit.Store, stalled, kit.Prefix, kit.Kit.Time);
        var status = new InventoryMoverStatus(inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(true));

        try
        {
            var drain = status.DrainAsync(kit.Group, state, Ct);
            await reached.Task;

            drain.IsCompleted.Should().BeTrue("the step reads the last finished inventory and leaves the running one alone");
            (await drain).Should().BeNull("no inventory has finished");
            (await status.DrainAsync(kit.Group, state, Ct)).Should().BeNull("the inventory is still running");
            status.Flight(kit.Group).IsCompleted.Should().BeFalse();
        }
        finally
        {
            release.TrySetResult();
        }

        await status.Flight(kit.Group);
        (await status.DrainAsync(kit.Group, state, Ct))!.Passed.Should().BeTrue();
    }

    [Fact]
    public async Task A_running_inventory_is_cancelled_once_the_state_moves_on()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = await ConfirmableStateAsync(kit);
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stalled = InterceptingProxy.Wrap(kit.Kit.Db, (method, _) =>
        {
            if (method.Name != nameof(IDatabase.KeyTypeAsync))
            {
                return InterceptingProxy.Proceed;
            }

            reached.TrySetResult();
            return release.Task.ContinueWith(_ => RedisType.String, TaskScheduler.Default);
        });
        var status = new InventoryMoverStatus(new KeyInventory(kit.Scanner, kit.Space, kit.Kit.Store, stalled, kit.Prefix, kit.Kit.Time), kit.Kit.Time);
        (await status.ResidueInventoryAsync(kit.Group, state, Ct)).Should().BeNull();
        await reached.Task;
        var old = status.Flight(kit.Group);

        (await status.ResidueInventoryAsync(kit.Group, state with { Id = "next" }, Ct)).Should().BeNull();
        release.TrySetResult();
        await Task.WhenAny(old);

        old.IsCanceled.Should().BeTrue("a scan for a state the group left is no evidence any more");
    }

    [Fact]
    public async Task Acknowledging_the_same_state_id_rescans_inside_the_reuse_window()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = await kit.StateAsync();
        kit.Space.MaxTtl["a"] = TimeSpan.FromMinutes(10);
        await kit.SetAsync(MoveSide.InPlace, "a", "long", TimeSpan.FromHours(1));
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time);

        (await status.DrainSettledAsync(kit.Group, state, Ct)).Should().BeNull();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, state.Id, [(StateFields.T3At, "1"), (StateFields.AllAck, state.Id)], []);
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(1));

        var acknowledged = await kit.StateAsync();
        acknowledged.Id.Should().Be(state.Id);
        var report = await status.DrainSettledAsync(kit.Group, acknowledged, Ct);
        report.Should().Match<DrainReport>(r => r.Canary == 1);
    }

    [Fact]
    public async Task Changing_direction_rescans_the_new_source_inside_the_reuse_window()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = await kit.StateAsync();
        state = state with { AllAck = state.Id, Values = new Dictionary<string, string> { [StateFields.T3At] = "1" } };
        await kit.SetAsync(MoveSide.InPlace, "a", "in-place");
        await kit.SetAsync(MoveSide.Standard, "b", "standard");
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time);

        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Residue["a"].Should().Be(1);
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(1));

        var reversed = await status.DrainSettledAsync(kit.Group, state with { Direction = "rev" }, Ct);
        reversed!.Residue.Should().BeEquivalentTo(new Dictionary<string, long> { ["a"] = 0, ["b"] = 1 });
    }

    [Fact]
    public async Task Changing_state_id_rescans_the_same_source_inside_the_reuse_window()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = (await kit.StateAsync()) with { Direction = "rev" };
        await kit.SetAsync(MoveSide.Standard, "b", "first");
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time);

        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Residue["b"].Should().Be(1);
        await kit.SetAsync(MoveSide.Standard, "b", "second");
        kit.Kit.Time.Advance(TimeSpan.FromSeconds(1));

        var next = await status.DrainSettledAsync(kit.Group, state with { Id = "next" }, Ct);
        next!.Residue["b"].Should().Be(2);
    }

    [Fact]
    public async Task A_inventory_that_fails_on_Redis_is_no_evidence_for_the_drain_or_the_residue()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = await kit.StateAsync();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, state.Id, [(StateFields.T3At, "1"), (StateFields.AllAck, state.Id)], []);
        state = await kit.StateAsync();
        var readable = kit.Kit.Topology.Layout;
        kit.Kit.Topology.Layout = (_, _) => throw new RedisException("the topology is unreadable");
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time);

        (await status.DrainSettledAsync(kit.Group, state, Ct)).Should().BeNull();
        (await status.ResidueSettledAsync(kit.Group, state, Ct)).Should().BeNull();

        kit.Kit.Topology.Layout = readable;
        (await status.ResidueSettledAsync(kit.Group, state, Ct)).Should().NotBeNull("a failed inventory frees its slot, so the next read scans again");
    }

    [Fact]
    public async Task A_completed_mover_pass_with_only_invalid_mappings_left_cannot_confirm_the_drain()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var state = await kit.StateAsync();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, state.Id, [(StateFields.T3At, "1"), (StateFields.AllAck, state.Id)], []);
        state = await kit.StateAsync();
        kit.Space.InvalidDestination = k => k.Contains(":bad", StringComparison.Ordinal);
        var status = new InventoryMoverStatus(kit.Inventory, kit.Kit.Time, (_, _, _) => Task.FromResult(true));
        await kit.SetAsync(MoveSide.InPlace, "a", "skipped-class");

        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeTrue("a key in an accepted skip class does not block");
        await kit.SetAsync(MoveSide.InPlace, "a", "bad1");
        kit.Kit.Time.Advance(InventoryMoverStatus.ReuseFor + TimeSpan.FromSeconds(1));

        var inventory = (await kit.Inventory.RunAsync(kit.Group, Ct))!;
        inventory.InvalidMapping.Should().Be(1);
        inventory.Movable.Should().Be(0, "nothing is movable, and the mover pass is complete");
        (await status.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse("an invalid mapping is a defect, not a skip class");
    }

    private static async Task<StateRecord> ConfirmableStateAsync(DataOpsKit kit)
    {
        var state = await kit.StateAsync();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, state.Id, [(StateFields.T3At, "1"), (StateFields.AllAck, state.Id)], []);
        await kit.SetAsync(MoveSide.InPlace, "a", "k1");
        return await kit.StateAsync();
    }

    private static StateRecord Acknowledged(StateRecord state, string at, string direction) =>
        state with { State = at, Direction = direction, AllAck = state.Id, Values = new Dictionary<string, string> { [StateFields.T3At] = "1" } };

    private sealed class DropsAtLength(System.Collections.Concurrent.ConcurrentBag<long> seen) : IValueClassifier
    {
        public bool IsDroppable(string cacheId, MoveSide side, long length)
        {
            seen.Add(length);
            return length == 0 || length > 10;
        }
    }
}
