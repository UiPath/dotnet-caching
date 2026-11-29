using UiPath.Caching.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests.KeyMove;

// The leader's loop over a real state store.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StageDriverWalkTests(RedisContainerFixture fixture)
{
    [Fact]
    public async Task A_jump_from_2_to_5_walks_S1_and_S3_waits_for_copied_then_S4_then_waits_for_the_consent_then_closes()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();

        var preparing = await kit.StepUntilAsync("S1");
        preparing.MoveId.Should().Be(preparing.Ep, "X1 writes moveId");

        var copying = await kit.StepUntilAsync("S3");
        copying.NPop.Should().Be(1);
        kit.Data.Calls.Should().Contain("count");
        await kit.StepAsync();
        (await kit.StateAsync()).AllAck.Should().Be(copying.Id, "every fresh node acknowledged S3, which the leader stores once");
        for (var n = 0; n < 5; n++)
        {
            await kit.StepAsync();
        }

        (await kit.StateAsync()).State.Should().Be("S3", "DRAINED does not hold yet");
        kit.Alerts.Should().Contain(("stage_pending", "copied:drain.confirming_pass,drain.skipped_accounted"));

        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
        kit.Mover.Inventory = new Dictionary<string, long> { ["a"] = 0 };
        var copied = await kit.StepUntilAsync("S4");
        copied.Should().Match<StateRecord>(s => s.Residue!["a"] == 0 && s.Field(StateFields.CopiedAt).Length > 0);

        for (var n = 0; n < 6; n++)
        {
            await kit.StepAsync(TimeSpan.FromSeconds(30));
        }

        (await kit.StateAsync()).State.Should().Be("S4", "X5 needs the stored consent");
        kit.Alerts.Should().Contain(("close_pending", "close.consent:no_consent"));

        (await kit.Commands.ApproveAsync(kit.Group, ApprovalKinds.Close, "residue acknowledged, old code deployed", "op", CancellationToken.None)).Should().Be(ApproveResult.Stored);
        var done = await kit.StepUntilAsync("S5", advance: TimeSpan.FromSeconds(30));
        done.Field(StateFields.DoneAt).Should().NotBeEmpty();
    }

    [Fact]
    public async Task A_forced_close_counts_soak_and_canary_once_after_a_lost_fence_and_a_wait()
    {
        var options = new StageDriverOptions
        {
            UpgradeHold = TimeSpan.Zero,
            AckStable = TimeSpan.Zero,
            CloseConfirm = TimeSpan.Zero,
            CopiedSoak = TimeSpan.FromDays(1),
        };
        await using var kit = await DriverKit.CreateAsync(fixture, options: options);
        using var overrides = new KeyMoveMeterRecorder("cache.keymove.gate_overrides", kit.Group);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S3");
        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
        var copied = await kit.StepUntilAsync("S4");
        kit.Mover.Report = FakeMoverStatus.Drained(1, ("a", 0));
        (await kit.Commands.ApproveAsync(kit.Group, ApprovalKinds.CloseForce, ApprovalKinds.ConfirmTexts[ApprovalKinds.CloseForce], "op", CancellationToken.None)).Should().Be(ApproveResult.Stored);
        kit.Fence = new LeaseFence(kit.Kit.Names.Lead(kit.Group), "stale");

        var refused = await kit.StepAsync();

        refused!.Result!.Outcome.Should().Be(TransitionOutcome.LeaseLost);
        (await kit.StateAsync()).Id.Should().Be(copied.Id);
        kit.Alerts.Should().Contain(("gate_override", "close.soak,close.canary"));
        overrides.Measured.Should().BeEmpty();

        kit.Fence = null;
        kit.Fleet.Nodes[1].Acks = false;
        (await kit.StepAsync())!.Plan.Kind.Should().Be(StepKind.None);
        overrides.Measured.Should().BeEmpty();
        kit.Fleet.Nodes[1].Acks = true;

        (await kit.StepAsync())!.Result!.Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S5" && s.Durable);
        await kit.StepAsync();

        overrides.Measured.Select(m => (m.Value, Group: m.Tags["group"], Gate: m.Tags["gate"])).Should().Equal(
            (1L, kit.Group, "close.soak"), (1L, kit.Group, "close.canary"));
    }

    [Fact]
    public async Task A_forced_start_counts_the_memory_gate_once()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        using var overrides = new KeyMoveMeterRecorder("cache.keymove.gate_overrides", kit.Group);
        await kit.PrepareAsync();
        kit.Facts.Fits = false;
        (await kit.Commands.ApproveAsync(kit.Group, ApprovalKinds.StartMemory, "headroom accepted", "op", CancellationToken.None)).Should().Be(ApproveResult.Stored);

        await kit.StepUntilAsync("S1");
        await kit.StepAsync();

        kit.Alerts.Should().Contain(("gate_override", ApprovalKinds.StartMemory));
        overrides.Measured.Select(m => (m.Value, Gate: m.Tags["gate"])).Should().Equal((1L, "start.memory_headroom"));
    }

    [Fact]
    public async Task X1_tells_the_facts_that_a_start_was_taken_once_and_no_other_step_does()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        kit.Facts.Started.Should().BeEmpty();

        kit.Facts.Evidence.AddRange(["f:e1", "n:e2"]);
        await kit.StepUntilAsync("S1");
        var s3 = await kit.StepUntilAsync("S3");

        kit.Facts.Started.Should().Equal(kit.Group);
        s3.Field(StateFields.Attested).Should().Be("f:e1,n:e2", "the Start recorded the evidence it consumed, fenced, in the state");
    }

    [Fact]
    public async Task The_acknowledgement_of_S3_stores_the_time_of_S3_with_it_and_the_acknowledgement_of_any_other_state_stores_none()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        var preparing = await kit.StepUntilAsync("S1");
        await kit.StepAsync();
        var acked = await kit.StateAsync();
        acked.AllAck.Should().Be(preparing.Id);
        acked.Field(StateFields.T3At).Should().BeEmpty("S1 is not S3");

        var copying = await kit.StepUntilAsync("S3");
        await kit.StepAsync();

        var s3 = await kit.StateAsync();
        s3.AllAck.Should().Be(copying.Id);
        long.Parse(s3.Field(StateFields.T3At), System.Globalization.CultureInfo.InvariantCulture).Should().BeGreaterThan(0, "the time of the S3 acknowledgement is stored with it");
    }

    [Fact]
    public async Task A_group_with_a_NoOrigin_cache_visits_S2_and_X3_waits_for_every_fresh_node_to_ack_the_switching()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.NoOrigin = true;
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");

        kit.Fleet.Nodes[1].Acks = false;
        for (var n = 0; n < 6; n++)
        {
            await kit.StepAsync();
        }

        (await kit.StateAsync()).State.Should().Be("S1", "n2 has not acked S1, so there is no S2");
        kit.Alerts.Should().Contain(("stage_pending", "ack:n2"));
        kit.Fleet.Nodes[1].Acks = true;
        await kit.StepUntilAsync("S2");

        kit.Fleet.Nodes[0].Acks = false;
        for (var n = 0; n < 6; n++)
        {
            await kit.StepAsync();
        }

        (await kit.StateAsync()).State.Should().Be("S2", "the S2 barrier waits for the ack of the freeze identity");
        kit.Fleet.Nodes[0].Acks = true;
        (await kit.StepUntilAsync("S3")).NPop.Should().Be(1);
    }

    [Fact]
    public async Task A_lapsed_node_is_not_waited_for_because_only_fresh_adverts_count()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        kit.Facts.NoOrigin = true;
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Fleet.Nodes[1].Acks = false;
        kit.Fleet.Nodes[1].Age = TimeSpan.FromSeconds(7);

        await kit.StepUntilAsync("S2");
    }

    [Fact]
    public async Task X3_deletes_a_junk_standard_key_then_counts_again_and_waits_while_one_remains()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Data.PurgeWorks = false;
        kit.Data.Standard = 4;

        for (var n = 0; n < 4; n++)
        {
            await kit.StepAsync();
        }

        (await kit.StateAsync()).State.Should().Be("S1");
        kit.Data.Calls.Should().Contain("purge_n");
        kit.Alerts.Should().Contain(("stage_pending", "standard_keys_remain"));

        kit.Data.PurgeWorks = true;
        await kit.StepUntilAsync("S3");
        kit.Data.Standard.Should().Be(0);
    }

    [Fact]
    public async Task Foreign_standard_keys_hold_the_transition_without_triggering_purge()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Data.Blocked = true;

        for (var step = 0; step < 4; step++)
        {
            await kit.StepAsync();
        }

        (await kit.StateAsync()).State.Should().Be("S1");
        kit.Alerts.Should().Contain(("stage_pending", "standard_keys_remain"));
        kit.Data.Calls.Should().NotContain("purge_n");

        kit.Data.Blocked = false;
        await kit.StepUntilAsync("S3");
    }

    [Fact]
    public async Task The_library_never_advances_without_the_flag_and_a_pod_without_a_view_blocks_the_start()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        kit.Fleet.All(n => n.Fl = 2);
        for (var n = 0; n < 15; n++)
        {
            await kit.StepAsync();
        }

        (await kit.StateAsync()).State.Should().Be("S0");

        kit.Fleet.All(n => n.Fl = 5);
        kit.Fleet.Nodes[1].Fl = null;
        for (var n = 0; n < 15; n++)
        {
            await kit.StepAsync();
        }

        (await kit.StateAsync()).State.Should().Be("S0", "a pod that has not read the flag blocks forward");

        kit.Fleet.Nodes[1].Fl = 3;
        await kit.StepUntilAsync("S3");
        kit.Mover.Report = FakeMoverStatus.Drained();
        for (var n = 0; n < 5; n++)
        {
            await kit.StepAsync();
        }

        (await kit.StateAsync()).State.Should().Be("S3", "the views are at 3, so S3 is the most the flag asks");
    }

    [Fact]
    public async Task Pods_with_different_views_move_only_to_the_lowest_stage_they_all_show()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        kit.Fleet.Nodes[0].Fl = 5;
        kit.Fleet.Nodes[1].Fl = 3;
        await kit.StepUntilAsync("S3");
        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));

        for (var n = 0; n < 6; n++)
        {
            await kit.StepAsync();
        }

        (await kit.StateAsync()).State.Should().Be("S3", "the min rule: one pod still shows 3");
        kit.Fleet.Nodes[1].Fl = 4;
        await kit.StepUntilAsync("S4");
    }

    [Fact]
    public async Task X1_is_refused_with_the_failing_gate_named_and_goes_ahead_when_it_clears()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        kit.Fleet.Nodes[1].Km = false;

        for (var n = 0; n < 3; n++)
        {
            await kit.StepAsync();
        }

        (await kit.StateAsync()).State.Should().Be("S0");
        kit.Alerts.Should().Contain(("start_blocked", "start.km_support:n2"));
        kit.Alerts.Count(a => a.Code == "start_blocked").Should().Be(1, "an alert is raised on the edge, not every step");

        kit.Fleet.Nodes[1].Km = true;
        await kit.StepUntilAsync("S1");
    }

    [Fact]
    public async Task X1_is_refused_while_a_standard_key_exists_and_the_leader_never_deletes_it_by_itself()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        kit.Data.Standard = 2;

        for (var n = 0; n < 3; n++)
        {
            await kit.StepAsync();
        }

        (await kit.StateAsync()).State.Should().Be("S0");
        kit.Alerts.Should().Contain(("start_blocked", "start.standard_empty:standard_keys:2"));
        kit.Data.Calls.Should().NotContain("purge_n");
    }

    [Fact]
    public async Task X1_is_refused_when_the_server_fails_the_protocol_probe_for_the_eviction_policy()
    {
        await using var kit = await DriverKit.CreateAsync(fixture, state: new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0 });
        await kit.PrepareAsync();
        kit.Kit.Topology.Probe = _ => new MasterProbe(0, "allkeys-lru");

        await kit.StepAsync();

        (await kit.StateAsync()).State.Should().Be("S0");
        kit.Alerts.Should().Contain(("start_blocked", "start.server_preflight:eviction_policy"));
        await kit.Commands.ApproveAsync(kit.Group, ApprovalKinds.ControlRecordsEvictable, "records may be evicted", "op", CancellationToken.None);
        await kit.StepUntilAsync("S1");
    }

    [Fact]
    public async Task A_node_that_loses_the_lease_writes_nothing()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        kit.HoldsLease = false;

        (await kit.StepAsync()).Should().BeNull();

        (await kit.StateAsync()).State.Should().Be("S0");
    }

    [Fact]
    public async Task A_wait_is_stored_with_the_time_it_was_first_seen_and_cleared_by_the_next_step_taken()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S3");
        await kit.StepAsync();

        await kit.StepAsync();
        var waiting = await kit.StateAsync();
        var since = waiting.Field(StateFields.BlockedAt);
        waiting.Field(StateFields.Blocked).Should().Be("stage_pending:copied:drain.confirming_pass,drain.skipped_accounted");
        long.Parse(since, System.Globalization.CultureInfo.InvariantCulture).Should().BeLessThan(kit.Kit.Time.GetUtcNow().ToUnixTimeMilliseconds());
        await kit.StepAsync(TimeSpan.FromSeconds(30));
        (await kit.StateAsync()).Field(StateFields.BlockedAt).Should().Be(since, "the same reasons keep the time they were first seen");

        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
        kit.Mover.Inventory = new Dictionary<string, long> { ["a"] = 0 };
        var copied = await kit.StepUntilAsync("S4");
        copied.FieldNames.Should().NotContain([StateFields.Blocked, StateFields.BlockedAt]);

        await kit.StepAsync(TimeSpan.FromSeconds(30));
        (await kit.StateAsync()).Field(StateFields.Blocked).Split('\n').Should().ContainSingle(r => r.StartsWith("close_pending:", StringComparison.Ordinal) && r.Contains("close.consent:no_consent", StringComparison.Ordinal));
    }
}
