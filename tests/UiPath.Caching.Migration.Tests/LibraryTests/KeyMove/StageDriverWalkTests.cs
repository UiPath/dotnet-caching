using System.Globalization;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The leader's loop over a real state store.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StageDriverWalkTests(RedisContainerFixture fixture)
{
    [Fact]
    public async Task Start_waits_for_a_stale_advertised_node()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        kit.Fleet.Nodes[1].Age = kit.Options.AdvertFresh + TimeSpan.FromTicks(1);

        await kit.StepAsync();

        var waiting = await kit.StateAsync();
        waiting.State.Should().Be(KeyMoveStates.Off);
        waiting.Field(StateFields.Blocked).Should().Contain("start.node_list:stale:n2");
        kit.Alerts.Should().Contain(a => a.Code == "start_blocked" && a.Detail.Contains("start.node_list:stale:n2", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_fresh_node_set_must_hold_its_default_or_configured_window_after_joins_and_departures(bool configured)
    {
        var lifetime = TimeSpan.FromSeconds(5);
        var window = configured ? TimeSpan.FromSeconds(3) : lifetime * 2;
        var options = new StageDriverOptions { AdvertFresh = lifetime, NodeListStableWindow = configured ? window : null };
        await using var kit = await DriverKit.CreateAsync(fixture, options: options);
        await kit.PrepareAsync();

        await ExpectChangingViewAsync(kit, window - TimeSpan.FromTicks(1));
        await ExpectChangingViewAsync(kit, TimeSpan.FromTicks(1));

        kit.Fleet.Nodes.Add(new FleetNode("n3"));
        await ExpectChangingViewAsync(kit, window);

        kit.Fleet.Nodes.RemoveAt(2);
        await ExpectChangingViewAsync(kit, window - TimeSpan.FromTicks(1));
        await ExpectChangingViewAsync(kit, TimeSpan.FromTicks(1));

        (await kit.StepAsync(TimeSpan.Zero))!.Plan.Spec!.Code.Should().Be("X1");
    }

    [Fact]
    public async Task A_wait_on_a_changing_node_list_raises_one_alert_and_keeps_its_start_time_while_the_stable_time_grows()
    {
        await using var kit = await DriverKit.CreateAsync(fixture, options: new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(5) });
        await kit.PrepareAsync();

        await ExpectChangingViewAsync(kit, TimeSpan.FromSeconds(1));
        var first = await kit.StateAsync();
        await ExpectChangingViewAsync(kit, TimeSpan.FromSeconds(2));
        var second = await kit.StateAsync();

        kit.Alerts.Where(a => a.Code == "start_blocked" && a.Detail.StartsWith("start.node_list:view_changed", StringComparison.Ordinal)).Should().ContainSingle()
            .Which.Detail.Should().MatchRegex(@"^start\.node_list:view_changed:stable=\d+s/10s$", "the alert shows the time over the window");
        second.Field(StateFields.BlockedAt).Should().NotBeEmpty().And.Be(first.Field(StateFields.BlockedAt), "the wait began once, though the time on the alert grew");
        second.Field(StateFields.Blocked).Should().Be(first.Field(StateFields.Blocked));
    }

    [Fact]
    public async Task A_wait_on_a_changing_node_list_is_told_again_each_minute_with_the_time_it_has_now()
    {
        var options = new StageDriverOptions { AdvertFresh = TimeSpan.FromSeconds(5), NodeListStableWindow = TimeSpan.FromHours(1) };
        await using var kit = await DriverKit.CreateAsync(fixture, options: options);
        await kit.PrepareAsync();

        await ExpectChangingViewAsync(kit, TimeSpan.FromSeconds(1));
        var first = await kit.StateAsync();
        await ExpectChangingViewAsync(kit, TimeSpan.FromSeconds(58));
        Told(kit).Should().HaveCount(1, "a minute has not passed");
        await ExpectChangingViewAsync(kit, TimeSpan.FromSeconds(1));
        Told(kit).Should().HaveCount(1, "a minute has not passed");
        await ExpectChangingViewAsync(kit, TimeSpan.FromSeconds(1));
        var last = await kit.StateAsync();

        Told(kit).Select(a => a.Detail).Should().HaveCount(2).And.OnlyHaveUniqueItems();
        Told(kit)[^1].Detail.Should().MatchRegex(@"^start\.node_list:view_changed:stable=\d+s/3600s$", "the repeat carries the time the view has now");
        last.Field(StateFields.BlockedAt).Should().Be(first.Field(StateFields.BlockedAt));
        last.Field(StateFields.Blocked).Should().Be(first.Field(StateFields.Blocked));
    }

    [Fact]
    public async Task A_stale_advert_that_recovers_restarts_the_stable_window()
    {
        var options = new StageDriverOptions { NodeListStableWindow = TimeSpan.FromSeconds(10) };
        await using var kit = await DriverKit.CreateAsync(fixture, options: options);
        await kit.PrepareAsync();
        await ExpectChangingViewAsync(kit, options.RequiredNodeListStability);

        kit.Fleet.Nodes[1].Age = options.AdvertFresh + TimeSpan.FromTicks(1);
        await kit.StepAsync(options.RequiredNodeListStability);
        (await kit.StateAsync()).Field(StateFields.Blocked).Should().Contain("start.node_list:stale:n2");

        kit.Fleet.Nodes[1].Age = options.AdvertFresh;
        await ExpectChangingViewAsync(kit, options.RequiredNodeListStability);

        (await kit.StepAsync(TimeSpan.Zero))!.Plan.Spec!.Code.Should().Be("X1");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_stable_window_restarts_after_a_leader_or_advert_read_gap(bool leaseLost)
    {
        var options = new StageDriverOptions { NodeListStableWindow = TimeSpan.FromSeconds(10) };
        await using var kit = await DriverKit.CreateAsync(fixture, options: options);
        await kit.PrepareAsync();
        await ExpectChangingViewAsync(kit, options.RequiredNodeListStability);

        if (leaseLost)
        {
            kit.HoldsLease = false;
            (await kit.StepAsync()).Should().BeNull();
            kit.HoldsLease = true;
        }
        else
        {
            kit.Fleet.Fail = new TimeoutException("read missed");
            await Assert.ThrowsAsync<TimeoutException>(() => kit.StepAsync());
            kit.Fleet.Fail = null;
        }

        await ExpectChangingViewAsync(kit, options.RequiredNodeListStability);
        (await kit.StepAsync())!.Plan.Spec!.Code.Should().Be("X1");
    }

    [Fact]
    public async Task The_leader_waits_for_the_format_advert_then_starts_on_a_fresh_report()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        kit.Fleet.Nodes[1].FormatSettled = false;

        await kit.StepAsync();
        (await kit.StateAsync()).Field(StateFields.Blocked).Should().Contain("start.format_settled:n2");
        kit.Alerts.Should().Contain(("start_blocked", "start.format_settled:n2"));

        kit.Fleet.Nodes[1].FormatSettled = true;
        (await kit.StepAsync())!.Plan.Spec!.Code.Should().Be("X1");
    }

    [Theory]
    [InlineData(null, null, 4_000L, null, "maxmemory_unknown")]
    [InlineData(null, null, 4_000L, 10_000L, null)]
    [InlineData(6_249L, 6_249L, 4_000L, 10_000L, null)]
    [InlineData(6_249L, 10_000L, 4_000L, null, "insufficient_headroom")]
    [InlineData(6_250L, null, 4_000L, null, null)]
    [InlineData(null, 6_249L, 4_000L, null, "insufficient_headroom")]
    [InlineData(null, 6_250L, 4_000L, null, null)]
    [InlineData(null, null, null, 10_000L, "used_memory_unknown")]
    [InlineData(0L, null, null, null, null)]
    [InlineData(null, 0L, 6_000L, null, "maxmemory_unknown")]
    [InlineData(null, 0L, 8_000L, 10_000L, "insufficient_headroom")]
    [InlineData(null, 0L, 6_000L, 10_000L, null)]
    public async Task The_leader_checks_dry_run_bytes_against_primary_memory(long? configLimit, long? infoLimit, long? used, long? capacity, string? reason)
    {
        var options = new StageDriverOptions { NodeListStableWindow = TimeSpan.Zero, MemoryCapacityBytes = capacity };
        await using var kit = await DriverKit.CreateAsync(fixture, options: options);
        await kit.PrepareAsync();
        kit.Kit.Topology.Info = (_, info) => WithMemory(info, used, infoLimit);
        kit.Kit.Topology.ConfigGet = name =>
        {
            name.Should().Be((RedisValue)"maxmemory");
            capacity.Should().BeNull("the deployment supplied the limit");
            return configLimit is { } limit
                ? Task.FromResult<KeyValuePair<string, string>[]>([new("maxmemory", limit.ToString(CultureInfo.InvariantCulture))])
                : Task.FromException<KeyValuePair<string, string>[]>(new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM CONFIG GET"));
        };

        var outcome = await kit.StepAsync();

        if (reason is null)
        {
            (outcome!.Plan.Spec?.Code).Should().Be("X1");
        }
        else
        {
            var endpoint = (await kit.Kit.Topology.ReadLayoutAsync(CancellationToken.None)).Masters.Single().Endpoint;
            var detail = $"start.memory_headroom:{reason}:{endpoint}";
            var waiting = await kit.StateAsync();
            waiting.State.Should().Be(KeyMoveStates.Off);
            waiting.Field(StateFields.Blocked).Should().Contain(detail);
            kit.Alerts.Should().Contain(("start_blocked", detail));
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_null_fence_skips_the_dry_run_until_the_leader_has_a_token(bool useScripts)
    {
        await using var kit = await DriverKit.CreateAsync(fixture, useScripts);
        var off = await kit.Kit.InitAsync("a");
        kit.Fence.Should().BeNull();

        var step = await kit.StepAsync(TimeSpan.Zero);

        step!.Plan.Kind.Should().Be(StepKind.RunDryRun);
        kit.DryRuns.Should().Be(0);
        (await kit.StateAsync()).Field(StateFields.DryRun).Should().BeEmpty();
        (await kit.Kit.Db.KeyExistsAsync(kit.Kit.Names.DryRun(kit.Group))).Should().BeFalse();

        await kit.SetLeaseFenceAsync();
        await kit.StepAsync(TimeSpan.Zero);

        kit.DryRuns.Should().Be(1);
        DryRunStamp.TryParse((await kit.StateAsync()).Field(StateFields.DryRun))!.LeaderStateId.Should().Be(off.Id);
        (await kit.Kit.Db.KeyExistsAsync(kit.Kit.Names.DryRun(kit.Group))).Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_start_dry_run_that_stops_at_a_pause_records_why_and_runs_again_after_the_retry(bool useScripts)
    {
        const string Paused = "red: health unavailable: INFO could not be read: admin mode is not enabled";
        const string Gate = "start_blocked:start.dry_run:paused:" + Paused;
        await using var kit = await DriverKit.CreateAsync(fixture, useScripts);
        var off = await kit.Kit.InitAsync("a");
        await kit.SetLeaseFenceAsync();
        kit.DryRunPause = () => Paused;

        (await kit.StepAsync())!.Plan.Kind.Should().Be(StepKind.RunDryRun);
        var stopped = await kit.StateAsync();
        stopped.Field(StateFields.Blocked).Should().Be(Gate);
        stopped.Field(StateFields.DryRun).Should().BeEmpty();
        kit.Alerts.Should().Contain(("start_blocked", "start.dry_run:paused:" + Paused));

        await kit.StepAsync(kit.Options.DryRunRetry);
        (await kit.StateAsync()).Field(StateFields.Blocked).Should().Be(Gate, "the wait for the retry keeps the reason the dry run stopped");
        kit.DryRuns.Should().Be(1);

        kit.DryRunPause = () => null;
        await kit.StepAsync();
        var stamped = await kit.StateAsync();
        kit.DryRuns.Should().Be(2);
        DryRunStamp.TryParse(stamped.Field(StateFields.DryRun))!.LeaderStateId.Should().Be(off.Id);

        await kit.StepAsync();
        (await kit.StateAsync()).Field(StateFields.Blocked).Should().NotContain("paused", "the step after a finished dry run no longer waits on the pause");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_finished_dry_run_drops_the_paused_reason_from_the_next_wait(bool useScripts)
    {
        await using var kit = await DriverKit.CreateAsync(fixture, useScripts);
        await kit.Kit.InitAsync("a");
        await kit.SetLeaseFenceAsync();
        kit.DryRunPause = () => "red: health unavailable: INFO could not be read";
        await kit.StepAsync(kit.Options.DryRunRetry);

        kit.DryRunPause = () => null;
        kit.DryRunSummary = () => "blocked=1";
        await kit.StepAsync(kit.Options.DryRunRetry);
        await kit.StepAsync(kit.Options.DryRunRetry);

        var waiting = (await kit.StateAsync()).Field(StateFields.Blocked);
        waiting.Should().Contain("start.unsettled_keys:blocked=1");
        waiting.Should().NotContain("paused", "the dry run that finished cleared the pause it had met");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_paused_dry_run_of_an_earlier_identity_does_not_block_the_new_one(bool useScripts)
    {
        await using var kit = await DriverKit.CreateAsync(fixture, useScripts);
        var first = await kit.Kit.InitAsync("a");
        await kit.SetLeaseFenceAsync();
        kit.DryRunPause = () => "red: health unavailable: INFO could not be read";
        await kit.StepAsync();

        await kit.Kit.Db.KeyDeleteAsync(kit.Kit.StateKey);
        var second = await kit.Kit.InitAsync("a");
        second.Id.Should().NotBe(first.Id, "a group initialized again has a new identity");
        kit.DryRunPause = () => null;
        await kit.StepAsync();

        (await kit.StateAsync()).Field(StateFields.Blocked).Should().NotContain("paused", "the pause belongs to the identity whose dry run met it");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Only_the_leader_stores_a_dry_run_and_retries_unsettled_inventory_on_fake_time(bool useScripts)
    {
        await using var kit = await DriverKit.CreateAsync(fixture, useScripts);
        var off = await kit.Kit.InitAsync("a");
        kit.HoldsLease = false;
        (await kit.StepAsync()).Should().BeNull();
        kit.DryRuns.Should().Be(0);
        kit.HoldsLease = true;

        kit.Fence = new LeaseFence(kit.Kit.Names.Lead(kit.Group), "stale");
        await kit.StepAsync(kit.Options.DryRunRetry);
        (await kit.StateAsync()).Field(StateFields.DryRun).Should().BeEmpty();

        await kit.SetLeaseFenceAsync();
        kit.DryRunSummary = () => "blocked=1";
        await kit.StepAsync();
        (await kit.StateAsync()).Field(StateFields.Blocked).Should().Contain("start.dry_run");

        await kit.StepAsync(kit.Options.DryRunRetry);
        var waiting = await kit.StateAsync();
        waiting.State.Should().Be("S0");
        waiting.Field(StateFields.Blocked).Should().Contain("start.unsettled_keys:blocked=1");
        DryRunStamp.TryParse(waiting.Field(StateFields.DryRun))!.LeaderStateId.Should().Be(off.Id);
        kit.DryRuns.Should().Be(2);

        kit.DryRunSummary = () => "short_ttl=1";
        await kit.StepAsync();
        await kit.StepUntilAsync("S1");
        kit.DryRuns.Should().Be(3);
        kit.Alerts.Should().Contain(a => a.Code == "start_blocked" && a.Detail.Contains("start.unsettled_keys", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_jump_from_2_to_5_walks_S1_and_S3_waits_for_copied_then_S4_then_closes_after_the_gates_pass()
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

        await kit.StepAsync(TimeSpan.FromSeconds(30));
        (await kit.StateAsync()).State.Should().Be("S4", "the close view has not been confirmed long enough");
        kit.Alerts.Should().Contain(("close_pending", "close.views:views_not_confirmed"));

        var done = await kit.StepUntilAsync("S5", advance: TimeSpan.FromSeconds(30));
        done.Field(StateFields.DoneAt).Should().NotBeEmpty();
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
        (await kit.StateAsync()).Field(StateFields.Blocked).Should().Be("stage_pending:standard_keys_remain");

        kit.Data.PurgeWorks = true;
        await kit.StepUntilAsync("S3");
        kit.Data.Standard.Should().Be(0);
    }

    [Fact(Timeout = 60000)]
    public async Task X3_never_waits_for_a_running_standard_count_and_reads_it_on_a_later_step()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        kit.Data.DuringCount = () =>
        {
            reached.TrySetResult();
            return release.Task;
        };

        try
        {
            for (var n = 0; n < 10 && !reached.Task.IsCompleted; n++)
            {
                await kit.StepAsync().WaitAsync(TestContext.Current.CancellationToken);
            }

            await kit.StepAsync().WaitAsync(TestContext.Current.CancellationToken);
            kit.Alerts.Should().Contain(("stage_pending", "standard_inventory_pending"));
            (await kit.StateAsync()).State.Should().Be("S1");
        }
        finally
        {
            release.TrySetResult();
        }

        await kit.Driver.InventoryFlights(kit.Group);
        await kit.StepUntilAsync("S3");
    }

    [Fact]
    public async Task X3_counts_again_after_its_purge_and_never_acts_on_the_count_taken_before_it()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Data.Standard = 4;
        kit.Data.Calls.Clear();

        await kit.StepUntilAsync("S3");

        kit.Data.Calls.Count(c => c == "purge_n").Should().Be(1, "the count of four was taken before the purge, so the next step counts again and finds none");
        kit.Data.Calls.Count(c => c == "count").Should().Be(2);
    }

    [Fact]
    public async Task X3_leaves_a_standard_key_written_after_its_count_began_as_an_inventory_in_the_step_did()
    {
        await using var kit = await DriverKit.CreateAsync(fixture);
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Data.DuringCount = async () => await kit.Kit.Db.PingAsync();

        await kit.StepAsync();
        await kit.Driver.InventoryFlights(kit.Group);
        kit.Data.Standard = 1;
        await kit.StepUntilAsync("S3");

        kit.Data.Calls.Should().NotContain("purge_n", "the count that X3 commits on began before the key was written");
        kit.Data.Standard.Should().Be(1);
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
        kit.Kit.Topology.Probe = _ => new MasterProbe(0, "noeviction");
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
        (await kit.StateAsync()).Field(StateFields.Blocked).Split('\n').Should().ContainSingle(r => r.StartsWith("close_pending:", StringComparison.Ordinal) && r.Contains("close.views:views_not_confirmed", StringComparison.Ordinal));
    }

    private static string WithMemory(string info, long? used, long? limit)
    {
        var lines = info.Split('\n').Where(line => !line.StartsWith("used_memory:", StringComparison.Ordinal) && !line.StartsWith("maxmemory:", StringComparison.Ordinal));
        var fields = new List<string>(lines);
        if (used is { } bytes)
        {
            fields.Add(string.Create(CultureInfo.InvariantCulture, $"used_memory:{bytes}"));
        }

        if (limit is { } max)
        {
            fields.Add(string.Create(CultureInfo.InvariantCulture, $"maxmemory:{max}"));
        }

        return string.Join('\n', fields);
    }

    private static List<(string Code, string Detail)> Told(DriverKit kit) =>
        [.. kit.Alerts.Where(a => a.Code == "start_blocked" && a.Detail.StartsWith("start.node_list:view_changed", StringComparison.Ordinal))];

    private static async Task ExpectChangingViewAsync(DriverKit kit, TimeSpan advance)
    {
        await kit.StepAsync(advance);
        var state = await kit.StateAsync();
        state.State.Should().Be(KeyMoveStates.Off);
        state.Field(StateFields.Blocked).Should().Contain("start.node_list:view_changed");
        kit.Alerts.Should().Contain(a => a.Code == "start_blocked" && a.Detail.StartsWith("start.node_list:view_changed", StringComparison.Ordinal));
    }

}
