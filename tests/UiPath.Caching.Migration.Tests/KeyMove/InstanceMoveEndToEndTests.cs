using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveEndToEndTests(TwoServerFixture fixture)
{
    internal static readonly (string Stage, int Flag)[] Forward =
    [
        (KeyMoveStates.Preparing, Copying),
        (KeyMoveStates.Copying, Copying),
        (KeyMoveStates.Copied, Copied),
    ];

    private const int Copying = 3;
    private const int Copied = 4;
    private const int Done = 5;

    // More clock reads than one read and its single catch-up take; a read that keeps catching up spends them.
    private const int ClockReadsOfOneRead = 1000;
    private const string GateRefused = "instance_gate_refused";
    private const string SourceScriptsRequired = "src: drain_requires_scripts";
    private const string NoState = "no state";
    private const string OtherCacheName = "other";
    private const string OperatorHold = "operator pause";

    // Longer than a catch-up reuses a state read, shorter than the ack interval.
    private static readonly TimeSpan BeforeAckTick = new StageDriverOptions().AckInterval / 2;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Two_nodes_read_each_others_writes_through_the_app_cache_before_the_move(bool sourceWithoutScripts)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { SourceWithoutScripts = sourceWithoutScripts });

        var history = new InstanceMoveHistory();

        await history.SetAsync(fleet.Cache(0), "items:a", new Item("v1"), "S0", Ct);
        await history.SetAsync(fleet.Cache(1), "items:b", new Item("v1"), "S0", Ct);
        await history.RemoveAsync(fleet.Cache(0), "items:b", "S0", Ct);

        await history.ReadAsync(fleet.Cache(1), "items:a", "S0", Ct);
        await history.ReadAsync(fleet.Cache(1), "items:b", "S0", Ct);
        history.Violations.Should().BeEmpty();
        (await fleet.StateAsync()).State.Should().Be("S0");
    }

    [Fact]
    public async Task Both_nodes_read_and_write_the_source_before_the_move_is_enabled_and_keep_the_values_after_it()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { Enable = false });
        var history = new InstanceMoveHistory();

        await history.SetAsync(fleet.Cache(0), "items:a", new Item("v1"), NoState, Ct);
        await history.SetAsync(fleet.Cache(1), "items:b", new Item("v1"), NoState, Ct);
        await history.RemoveAsync(fleet.Cache(0), "items:b", NoState, Ct);
        await history.ReadAsync(fleet.Cache(1), "items:a", NoState, Ct);
        await history.ReadAsync(fleet.Cache(0), "items:b", NoState, Ct);
        (await fleet.TryStateAsync()).Should().BeNull();
        (await fleet.SourceDataKeysAsync()).Should().ContainSingle(key => key.EndsWith("items:a", StringComparison.Ordinal), fleet.Diagnostics());

        (await fleet.EnableAsync()).Code.Should().Be(MoveScripts.StateCreated, fleet.Diagnostics());
        await history.ReadAsync(fleet.Cache(0), "items:a", KeyMoveStates.Off, Ct);
        await history.ReadAsync(fleet.Cache(1), "items:b", KeyMoveStates.Off, Ct);

        history.Violations.Should().BeEmpty();
    }

    [Fact]
    public async Task Both_nodes_read_and_write_the_source_before_the_enable_when_the_source_keeps_a_finished_format_moves_control_record()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { Enable = false });
        await fleet.LeaveFinishedFormatMoveAsync(new InstanceMoveFleet.FinishedFormatMove());
        await fleet.ApplyAsync();
        var history = new InstanceMoveHistory();

        await history.SetAsync(fleet.Cache(0), "items:a", new Item("v1"), NoState, Ct);
        await history.ReadAsync(fleet.Cache(1), "items:a", NoState, Ct);
        await history.ReadAsync(fleet.Cache(0), "items:a", NoState, Ct);

        history.Violations.Should().BeEmpty();
    }

    [Theory]
    [InlineData(ClaimGrammar.Open, true)]
    [InlineData(ClaimGrammar.Closed, false)]
    public async Task A_node_that_polled_before_the_format_move_finished_reads_the_source_once_it_finishes(string claimStatus, bool swept)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { Enable = false });
        await fleet.LeaveFinishedFormatMoveAsync(new InstanceMoveFleet.FinishedFormatMove(claimStatus, Swept: swept));
        await fleet.ApplyAsync();
        using (var meters = new MeterCollector(InstanceMoveFleet.CacheName))
        {
            (await fleet.Cache(1).GetAsync("items:a", Ct)).Should().BeNull();
            meters.Count(RouterTelemetry.RouterUnavailable).Should().BeGreaterThan(0, "the read got no answer: it did not find the key absent");
        }

        await fleet.LeaveFinishedFormatMoveAsync(new InstanceMoveFleet.FinishedFormatMove());
        await fleet.ApplyAsync();
        var history = new InstanceMoveHistory();
        await history.SetAsync(fleet.Cache(0), "items:a", new Item("v1"), NoState, Ct);
        await history.ReadAsync(fleet.Cache(1), "items:a", NoState, Ct);

        history.Violations.Should().BeEmpty();
    }

    [Theory]
    [InlineData(ClaimGrammar.Open, null, true, KeyMoveStates.Done)]
    [InlineData(ClaimGrammar.Closed, "other", true, KeyMoveStates.Done)]
    [InlineData(ClaimGrammar.Closed, null, false, KeyMoveStates.Done)]
    [InlineData(ClaimGrammar.Closed, null, true, KeyMoveStates.Copied)]
    public async Task A_read_before_the_enable_fails_closed_when_the_source_record_is_not_a_finished_format_moves(string claimStatus, string? stateId, bool swept, string controlState)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { Enable = false });
        await fleet.LeaveFinishedFormatMoveAsync(new InstanceMoveFleet.FinishedFormatMove(claimStatus, stateId, swept, controlState));
        await fleet.ApplyAsync();
        using var meters = new MeterCollector(InstanceMoveFleet.CacheName);

        (await fleet.Cache(1).GetAsync("items:a", Ct)).Should().BeNull();
        meters.Count(RouterTelemetry.RouterUnavailable).Should().BeGreaterThan(0, "the read got no answer: it did not find the key absent");
    }

    [Fact]
    public async Task Both_nodes_keep_reading_and_writing_the_destination_when_the_done_record_goes_absent()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        await fleet.SetFlagAsync(Done);
        await fleet.AdvanceAsync(KeyMoveStates.Done);
        await fleet.DropStateAsync();
        await fleet.ReadStateAsync();
        await load.StageAsync(NoState);

        history.Violations.Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_side_that_refuses_ROLE_starts(bool source)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { SourceWithoutRole = source, DestinationWithoutRole = !source });
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        await fleet.AdvanceAsync(KeyMoveStates.Copying);
    }

    [Fact]
    public async Task A_move_with_no_replica_count_set_reaches_its_end()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { UnsetReplicaCount = true });
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        await fleet.SetFlagAsync(Done);
        await fleet.AdvanceAsync(KeyMoveStates.Done);
    }

    [Fact]
    public async Task Each_side_is_held_to_its_own_count_where_the_shared_one_would_block()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, WithReplicaCounts(new()
        {
            ["KeyMove:ExpectedReplicasPerMaster"] = "2",
            ["InstanceMove:Source:ExpectedReplicasPerMaster"] = TwoServerFixture.Replicas,
            ["InstanceMove:Destination:ExpectedReplicasPerMaster"] = TwoServerFixture.Replicas,
        }));
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        await fleet.AdvanceAsync(KeyMoveStates.Copying);
    }

    // The shared count is left unset, so a count above what is listed and one below it both rest on the setting of the side.
    [Fact]
    public async Task The_count_of_the_source_blocks_the_start_under_its_label()
    {
        var (wrong, refusal) = WrongCount();
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, WithReplicaCounts(new() { ["InstanceMove:Source:ExpectedReplicasPerMaster"] = wrong }));
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Detail.Contains("src:" + refusal, StringComparison.Ordinal)));

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off);
    }

    // The enable reads no replica count. A count that is too low is refused by the server preflight, which asks the destination only and tells no side.
    [Fact]
    public async Task The_count_of_the_destination_blocks_the_start_and_not_the_enable()
    {
        var (wrong, refusal) = WrongCount();
        refusal = (wrong == "0" ? "start.server_preflight:" : "dst:") + refusal;
        var options = WithReplicaCounts(new() { ["InstanceMove:Destination:ExpectedReplicasPerMaster"] = wrong }) with { Enable = false };
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, options);

        var enabled = await fleet.EnableAsync();
        await fleet.RecordClosedFormatMoveAsync();
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Detail.Contains(refusal, StringComparison.Ordinal)));

        enabled.Code.Should().Be(MoveScripts.StateCreated);
        fleet.Alerts.Should().Contain(alert => alert.Detail.Contains(refusal), fleet.Diagnostics());
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off);
    }

    [Fact]
    public async Task The_start_refuses_a_source_without_scripts_since_its_caches_broadcast_on_streams()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { SourceWithoutScripts = true });
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Code == GateRefused));

        fleet.Alerts.Should().Contain(alert => alert.Code == GateRefused && alert.Detail.Contains(SourceScriptsRequired), fleet.Diagnostics());
        fleet.Leader.Advertiser!.Current().Tokens.Should().Contain("im_ns=src").And.NotContain("im_ns=dst", "each side has a token of its own");
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off);
    }

    [Fact]
    public async Task A_destination_without_scripts_never_gets_a_state_so_no_move_starts()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { DestinationWithoutScripts = true, Enable = false });

        var enabled = await fleet.EnableAsync();
        await fleet.SetFlagAsync(Copying);
        var step = await fleet.StepAsync();

        enabled.Code.Should().Be(MoveScripts.StateNotInitial);
        step.Should().BeNull(fleet.Diagnostics());
        (await fleet.TryStateAsync()).Should().BeNull();
    }

    [Fact]
    public async Task The_app_reads_its_last_acknowledged_values_at_every_stage_of_a_move_up_to_its_two_copy_exit()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        await load.StageAsync("S0");
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
            if (stage == KeyMoveStates.Copied)
            {
                await SourceDrainedAsync(fleet);
            }

            await load.StageAsync(stage);
        }

        history.Violations.Should().BeEmpty();
    }

    [Theory]
    [InlineData(KeyMoveStates.Copied)]
    [InlineData(KeyMoveStates.Done)]
    public async Task Both_nodes_read_their_values_while_the_leader_moves_the_group_into(string target)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        await load.StageAsync("S0");
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward.Where(step => target == KeyMoveStates.Done || step.Stage != KeyMoveStates.Copied))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
            await load.StageAsync(stage);
        }

        if (target == KeyMoveStates.Done)
        {
            await SourceDrainedAsync(fleet);
        }

        await fleet.SetFlagAsync(target == KeyMoveStates.Copied ? Copied : Done);
        var seen = new List<string>();
        var state = await fleet.StateAsync();
        for (var i = 0; i < 30 && !(state.Durable && state.State == target); i++)
        {
            fleet.Clock.Advance(TimeSpan.FromSeconds(10));
            await fleet.StepLeaderAsync();
            state = await fleet.StateAsync();
            // Node 0 reads before it read the new state; node 1 reads only after, with its gate still behind, before the next ack tick.
            await ReadAllAsync(fleet, history, $"step {i} at {state.State}/{state.Durable}, view behind", 0);
            await fleet.ReadStateAsync();
            fleet.Clock.Advance(BeforeAckTick);
            await ReadAllAsync(fleet, history, $"step {i} at {state.State}/{state.Durable}, view read, gate behind", 0, 1);
            if (fleet.SinceStateRead(1) < BeforeAckTick)
            {
                seen.Add($"step {i}: a read whose gate was behind read the state");
            }

            await fleet.ApplyAsync();
        }

        seen.Should().BeEmpty(string.Join("\n", seen));
        history.Violations.Should().BeEmpty();
    }

    [Fact]
    public async Task Both_nodes_read_their_values_under_the_state_a_pending_state_leaves_until_its_control_records_commit()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        await load.StageAsync("S0");
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward.Where(step => step.Stage != KeyMoveStates.Copied))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
            await load.StageAsync(stage);
        }

        var held = await fleet.StorePendingAsync(KeyMoveStates.Copied, MoverPasses.Forward);
        await fleet.ReadStateAsync();
        fleet.Clock.Advance(TimeSpan.FromSeconds(1));
        await ReadAllAsync(fleet, history, "pending S4", 0, 1);
        await fleet.RestoreStateAsync(held);

        history.Violations.Should().BeEmpty();
    }

    [Fact]
    public async Task The_router_paces_the_instance_mover_with_its_mover_rate_so_each_key_waits_out_the_node_cap()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { GlobalKeysPerSecond = 0.8 });
        var history = new InstanceMoveHistory();
        await history.SetAsync(fleet.Cache(0), "items:a", new Item("v1"), "S0", Ct);
        await history.SetAsync(fleet.Cache(0), "items:b", new Item("v1"), "S0", Ct);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Copying);

        // The rate reads the health of the nodes through the connection, and a read that is not done at once is waited on for its own timeout; that is no pacing.
        var healthTimeout = new KeyMoveMoverOptions().HealthTimeout;
        var waits = (await fleet.StepMoverPassTimedAsync()).Where(wait => wait != healthTimeout);

        var key = TimeSpan.FromSeconds(1.25);
        waits.Should().Equal([key, key], "a key costs 1.25 s under a node cap of 0.8 keys a second");
    }

    [Fact]
    public async Task A_node_that_cannot_be_admitted_under_the_state_it_read_reads_the_state_at_most_once_a_poll()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        await load.StageAsync("S0");
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Copying);
        await load.StageAsync(KeyMoveStates.Copying);
        var held = await fleet.StorePendingAsync(KeyMoveStates.Copied, MoverPasses.Forward, previousId: "unheld");
        await fleet.ReadStateAsync();
        var key = history.Keys.First();
        var ages = new List<TimeSpan?>();

        foreach (var wait in new[] { TimeSpan.FromSeconds(1), TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(40) })
        {
            fleet.Clock.Advance(wait);
            using (fleet.Clock.LimitTimestampReads(ClockReadsOfOneRead))
            {
                (await fleet.Cache(1).GetAsync(key, Ct)).Should().BeNull();
            }

            ages.Add(fleet.SinceStateRead(1));
        }

        await fleet.RestoreStateAsync(held);
        ages.Should().Equal(TimeSpan.Zero, TimeSpan.FromMilliseconds(10), TimeSpan.Zero);
    }

    [Fact]
    public async Task The_leader_holds_the_lease_and_steps_though_the_clock_ran_past_the_lease_renewal_between_steps()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        var renewal = new KeyMoveStateOptions().LeaseRenewInterval * 3;
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();

        foreach (var (stage, flag) in Forward)
        {
            fleet.Clock.Advance(renewal);
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Copied, fleet.Diagnostics());
    }

    [Fact]
    public async Task A_hash_cache_registered_without_a_field_cap_moves_its_hashes_under_the_default_cap()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { HashCache = true });
        HashEntry[] fields = [new("a", "1"), new("b", "2")];
        await fleet.WriteSourceHashAsync("k1", fields);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        (await fleet.DestinationHashAsync("k1")).Should().BeEquivalentTo(fields, fleet.Diagnostics());
    }

    // The untagged case runs the move from a source whose connector prefix has no hash tag, which a server that is no cluster allows.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_raised_flag_takes_the_move_through_its_two_copy_exit_to_done_and_the_app_keeps_its_values(bool untaggedSource)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { UntaggedSource = untaggedSource });
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
            await load.StageAsync(stage);
        }

        await fleet.SetFlagAsync(Done);
        await fleet.AdvanceAsync(KeyMoveStates.Done);
        await load.StageAsync(KeyMoveStates.Done);

        history.Violations.Should().BeEmpty();
        await SourceDrainedAsync(fleet);
    }

    [Fact]
    public async Task A_done_instance_move_refuses_abandon_and_clears_a_cold_marker_it_already_carries()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        await fleet.SetFlagAsync(Done);
        var done = await fleet.AdvanceAsync(KeyMoveStates.Done);
        var confirm = KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.Abandon)!;

        (await fleet.Operations.ApproveAsync(InstanceMoveFleet.Group, KeyMoveApprovalKinds.Abandon, confirm, "op", Ct)).Should().Be(KeyMoveApproval.NotApplicable);

        var refused = await fleet.StateAsync();
        Approval.Of(refused, ApprovalKinds.Abandon).Should().BeNull();
        refused.Field(StateFields.ColdStart).Should().BeEmpty();

        await fleet.StoreStateFieldAsync(done.Id, StateFields.ColdStart, done.Claim);
        await fleet.StepUntilAsync(_ => fleet.Alerts.Any(alert => alert.Code == "abandon_marker_cleared"));
        await fleet.StepAsync();

        var cleared = await fleet.StateAsync();
        cleared.Should().Match<StateRecord>(state => state.State == KeyMoveStates.Done && state.Ep == done.Ep && state.Id == done.Id);
        cleared.Field(StateFields.ColdStart).Should().BeEmpty();
        fleet.Alerts.Where(alert => alert.Code == "abandon_marker_cleared").Should().ContainSingle().Which.Group.Should().Be(InstanceMoveFleet.Group);
    }

    [Fact]
    public async Task An_instance_move_an_older_leader_flipped_off_releases_its_claim_on_both_instances()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions { UnpacedScans = true });
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward)
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }

        await fleet.SetFlagAsync(Done);
        var done = await fleet.AdvanceAsync(KeyMoveStates.Done);
        done.Swept.Should().NotBe(done.Id, "an older leader could flip only an unswept move off");

        try
        {
            // More than one SCAN page on the destination, so the purge of the cold start pages whatever else the server holds.
            await fleet.FillDestinationAsync(2000);
            await fleet.StoreStateFieldAsync(done.Id, StateFields.ColdStart, done.Claim);
            await fleet.FlipOffAsync(done);
            await fleet.SetFlagAsync(InstanceMoveFleet.Off);
            await fleet.FinishRecycleAsync();
            (await fleet.ClaimsAsync()).Should().OnlyContain(claim => claim.StartsWith(ClaimGrammar.Open + "|", StringComparison.Ordinal));

            await fleet.StepUntilAsync(step => step is { Plan.Kind: StepKind.ColdStart, Result.Outcome: TransitionOutcome.Completed });

            var recovered = await fleet.StateAsync();
            recovered.State.Should().Be(KeyMoveStates.Off);
            recovered.Field(StateFields.ColdStart).Should().BeEmpty(fleet.Diagnostics());
            recovered.Release.Should().Be($"{done.Claim}:{recovered.Ep}:{KeyMoveStates.Off}");
            (await fleet.ClaimsAsync()).Should().OnlyContain(claim => claim.StartsWith(ClaimGrammar.Idle + "|", StringComparison.Ordinal));
        }
        finally
        {
            await fleet.DeleteFillerAsync();
        }
    }

    // From a two-copy stage the way back ends with the reverse exit, the destination sweep after Off clears its pending field, and a new move starts.
    [Theory]
    [InlineData(KeyMoveStates.Preparing)]
    [InlineData(KeyMoveStates.Copying)]
    [InlineData(KeyMoveStates.Copied)]
    public async Task A_lowered_flag_takes_the_move_back_toward_the_source_and_the_app_keeps_its_values_until_a_new_move_starts(string from)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward.TakeWhile(step => step.Stage != from).Append(Forward.Single(step => step.Stage == from)))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
            await load.StageAsync(stage);
        }

        // The way back drains the destination onto the source again, so the forward drain is checked before the flag drops; at Copied it already ran.
        if (from == KeyMoveStates.Copying)
        {
            await fleet.DrainAsync();
        }

        if (from != KeyMoveStates.Preparing)
        {
            await SourceDrainedAsync(fleet);
        }

        await fleet.SetFlagAsync(InstanceMoveFleet.Off);
        await fleet.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse);
        await SweptAsync(fleet);

        await load.StageAsync("back at " + KeyMoveStates.Off);
        (await fleet.MoveRecordsAsync()).Should().BeEmpty("the sweep retires the move's records before it clears the pending field");

        // The destination is empty again, so a new move starts.
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
        await load.StageAsync("started again at " + KeyMoveStates.Preparing);
        history.Violations.Should().BeEmpty();
    }

    // The way back runs to Off under an operator's hold and leaves it in place, so only the next start waits.
    [Theory]
    [InlineData(KeyMoveStates.Copying)]
    [InlineData(KeyMoveStates.Copied)]
    public async Task The_way_back_ends_while_an_operator_holds_the_group_and_the_next_start_waits(string from)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        var history = new InstanceMoveHistory();
        var load = new Load(fleet, history);
        await load.StageAsync(KeyMoveStates.Off);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        foreach (var (stage, flag) in Forward.TakeWhile(step => step.Stage != from).Append(Forward.Single(step => step.Stage == from)))
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
            await load.StageAsync(stage);
        }

        (await fleet.Operations.HoldAsync(InstanceMoveFleet.Group, OperatorHold, Ct)).Should().BeTrue();
        await fleet.SetFlagAsync(InstanceMoveFleet.Off);
        for (var step = 0; step < 10 && (await fleet.StateAsync()).Direction != MoverPasses.Reverse; step++)
        {
            await StepsAsync(fleet, 1);
        }

        await fleet.AdvanceAsync(KeyMoveStates.Copying, MoverPasses.Reverse);
        await load.StageAsync("back at " + KeyMoveStates.Copying);
        await fleet.AdvanceAsync(KeyMoveStates.Copied, MoverPasses.Reverse);
        await load.StageAsync("back at " + KeyMoveStates.Copied);
        await fleet.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse);
        await load.StageAsync("back at " + KeyMoveStates.Off);
        (await fleet.DestinationDataKeysAsync()).Should().BeEmpty("the way back moved every data key off the destination");

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await StepsAsync(fleet, 10);
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Off, "the next start waits for the operator");
        (await fleet.Operations.GetStatusAsync(InstanceMoveFleet.Group, Ct))!.OperatorHold.Should().Be(OperatorHold);

        (await fleet.Operations.ReleaseHoldAsync(InstanceMoveFleet.Group, Ct)).Resumed.Should().BeTrue();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
        await load.StageAsync("started again at " + KeyMoveStates.Preparing);
        history.Violations.Should().BeEmpty();
    }

    [Theory]
    [InlineData(InstanceMoveFleet.Off)]
    [InlineData(Done)]
    public async Task A_replaced_node_does_not_block_the_drain_of_its_streams(int flag)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
        await WriteAsync(fleet, "before");

        await fleet.ReplaceNodeAsync(1);
        await WriteAsync(fleet, "preparing");
        await fleet.AdvanceAsync(KeyMoveStates.Copying);
        await WriteAsync(fleet, "copying");
        await fleet.SetFlagAsync(Copied);
        await fleet.AdvanceAsync(KeyMoveStates.Copied);
        await WriteAsync(fleet, "copied");

        await fleet.SetFlagAsync(flag);
        if (flag == Done)
        {
            await fleet.AdvanceAsync(KeyMoveStates.Done, steps: 90);
        }
        else
        {
            await fleet.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse, steps: 90);
        }
    }

    [Fact]
    public async Task An_operator_abandons_one_consumer_group_and_the_next_retire_skips_it()
    {
        const string Orphan = "urn:orphan";
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
        await WriteAsync(fleet, "preparing");
        await fleet.AdvanceAsync(KeyMoveStates.Copying);
        await fleet.SetFlagAsync(Copied);
        await fleet.AdvanceAsync(KeyMoveStates.Copied);

        for (var step = 0; step < 10 && await fleet.StateAsync() is var copied && copied.AllAck != copied.Id; step++)
        {
            fleet.Clock.Advance(TimeSpan.FromSeconds(10));
            await fleet.StepAsync();
        }

        // A group with no consumer and undelivered entries, which the drain would judge only after the whole window.
        var (stream, live) = await fleet.AddUnreadGroupAsync(Orphan);
        var confirm = KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.StreamGroupAbandon)!;
        Task<KeyMoveApproval> Abandon(string name, string group, string text) => fleet.Operations.ApproveStreamGroupAbandonAsync(InstanceMoveFleet.Group, name, group, text, "op", Ct);

        await FluentActions.Awaiting(() => Abandon(stream, Orphan, "wrong")).Should().ThrowAsync<ArgumentException>();
        (await Abandon(stream + "x", Orphan, confirm)).Should().Be(KeyMoveApproval.NotApplicable, "not a stream of the move");
        (await Abandon(stream, live, confirm)).Should().Be(KeyMoveApproval.NotApplicable, "its consumer is active");
        (await fleet.StateAsync()).Values!.Keys.Should().NotContain(field => field.Contains(KeyMoveApprovalKinds.StreamGroupAbandon, StringComparison.Ordinal), "a refusal writes nothing");
        (await Abandon(stream, Orphan, confirm)).Should().Be(KeyMoveApproval.Stored);

        await fleet.SetFlagAsync(Done);
        var done = await fleet.AdvanceAsync(KeyMoveStates.Done);

        done.Values![$"sd:{stream}:{DrainSides.Old}"].Should().EndWith(":1", "the retire skipped the abandoned group");
    }

    [Fact]
    public async Task The_streams_of_every_cache_wait_for_a_replaced_node_at_the_same_time_also_while_the_close_is_held()
    {
        await using var fleet = await StartTwoStreamsAsync();
        await fleet.Operations.HoldAsync(InstanceMoveFleet.Group, "test", Ct);
        await fleet.SetFlagAsync(Done);
        await StepsAsync(fleet, 40);
        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Copied, "the group is held");

        await fleet.Operations.ResumeAsync(InstanceMoveFleet.Group, Ct);

        await fleet.AdvanceAsync(KeyMoveStates.Done, steps: 12);
    }

    [Fact]
    public async Task The_way_back_waits_once_for_the_streams_of_every_cache()
    {
        await using var fleet = await StartTwoStreamsAsync();
        await fleet.SetFlagAsync(InstanceMoveFleet.Off);
        await fleet.AdvanceAsync(KeyMoveStates.Copied, MoverPasses.Reverse, steps: 60);

        await fleet.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse, steps: 45);
    }

    [Fact]
    public async Task A_leader_that_takes_the_lease_again_waits_again()
    {
        await using var fleet = await StartTwoStreamsAsync();
        await fleet.Operations.HoldAsync(InstanceMoveFleet.Group, "test", Ct);
        await fleet.SetFlagAsync(Done);
        await StepsAsync(fleet, 20);
        await fleet.Leader.KeyMove!.ReleaseLeaseAsync(InstanceMoveFleet.Group);
        await StepsAsync(fleet, 20);
        await fleet.Operations.ResumeAsync(InstanceMoveFleet.Group, Ct);

        await StepsAsync(fleet, 3);

        (await fleet.StateAsync()).State.Should().Be(KeyMoveStates.Copied, "neither lease saw the groups for the whole window");
        await fleet.AdvanceAsync(KeyMoveStates.Done, steps: 20);
    }

    [Fact]
    public async Task A_node_that_left_is_held_again_once_the_group_leaves_copied()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
        await WriteAsync(fleet, "preparing");
        await fleet.AdvanceAsync(KeyMoveStates.Copying);
        await fleet.SetFlagAsync(Copied);
        await fleet.AdvanceAsync(KeyMoveStates.Copied);
        var left = await fleet.AddLeftNodeAsync();
        await WriteAsync(fleet, "copied");
        await fleet.SetFlagAsync(InstanceMoveFleet.Off);
        await fleet.AdvanceAsync(KeyMoveStates.Off, MoverPasses.Reverse, steps: 90);

        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);

        var streams = fleet.Leader.InstanceStreams!;
        streams.Hold.Holds(streams.KeysOf(InstanceMoveFleet.Group)[0], left).Should().BeTrue("what the drain read ended with its move");
    }

    [Fact]
    public async Task A_discard_approved_through_the_operations_shows_in_the_status_and_is_used_by_the_next_retire()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);
        await WriteAsync(fleet, "preparing");
        await fleet.AdvanceAsync(KeyMoveStates.Copying);
        await fleet.SetFlagAsync(Copied);
        await fleet.AdvanceAsync(KeyMoveStates.Copied);
        for (var step = 0; step < 10 && await fleet.StateAsync() is var copied && copied.AllAck != copied.Id; step++)
        {
            await StepsAsync(fleet, 1);
        }

        var (stream, _) = await fleet.AddUnreadGroupAsync("urn:orphan");
        var confirm = KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.StreamDrainDiscard)!;
        (await fleet.Operations.ApproveStreamDiscardAsync(InstanceMoveFleet.Group, stream, confirm, "op", Ct)).Should().Be(KeyMoveApproval.Stored);
        (await fleet.Operations.GetStatusAsync(InstanceMoveFleet.Group, Ct))!.Approvals.Should().Contain(KeyMoveApprovalKinds.StreamDrainDiscard);

        await fleet.SetFlagAsync(Done);
        await fleet.AdvanceAsync(KeyMoveStates.Done, steps: 12);
    }

    internal static async Task StepsAsync(InstanceMoveFleet fleet, int steps)
    {
        for (var step = 0; step < steps; step++)
        {
            fleet.Clock.Advance(TimeSpan.FromSeconds(10));
            await fleet.StepAsync();
        }
    }

    internal static async Task SourceDrainedAsync(InstanceMoveFleet fleet) =>
        (await fleet.SourceDataKeysAsync()).Should().BeEmpty("the drain moved every data key off the source");

    private static async Task WriteBothAsync(InstanceMoveFleet fleet, string round)
    {
        await WriteAsync(fleet, round);
        await fleet.Cache(0, OtherCacheName).SetAsync($"{OtherCacheName}:{round}", new Item(round), token: Ct);
    }

    private static async Task WriteAsync(InstanceMoveFleet fleet, string round)
    {
        for (var i = 0; i < 3; i++)
        {
            await fleet.Cache(0).SetAsync($"items:{round}:{i}", new Item(round), token: Ct);
        }
    }

    // Reads every key from the nodes; a read the library could not answer is a miss, which the history lists as a violation.
    private static async Task ReadAllAsync(InstanceMoveFleet fleet, InstanceMoveHistory history, string when, params int[] nodes)
    {
        foreach (var key in history.Keys)
        {
            foreach (var node in nodes)
            {
                await history.ReadAsync(fleet.Cache(node), key, when, Ct);
            }
        }
    }

    private static async Task SweptAsync(InstanceMoveFleet fleet)
    {
        for (var step = 0; step < 10 && await PendingSweepAsync(fleet); step++)
        {
            await fleet.StepAsync();
        }

        (await PendingSweepAsync(fleet)).Should().BeFalse(fleet.Diagnostics());
        (await fleet.StateAsync()).Should().Match<StateRecord>(state => state.State == KeyMoveStates.Off && state.Durable);
    }

    private static async Task<bool> PendingSweepAsync(InstanceMoveFleet fleet) =>
        (await fleet.StateAsync()) is var state && state.Field(StateFields.DestinationSweepPending) == state.Id;

    // One replica more than a server without one lists, or one fewer than a server with one.
    private static (string Count, string Refusal) WrongCount() => TwoServerFixture.Replicas == "0" ? ("1", "replica_unhealthy") : ("0", "replicas_mismatch");

    private static InstanceMoveFleet.FleetOptions WithReplicaCounts(Dictionary<string, string> settings) => new() { UnsetReplicaCount = true, RouterSettings = settings };

    private async Task<InstanceMoveFleet> StartTwoStreamsAsync()
    {
        var fleet = await InstanceMoveFleet.StartAsync(fixture, new InstanceMoveFleet.FleetOptions
        {
            Caches = [InstanceMoveFleet.StringCache(InstanceMoveFleet.CacheName), InstanceMoveFleet.StringCache(OtherCacheName)],
        });
        await fleet.SetFlagAsync(Copying);
        await fleet.StampDryRunAsync();
        await fleet.AdvanceAsync(KeyMoveStates.Preparing);

        // A node makes its group on a cache's stream at its first use of the cache.
        await fleet.Cache(1, OtherCacheName).GetAsync($"{OtherCacheName}:first", token: Ct);
        await WriteBothAsync(fleet, "first");
        await fleet.ReplaceNodeAsync(1);
        await WriteBothAsync(fleet, "preparing");
        await fleet.AdvanceAsync(KeyMoveStates.Copying);
        await fleet.SetFlagAsync(Copied);
        await fleet.AdvanceAsync(KeyMoveStates.Copied);
        await WriteBothAsync(fleet, "copied");
        return fleet;
    }

    // Each stage writes keys of its own once through one node and removes one key of the stage before, then both nodes read every key written so far.
    internal sealed class Load(InstanceMoveFleet fleet, InstanceMoveHistory history)
    {
        private const int Keys = 3;
        private int _stage;

        public async Task StageAsync(string stage)
        {
            var round = _stage++;
            var writer = fleet.Cache(round % 2);
            for (var i = 0; i < Keys; i++)
            {
                // The last key has an expiry, which a copy keeps a record of; the others have none.
                await history.SetAsync(writer, $"items:{round}:k{i}", new Item($"s{round}k{i}"), stage, Ct, i == Keys - 1 ? TimeSpan.FromDays(1) : null);
            }

            if (round > 0)
            {
                await history.RemoveAsync(writer, $"items:{round - 1}:k0", stage, Ct);
                await OverwriteAsync(writer, $"items:{round - 1}:k1", new Item($"s{round}over"), stage);
            }

            if (fleet.LocalCap > TimeSpan.Zero)
            {
                await OverwriteLocalAsync(round, stage);
            }

            foreach (var key in history.Keys)
            {
                await history.ReadAsync(fleet.Cache(0), key, stage, Ct);
                await history.ReadAsync(fleet.Cache(1), key, stage, Ct);
            }
        }

        // The node of this round did not write the key in the round before, so it overwrites the other node's value.
        private async Task OverwriteAsync(ICache<Item> writer, string key, Item value, string stage)
        {
            await history.SetAsync(writer, key, value, stage, Ct);
            await history.ReadUnderFaultAsync(fleet.Cache(0), key, stage, Ct);
            await history.ReadUnderFaultAsync(fleet.Cache(1), key, stage, Ct);
        }

        // Both nodes read the first value, so both may keep a copy of it. The node that did not write the second may serve
        // that copy until the event of the write reaches it, and no longer than the cache keeps a local copy.
        private async Task OverwriteLocalAsync(int round, string stage)
        {
            var first = fleet.Cache(round % 2, InstanceMoveFleet.LocalCacheName);
            var second = fleet.Cache((round + 1) % 2, InstanceMoveFleet.LocalCacheName);
            var key = $"local:{round}";
            await history.Local.SetAsync(first, key, new Item($"l{round}a"), stage, Ct);
            await history.Local.ReadAsync(first, key, stage, Ct);
            await history.Local.ReadAsync(second, key, stage, Ct);
            await history.Local.SetAsync(second, key, new Item($"l{round}b"), stage, Ct);
            fleet.Clock.Advance(fleet.LocalCap);
            await history.Local.ReadUnderFaultAsync(first, key, stage, Ct);
            await history.Local.ReadUnderFaultAsync(second, key, stage, Ct);
        }
    }
}
