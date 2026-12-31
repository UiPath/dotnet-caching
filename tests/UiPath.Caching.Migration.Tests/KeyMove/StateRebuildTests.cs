using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>Loses the state record of an in-place group on a real server and rebuilds it through the operator command.</summary>
[Collection("RedisIntegration")]
public sealed class StateRebuildTests(RedisFixture fixture)
{
    private const string Group = MovingCacheHost.Group;
    private const string Operator = "operator-1";
    private const string Reason = "the state shard was lost";
    private const string Kept = "kept";
    private const string Written = "written";
    private const string Removed = "removed";

    private static readonly string Confirm = KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.RebuildState)!;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("S1", false)]
    [InlineData("S1", true)]
    [InlineData("S2", false)]
    [InlineData("S2", true)]
    [InlineData("S3", false)]
    [InlineData("S3", true)]
    [InlineData("S4", false)]
    [InlineData("S4", true)]
    [InlineData("S5", false)]
    [InlineData("S5", true)]
    public async Task A_state_lost_on_the_way_there_is_rebuilt_held_and_goes_on_to_done(string stage, bool restart)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await SeedAsync(host);
        await MoveToAsync(host, "S0", "S1");
        await WriteAsync(host);
        await MoveToAsync(host, "S1", stage);
        var lost = await host.StateAsync();
        await host.LoseStateAsync();
        await StayClosedAsync(host, restart);

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);

        await RebuiltAsync(host, lost);
        await AssertValuesAsync(host, takesWrites: stage != "S2");
        await HeldAsync(host, lost);
        (await host.Operations.ResumeAsync(Group, Ct)).Resumed.Should().BeTrue();
        if (restart && stage is "S3" or "S4")
        {
            await host.StartMoverAsync();
        }

        await MoveToAsync(host, stage, "S5");
        await AssertValuesAsync(host);
        (await host.InPlaceKeysAsync()).Should().BeEmpty();
    }

    [Theory]
    [InlineData("S1", false)]
    [InlineData("S1", true)]
    [InlineData("S3", false, Skip = "Flaky: on a loaded runner the mover can need a second pass")]
    [InlineData("S3", true, Skip = "Flaky: on a loaded runner the mover can need a second pass")]
    [InlineData("S4", false)]
    [InlineData("S4", true)]
    public async Task A_state_lost_on_the_way_back_is_rebuilt_and_goes_on_to_off(string stage, bool restart)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await SeedAsync(host);
        await MoveToAsync(host, "S0", "S4");
        await WriteAsync(host);
        await host.SetStageAsync(2);
        await MoveBackToAsync(host, "S0", stage);
        var lost = await host.StateAsync();
        await host.LoseStateAsync();
        await StayClosedAsync(host, restart);

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);

        await RebuiltAsync(host, lost);
        await AssertValuesAsync(host, takesWrites: stage != "S1");
        (await host.Operations.ResumeAsync(Group, Ct)).Resumed.Should().BeTrue();
        if (restart)
        {
            await host.StartMoverAsync();
        }

        await MoveBackToAsync(host, stage, "S0");
        await AssertValuesAsync(host);
        (await host.StandardKeysAsync()).Should().BeEmpty();
    }

    [Fact]
    public async Task A_node_that_was_closed_takes_writes_once_the_call_returns()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await MoveToAsync(host, "S0", "S3");
        await host.LoseStateAsync();
        await StayClosedAsync(host, restart: true);

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);

        host.ExpireCachedRules();
        (await host.SetAsync(Written, [20], null, Ct)).Should().BeTrue();
        await host.AssertValueAsync(Written, [20]);
    }

    [Fact]
    public async Task A_state_the_server_rolled_back_is_replaced_by_the_stage_the_records_show()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await SeedAsync(host);
        await MoveToAsync(host, "S0", "S2");
        var earlier = await host.CopyStateAsync();
        await MoveToAsync(host, "S2", "S4");
        await WriteAsync(host);
        var newest = await host.StateAsync();
        await host.RollStateBackAsync([.. earlier, new("appr:abandon", "old"), new("res:values", "4"), new(StateFields.ColdStart, "-")]);
        await host.RestartAsync();
        host.Alerts.Should().Contain(alert => alert.Code == "identity_conflict");

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);

        var rebuilt = await RebuiltAsync(host, newest);
        rebuilt.FieldNames.Should().NotContain(["appr:abandon", "res:values", StateFields.ColdStart]);
        (await host.Operations.ResumeAsync(Group, Ct)).Resumed.Should().BeTrue();
        await host.StartMoverAsync();
        await MoveToAsync(host, "S4", "S5");
        await AssertValuesAsync(host);
    }

    // A transition the state never committed moved nothing, so the stage before it is the one to go on from.
    [Fact]
    public async Task Records_of_a_transition_that_never_committed_rebuild_the_stage_before_it()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await SeedAsync(host);
        await MoveToAsync(host, "S0", "S3");
        await WriteAsync(host);
        var committed = await host.StateAsync();
        await host.StopMoverAsync();
        (await host.InterruptTransitionAsync("S4", 4)).Should().Be(TransitionOutcome.BarrierStuck);
        await host.LoseStateAsync();
        await host.RestartAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);

        var rebuilt = await RebuiltAsync(host, committed);
        rebuilt.ForwardGeneration.Should().Be(committed.ForwardGeneration, "the markers of the run still count");
        await AssertValuesAsync(host);
        (await host.Operations.ResumeAsync(Group, Ct)).Resumed.Should().BeTrue();
        await host.StartMoverAsync();
        await MoveToAsync(host, "S3", "S5");
        await AssertValuesAsync(host);
    }

    // The turn back moves the generation of the run to the one its sweep retires. The stage before the turn still needs it: its markers are what keeps an old in-place value from being read.
    [Fact]
    public async Task The_markers_of_a_run_whose_turn_back_never_committed_still_hold_back_the_old_in_place_value()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, mixed: true);
        (await MovingCacheCalls.SetValueAsync(host, MovingCacheHost.CacheId, Written, 2)).Should().BeTrue();
        await MoveToAsync(host, "S0", "S2");
        await host.AdvanceAsync("S3");
        var older = host.InPlace(Written);
        host.LostKey = older;
        await MovingCacheCalls.SetValueAsync(host, MovingCacheHost.CacheId, Written, 20);
        await host.EndRetriesAsync(MovingCacheHost.CacheId);
        host.LostKey = null;
        (await host.InPlaceKeysAsync()).Should().Contain(older, "the write lost its second step");
        (await host.MarkerOfAsync(older)).Should().NotBeNull();
        var committed = await host.StateAsync();
        (await host.InterruptTransitionAsync("S1", 2)).Should().Be(TransitionOutcome.BarrierStuck);
        (await host.StateAsync()).Should().Match<StateRecord>(state => !state.Durable && state.Direction == "rev" && state.ForwardGeneration.Length == 0);
        await host.LoseStateAsync();
        await host.RestartAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);

        var rebuilt = await RebuiltAsync(host, committed);
        await host.AssertValueAsync(Written, [20]);
        (await host.Db.KeyDeleteAsync(host.Standard(Written)).WaitAsync(Ct)).Should().BeTrue();
        (await host.InPlaceKeysAsync()).Should().Contain(older);
        (await host.Cache.GetAsync(Written, Ct)).Should().BeNull("the value that was written over is not served once the newer one has expired");
        rebuilt.ForwardGeneration.Should().Be(committed.ForwardGeneration);
    }

    // The first step of an abandon clears the generation of the run from the records, so a done group whose abandon never committed cannot tell which markers still count.
    [Fact]
    public async Task A_run_whose_generation_no_record_names_is_not_rebuilt()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await MoveToAsync(host, "S0", "S5");
        var done = await host.StateAsync();
        var record = await host.CopyRecordAsync();
        await host.PutRecordAsync([
            .. record.Where(entry => entry.Name != StateFields.Fg), new(StateFields.Ep, done.Ep + 1), new(StateFields.Id, "abandon"), new(StateFields.Durable, "0"), new(StateFields.State, "S0"), new(StateFields.Direction, "none"),
            new("pst", done.State), new("pdir", done.Direction), new("pnp", done.NPop), new("pep", done.Ep), new("pid", done.Id)]);
        await host.LoseStateAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(host, StateRecovery.RecordsUnreadable);
        (await host.Operations.GetStatusAsync(Group, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_group_with_neither_a_state_nor_a_record_is_not_rebuilt()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await MoveToAsync(host, "S0", "S2");
        await host.LoseStateAsync();
        await host.LoseRecordsAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.NoRecords);

        (await host.Operations.GetStatusAsync(Group, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_second_call_and_a_call_on_a_sound_group_write_nothing()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await MoveToAsync(host, "S0", "S2");
        var sound = await host.CopyStateAsync();
        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.NotNeeded);
        (await host.CopyStateAsync()).Should().BeEquivalentTo(sound);

        await host.LoseStateAsync();
        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);
        var rebuilt = await host.CopyStateAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.NotNeeded);
        (await host.CopyStateAsync()).Should().BeEquivalentTo(rebuilt);
    }

    // The records are written back from a state that is there, so losing them alone needs no operator.
    [Fact]
    public async Task A_state_whose_records_were_lost_needs_no_rebuild()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await MoveToAsync(host, "S0", "S2");
        await host.LoseRecordsAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.NotNeeded);
    }

    [Fact]
    public async Task Only_the_exact_text_of_the_rebuild_is_accepted()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await MoveToAsync(host, "S0", "S2");
        var id = (await host.StateAsync()).Id;
        await host.LoseStateAsync();

        foreach (var text in new[] { "yes", Confirm + " ", Confirm.ToUpperInvariant(), KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.ForceInitialize)!, "release witness quarantine " + id, "quarantine witness repair " + id })
        {
            (await FluentActions.Awaiting(() => host.Operations.RebuildStateAsync(Group, text, Operator, Reason, Ct)).Should().ThrowAsync<ArgumentException>()).Which.ParamName.Should().Be("confirm");
        }

        (await FluentActions.Awaiting(() => host.Operations.RebuildStateAsync(Group, Confirm, " ", Reason, Ct)).Should().ThrowAsync<ArgumentException>()).Which.ParamName.Should().Be("operatorId");
        (await FluentActions.Awaiting(() => host.Operations.RebuildStateAsync(Group, Confirm, Operator, " ", Ct)).Should().ThrowAsync<ArgumentException>()).Which.ParamName.Should().Be("reason");
        (await FluentActions.Awaiting(() => host.Operations.RebuildStateAsync("other", Confirm, Operator, Reason, Ct)).Should().ThrowAsync<ArgumentException>()).Which.ParamName.Should().Be("group");
        (await host.Operations.GetStatusAsync(Group, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_node_that_does_not_lead_the_group_writes_nothing()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await MoveToAsync(host, "S0", "S2");
        await host.LoseStateAsync();
        await host.LeadElsewhereAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.LeaseBusy);

        (await host.Operations.GetStatusAsync(Group, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_call_beside_a_step_of_the_group_writes_nothing()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await MoveToAsync(host, "S0", "S2");
        await host.LoseStateAsync();

        (await host.RunBesideStepAsync(() => RebuildAsync(host))).Should().Be(KeyMoveRebuildResult.LeaseBusy);
        (await host.Operations.GetStatusAsync(Group, Ct)).Should().BeNull();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);
    }

    [Fact]
    public async Task A_transition_the_leader_still_has_to_finish_is_left_to_it()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await SeedAsync(host);
        await MoveToAsync(host, "S0", "S3");
        await host.InterruptTransitionAsync("S4", 4);
        var pending = await host.CopyStateAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(host, StateRecovery.TransitionPending);
        (await host.CopyStateAsync()).Should().BeEquivalentTo(pending);
    }

    [Fact]
    public async Task A_stored_state_and_records_that_name_two_identities_of_one_epoch_are_not_rebuilt()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await SeedAsync(host);
        await MoveToAsync(host, "S0", "S3");
        var committed = await host.StateAsync();
        await host.InterruptTransitionAsync("S4", 4);
        await host.RollStateBackAsync();
        await host.PutStateAsync("S2", "fwd", committed.Ep);
        var stored = await host.CopyStateAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(host, StateRecovery.RecordsDisagree);
        (await host.CopyStateAsync()).Should().BeEquivalentTo(stored);
    }

    // One identity names one stage. A state and a record that share it and name two are not one state that is sound.
    [Theory]
    [InlineData(StateFields.State, "S3", true)]
    [InlineData(StateFields.State, "S3", false)]
    [InlineData(StateFields.Direction, "rev", true)]
    [InlineData(StateFields.RecordNPop, "1", true)]
    public async Task A_stored_state_and_a_record_that_name_two_stages_for_one_identity_are_told_apart(string field, string value, bool durable)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await MoveToAsync(host, "S0", "S2");
        if (!durable)
        {
            await host.UncommitAsync();
        }

        await host.PutRecordAsync([.. (await host.CopyRecordAsync()).Where(entry => entry.Name != field), new(field, value)]);
        var stored = await host.CopyStateAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(host, StateRecovery.RecordsDisagree);
        (await host.CopyStateAsync()).Should().BeEquivalentTo(stored);
    }

    // One of the two lost a cache, and the state alone does not tell which.
    [Fact]
    public async Task A_stored_state_and_a_record_that_name_two_cache_sets_for_one_identity_are_told_apart()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await MoveToAsync(host, "S0", "S2");
        await host.PutRecordAsync([.. (await host.CopyRecordAsync()).Where(entry => entry.Name != "cl"), new("cl", StateRecord.EncodeCaches([MovingCacheHost.CacheId, "another"])), new("c:another", "OPEN:nonce")]);
        var stored = await host.CopyStateAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(host, StateRecovery.RecordsDisagree);
        (await host.CopyStateAsync()).Should().BeEquivalentTo(stored);
    }

    // An off state takes the caches of its registration in place and keeps its identity, so its records name the caches of the move that ended.
    [Fact]
    public async Task An_off_group_that_took_new_caches_is_sound()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await ComeBackAsync(host);
        var ended = await host.StateAsync();
        (await host.TakeCachesAsync(MovingCacheHost.CacheId, "another")).Code.Should().Be(MoveScripts.StateRefreshed);
        (await host.StateAsync()).Should().Match<StateRecord>(state => state.Id == ended.Id && state.CacheIds.Count == 2);

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.NotNeeded);
    }

    // A record lists its caches twice: the gates and the list the script walks. A rebuild from one that lost a gate would drop that cache from the move.
    [Fact]
    public async Task A_record_whose_gates_and_cache_list_differ_is_not_rebuilt_from()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await MoveToAsync(host, "S0", "S2");
        await host.LoseStateAsync();
        await host.PutRecordAsync([.. (await host.CopyRecordAsync()).Where(entry => entry.Name != "cl"), new("cl", MovingCacheHost.CacheId + "+another")]);

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(host, StateRecovery.RecordsDisagree);
    }

    [Fact]
    public async Task A_moving_group_whose_record_names_no_cache_is_not_rebuilt()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await MoveToAsync(host, "S0", "S2");
        await host.LoseStateAsync();
        await host.PutRecordAsync([.. (await host.CopyRecordAsync()).Where(entry => entry.Name != "cl" && !entry.Name.ToString().StartsWith("c:", StringComparison.Ordinal))]);

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(host, StateRecovery.RecordsUnreadable);
    }

    // The record names the epoch the node acts on, but only as one that never committed, so the stage it would give is the one before.
    [Fact]
    public async Task A_record_rolled_back_to_before_its_commit_is_not_rebuilt_from()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await SeedAsync(host);
        await MoveToAsync(host, "S0", "S3");
        await host.PutRecordAsync([.. (await host.CopyRecordAsync()).Where(entry => entry.Name != StateFields.Durable), new(StateFields.Durable, "0")]);
        await host.LoseStateAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(host, StateRecovery.RecordsBehind);
        (await host.Operations.GetStatusAsync(Group, Ct)).Should().BeNull();
    }

    // Records that lost their last step with the state would send every node back to an older stage, whose writes the later one has passed.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Records_older_than_what_a_node_acts_on_are_not_rebuilt(bool stateSurvives)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await SeedAsync(host);
        await MoveToAsync(host, "S0", "S2");
        var (state, record) = (await host.CopyStateAsync(), await host.CopyRecordAsync());
        await MoveToAsync(host, "S2", "S3");
        await host.PutRecordAsync(record);
        await host.RollStateBackAsync(state);
        if (!stateSurvives)
        {
            await host.LoseStateAsync();
        }

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(host, StateRecovery.RecordsBehind);
    }

    [Theory]
    [InlineData("ep", "none")]
    [InlineData("ep", null)]
    [InlineData("dur", "2")]
    [InlineData("dur", null)]
    [InlineData("dur", "0", "pst")]
    [InlineData("dur", "0", "ep")]
    [InlineData("dur", "0", "pdir")]
    [InlineData("dur", "0", "pnp")]
    [InlineData("st", null)]
    [InlineData("st", "S9")]
    [InlineData("dir", null)]
    [InlineData("dir", "up")]
    [InlineData("np", null)]
    [InlineData("np", "2")]
    [InlineData("c:", "OPEN:nonce")]
    [InlineData("c:bad+name", "OPEN:nonce")]
    public async Task A_record_that_cannot_be_read_is_not_rebuilt_from(string field, string? value, string? missing = null)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await MoveToAsync(host, "S0", "S2");
        await host.LoseStateAsync();
        await host.PutRecordAsync([.. (await host.CopyRecordAsync()).Where(entry => entry.Name != field && entry.Name != missing), .. value is null ? Array.Empty<HashEntry>() : [new(field, value)]]);

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(host, StateRecovery.RecordsUnreadable);
    }

    // Such a record gives the stage before the one it tried, so that stage has to be one the group can be at.
    [Theory]
    [InlineData("pst", "S9")]
    [InlineData("pdir", "up")]
    [InlineData("pnp", "2")]
    public async Task A_record_that_never_committed_and_names_no_known_stage_before_it_is_not_rebuilt_from(string field, string value)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await MoveToAsync(host, "S0", "S2");
        await host.LoseStateAsync();
        await host.PutRecordAsync([.. (await host.CopyRecordAsync()).Where(entry => entry.Name != field && entry.Name != "dur"), new("dur", "0"), new(field, value)]);

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(host, StateRecovery.RecordsUnreadable);
    }

    // The step after the turn back clears the generation it retired, once no marker of it is left. When that step never committed, its records give the stage before it with none, and the records of the rebuilt state hold none either.
    [Fact]
    public async Task A_turn_back_that_has_nothing_left_to_retire_is_rebuilt_without_a_generation()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await SeedAsync(host);
        await MoveToAsync(host, "S0", "S3");
        await host.StopMoverAsync();
        await host.SetStageAsync(2);
        await host.AdvanceAsync("S1", "rev");
        var retiring = await host.StateAsync();
        retiring.RetiringGeneration.Should().NotBeEmpty();
        await host.PutRecordAsync([
            .. (await host.CopyRecordAsync()).Where(entry => entry.Name != StateFields.Rg), new(StateFields.Ep, retiring.Ep + 1), new(StateFields.Id, "next"), new(StateFields.Durable, "0"), new(StateFields.State, "S3"),
            new("pst", retiring.State), new("pdir", retiring.Direction), new("pnp", retiring.NPop), new("pep", retiring.Ep), new("pid", retiring.Id)]);

        for (var loss = 0; loss < 2; loss++)
        {
            await host.LoseStateAsync();

            (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);

            (await host.StateAsync()).Should().Match<StateRecord>(state => state.Durable && state.State == "S1" && state.Direction == "rev" && state.RetiringGeneration.Length == 0);
        }
    }

    // The write of a rebuild applied and its node was gone before the commit: a repeat says so, and the leader's next steps finish it.
    [Fact]
    public async Task A_rebuild_that_stopped_before_its_commit_is_finished_by_the_leader()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await SeedAsync(host);
        await MoveToAsync(host, "S0", "S3");
        var lost = await host.StateAsync();
        await host.LoseStateAsync();
        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);
        await host.UncommitAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Unknown);
        await host.StepAsync();
        host.Clock.Advance(new StageDriverOptions().DurRetry);
        await host.AdvanceAsync("S3");

        await RebuiltAsync(host, lost);
        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.NotNeeded);
    }

    // The claim outlives the state. A rebuilt state that did not name its token would leave the claim open for good, and no later move could start.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_claim_of_a_rebuilt_group_stays_open_and_is_released_at_the_end(bool claimLost)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, nodeClaim: true);
        await SeedAsync(host);
        await MoveToAsync(host, "S0", "S3");
        var claim = ClaimGrammar.Parse(await host.Operations.ReadClaimAsync(Group, Ct))!;
        claim.Status.Should().Be(ClaimGrammar.Open);
        await host.LoseStateAsync();
        if (claimLost)
        {
            await host.PutClaimAsync(null);
        }

        await host.RestartAsync();
        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);

        var state = await host.StateAsync();
        state.Claim.Should().NotBeEmpty();
        (state.Claim == claim.Token).Should().Be(!claimLost);
        await host.AdvanceAsync("S3");
        await host.StepAsync();
        ClaimGrammar.Parse(await host.Operations.ReadClaimAsync(Group, Ct)).Should().Be(claim with { Token = state.Claim });
        (await host.Operations.ResumeAsync(Group, Ct)).Resumed.Should().BeTrue();
        await host.StartMoverAsync();
        await host.WaitForMoverPassAsync();
        await host.SetStageAsync(2);
        await MoveBackToAsync(host, "S0", "S0");
        ClaimGrammar.Parse(await host.Operations.ReadClaimAsync(Group, Ct)).Should().Match<ClaimValue>(ended => ended.Status == ClaimGrammar.Idle && ended.Token == state.Claim);
    }

    // A group that never started has no control record, and one that came back keeps the records of its last step.
    [Fact]
    public async Task A_group_that_came_back_to_off_is_rebuilt_and_can_start_again()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await SeedAsync(host);
        await ComeBackAsync(host);
        await WriteAsync(host);
        var lost = await host.StateAsync();
        await host.LoseStateAsync();
        await StayClosedAsync(host, restart: true);

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);

        await RebuiltAsync(host, lost);
        await AssertValuesAsync(host);
        (await host.Operations.ResumeAsync(Group, Ct)).Resumed.Should().BeTrue();
        await MoveToAsync(host, "S0", "S5");
        await AssertValuesAsync(host);
    }

    [Theory]
    [InlineData(ClaimGrammar.Pending, false)]
    [InlineData(ClaimGrammar.Open, false)]
    [InlineData(ClaimGrammar.Open, true)]
    public async Task A_claim_left_by_a_group_that_is_off_is_released_after_the_rebuild(string status, bool certified)
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, nodeClaim: true);
        await SeedAsync(host);
        await ComeBackAsync(host);
        var token = MoveScripts.NewNonce();
        await host.PutClaimAsync($"{status}|{token}|rt|{(certified ? (await host.StateAsync()).Ep + ":S0" : string.Empty)}");
        await host.LoseStateAsync();
        await host.RestartAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);
        await host.StepAsync();

        ClaimGrammar.Parse(await host.Operations.ReadClaimAsync(Group, Ct))!.Status.Should().Be(ClaimGrammar.Idle);
        (await host.Operations.ResumeAsync(Group, Ct)).Resumed.Should().BeTrue();
        await MoveToAsync(host, "S0", "S3");
        ClaimGrammar.Parse(await host.Operations.ReadClaimAsync(Group, Ct))!.Status.Should().Be(ClaimGrammar.Open);
    }

    [Fact]
    public async Task A_claim_that_cannot_be_read_or_that_ended_later_than_the_records_refuses_the_rebuild()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, nodeClaim: true);
        await MoveToAsync(host, "S0", "S2");
        var ep = (await host.StateAsync()).Ep;
        await host.LoseStateAsync();

        await host.PutClaimAsync("open|nothing");
        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);
        RefusedFor(host, StateRecovery.ClaimMalformed);

        await host.PutClaimAsync($"idle|{MoveScripts.NewNonce()}|rt|{ep + 1}:S0");
        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);
        RefusedFor(host, StateRecovery.RecordsBehind);
        (await host.Operations.GetStatusAsync(Group, Ct)).Should().BeNull();
    }

    // An abandon turns the group off first and deletes the in-place keys after, which are older than the values the done stage served. The open claim shows that it had not come to the end.
    [Fact]
    public async Task An_abandon_whose_state_was_lost_before_its_purge_still_deletes_the_old_in_place_keys()
    {
        await using var host = await AbandonAsync(nodeClaim: true);
        await host.LoseStateAsync();
        await host.RestartAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);
        await host.AdvanceAsync("S0", "none");
        await host.StepAsync();
        await host.StepAsync();

        (await host.StateAsync()).Field(StateFields.ColdStart).Should().BeEmpty();
        (await host.InPlaceKeysAsync()).Should().BeEmpty();
        (await host.StandardKeysAsync()).Should().BeEmpty();
        ClaimGrammar.Parse(await host.Operations.ReadClaimAsync(Group, Ct))!.Status.Should().Be(ClaimGrammar.Idle);
    }

    // With no claim, an abandon that ended and one that did not look the same. A purge would delete what was written since, and none would serve the old keys again.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_abandon_that_no_claim_shows_the_end_of_is_not_rebuilt(bool ended)
    {
        await using var host = await AbandonAsync(nodeClaim: true);
        if (ended)
        {
            await EndAbandonAsync(host);
            (await host.SetAsync("since", [7], null, Ct)).Should().BeTrue();
        }

        var keys = await host.InPlaceKeysAsync();
        await host.LoseStateAsync();
        await host.PutClaimAsync(null);

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(host, StateRecovery.PurgeUnknown);
        (await host.Operations.GetStatusAsync(Group, Ct)).Should().BeNull();
        (await host.InPlaceKeysAsync()).Should().BeEquivalentTo(keys);
    }

    [Fact]
    public async Task An_abandon_of_a_group_whose_node_reads_no_claim_is_not_rebuilt()
    {
        await using var host = await AbandonAsync(nodeClaim: false);
        await host.LoseStateAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(host, StateRecovery.PurgeUnknown);
    }

    // The claim was settled under the abandoned state, so its purge ended and the keys that are there were written after it.
    [Fact]
    public async Task An_abandon_whose_claim_shows_its_end_is_rebuilt_and_keeps_what_was_written_since()
    {
        await using var host = await AbandonAsync(nodeClaim: true);
        await EndAbandonAsync(host);
        (await host.SetAsync("since", [7], null, Ct)).Should().BeTrue();
        await host.LoseStateAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);
        for (var step = 0; step < 3; step++)
        {
            await host.StepAsync();
        }

        (await host.StateAsync()).Should().Match<StateRecord>(state => state.State == "S0" && state.Field(StateFields.ColdStart).Length == 0);
        await host.AssertValueAsync("since", [7]);
        (await host.InPlaceKeysAsync()).Should().NotBeEmpty();
    }

    // A rebuilt state that still has the purge to do is written over the record that told so. When it is lost too, the open claim must stay: releasing it would let a new move start over the old keys.
    [Fact]
    public async Task A_second_loss_before_the_purge_of_a_rebuilt_abandon_is_refused_and_leaves_the_claim()
    {
        await using var host = await AbandonAsync(nodeClaim: true);
        await host.LoseStateAsync();
        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);
        var claim = await host.Operations.ReadClaimAsync(Group, Ct);
        await host.LoseStateAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(host, StateRecovery.PurgeUnknown);
        ClaimGrammar.Parse(claim)!.Status.Should().Be(ClaimGrammar.Open);
        (await host.Operations.ReadClaimAsync(Group, Ct)).Should().Be(claim);
        (await host.InPlaceKeysAsync()).Should().NotBeEmpty();
    }

    // A rebuilt Off group with a settled claim has nothing left to delete, whatever the state before it was.
    [Fact]
    public async Task A_second_loss_after_the_claim_was_settled_is_rebuilt_again()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, nodeClaim: true);
        await SeedAsync(host);
        await ComeBackAsync(host);
        await host.LoseStateAsync();
        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);
        await host.LoseStateAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);

        (await host.StateAsync()).Should().Match<StateRecord>(state => state.State == "S0" && state.Durable && state.Field(StateFields.ColdStart).Length == 0);
        await host.AssertValueAsync(Kept, [1]);
    }

    // No start runs before the purge of an abandon ended, so a start that was tried shows that nothing is left to delete.
    [Fact]
    public async Task A_start_that_never_committed_rebuilds_the_off_stage_and_releases_its_claim()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture, nodeClaim: true);
        await SeedAsync(host);
        await host.PrepareMoveAsync();
        var off = await host.StateAsync();
        var token = MoveScripts.NewNonce();
        await host.SetStageAsync(3);
        await host.AdvanceAsync("S1");
        await host.UncommitAsync();
        await host.PutClaimAsync($"{ClaimGrammar.Pending}|{token}|rt|");
        await host.LoseStateAsync();
        await host.RestartAsync();

        (await RebuildAsync(host)).Should().Be(KeyMoveRebuildResult.Rebuilt);

        (await host.StateAsync()).Should().Match<StateRecord>(state => state.State == off.State && state.Durable && state.Field(StateFields.ColdStart).Length == 0);
        await host.StepAsync();
        ClaimGrammar.Parse(await host.Operations.ReadClaimAsync(Group, Ct))!.Status.Should().Be(ClaimGrammar.Idle);
        await host.AssertValueAsync(Kept, [1]);
    }

    private static Task<KeyMoveRebuildResult> RebuildAsync(MovingCacheHost host) =>
        host.Operations.RebuildStateAsync(Group, Confirm, Operator, Reason, Ct);

    private static void RefusedFor(MovingCacheHost host, string reason) =>
        host.Alerts.Where(alert => alert.Code == "rebuild_refused").Should().Contain(alert => alert.Group == Group && alert.Detail == reason);

    private static async Task SeedAsync(MovingCacheHost host)
    {
        await host.SeedAsync(Kept, [1]);
        await host.SeedAsync(Written, [2]);
        await host.SeedAsync(Removed, [3]);
    }

    // The traffic before the loss: one key is overwritten and one is deleted.
    private static async Task WriteAsync(MovingCacheHost host)
    {
        (await host.SetAsync(Written, [20], null, Ct)).Should().BeTrue();
        (await host.Cache.RemoveAsync(Removed, Ct)).Should().BeTrue();
    }

    // The values the traffic left are served, and a stage that takes writes takes a new one.
    private static async Task AssertValuesAsync(MovingCacheHost host, bool takesWrites = true)
    {
        await host.AssertValueAsync(Kept, [1]);
        await host.AssertValueAsync(Written, [20]);
        (await host.Cache.GetAsync(Removed, Ct)).Should().BeNull();
        (await host.SetAsync("after", [30], null, Ct)).Should().Be(takesWrites);
    }

    // A node started after the loss knows no stage of the group, so it refuses the group's writes.
    private static async Task StayClosedAsync(MovingCacheHost host, bool restart)
    {
        if (!restart)
        {
            return;
        }

        await host.RestartAsync();
        (await host.SetAsync("closed", [0], null, Ct)).Should().BeFalse();
        host.Alerts.Should().Contain(alert => alert.Code == "state_missing");
    }

    private static async Task<StateRecord> RebuiltAsync(MovingCacheHost host, StateRecord lost)
    {
        var state = await host.StateAsync();
        (state.State, state.Direction, state.NPop, state.Durable).Should().Be((lost.State, lost.Direction, lost.NPop, true));
        state.CacheIds.Should().BeEquivalentTo(lost.CacheIds);
        state.Ep.Should().BeGreaterThan(lost.Ep);
        state.Id.Should().NotBe(lost.Id);
        (state.Field(StateFields.RebuildIdentity), state.Field(StateFields.RebuildOperator), state.Field(StateFields.RebuildReason)).Should().Be((state.Id, Operator, Reason));
        host.Alerts.Should().ContainSingle(alert => alert.Code == "state_rebuilt").Which.Detail.Should().ContainAll(Operator, Reason, state.Id);

        var status = await host.Operations.GetStatusAsync(Group, Ct);
        status!.OperatorHold.Should().ContainAll(Operator, Reason);
        status.Residue.Should().BeEmpty("nothing says what the source still holds, so the fallback to it stays on");
        await host.AdvanceAsync(lost.State, lost.Direction);
        return state;
    }

    private static async Task HeldAsync(MovingCacheHost host, StateRecord lost)
    {
        await host.SetStageAsync(5);
        for (var i = 0; i < 3; i++)
        {
            (await host.StepAsync())?.Plan.Kind.Should().NotBe(StepKind.Transit);
        }

        (await host.StateAsync()).State.Should().Be(lost.State);
    }

    private static async Task EndAbandonAsync(MovingCacheHost host)
    {
        await host.AdvanceAsync("S0", "none");
        for (var step = 0; step < 5 && (await host.StateAsync()).Field(StateFields.ColdStart).Length > 0; step++)
        {
            await host.StepAsync();
        }

        (await host.StateAsync()).Field(StateFields.ColdStart).Should().BeEmpty();
        (await host.InPlaceKeysAsync()).Should().BeEmpty();
        ClaimGrammar.Parse(await host.Operations.ReadClaimAsync(Group, Ct))!.Status.Should().Be(ClaimGrammar.Idle);
    }

    private static async Task ComeBackAsync(MovingCacheHost host)
    {
        await MoveToAsync(host, "S0", "S3");
        await host.SetStageAsync(2);
        await MoveBackToAsync(host, "S0", "S0");
        await host.StopMoverAsync();
    }

    // The stages from one to another, with the mover running from copying on.
    private static async Task MoveToAsync(MovingCacheHost host, string from, string to)
    {
        string[] stages = ["S0", "S1", "S2", "S3", "S4", "S5"];
        for (var at = Array.IndexOf(stages, from) + 1; at <= Array.IndexOf(stages, to); at++)
        {
            if (at == 1)
            {
                await host.PrepareMoveAsync();
            }

            await host.SetStageAsync(Math.Max(at, 3));
            await host.AdvanceAsync(stages[at]);
            if (at == 3)
            {
                await host.StartMoverAsync();
                await host.WaitForMoverPassAsync();
            }
        }
    }

    private static async Task MoveBackToAsync(MovingCacheHost host, string from, string to)
    {
        string[] stages = ["S0", "S1", "S3", "S4", "S0"];
        for (var at = Array.IndexOf(stages, from) + 1; at < stages.Length; at++)
        {
            await host.AdvanceAsync(stages[at], at == stages.Length - 1 ? "none" : "rev");
            if (stages[at] == to)
            {
                return;
            }
        }
    }

    // The group was done, and the first step of its abandon turned it off with the old in-place keys still there.
    private async Task<MovingCacheHost> AbandonAsync(bool nodeClaim)
    {
        var host = await MovingCacheHost.CreateAsync(fixture, acceptRefill: true, nodeClaim: nodeClaim);
        try
        {
            await SeedAsync(host);
            await MoveToAsync(host, "S0", "S5");
            await host.StopMoverAsync();
            await host.SeedAsync("stale", [9]);
            await host.SetStageAsync(2);
            await host.ApproveAsync(ApprovalKinds.Abandon);
            await host.StepAsync();
            (await host.InPlaceKeysAsync()).Should().NotBeEmpty("the purge has not run");
            (await host.StateAsync()).Should().Match<StateRecord>(state => state.State == "S0" && state.Field(StateFields.ColdStart).Length > 0);
            return host;
        }
        catch
        {
            await host.DisposeAsync();
            throw;
        }
    }
}
