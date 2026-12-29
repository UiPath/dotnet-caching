using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>Loses the state record of an instance move group on two real servers and rebuilds it through the operator command.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceStateRebuildTests(TwoServerFixture fixture)
{
    private const string Group = InstanceMoveFleet.Group;
    private const string Operator = "operator-1";
    private const string Reason = "the state was lost";
    private const string Back = "rev";
    private const string Token = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

    private static readonly string Confirm = KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.RebuildState)!;

    private static readonly (string Stage, int Flag)[] Forward =
        [(KeyMoveStates.Preparing, 3), (KeyMoveStates.Copying, 3), (KeyMoveStates.Copied, 4), (KeyMoveStates.Done, 5)];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(KeyMoveStates.Preparing)]
    [InlineData(KeyMoveStates.Copying)]
    [InlineData(KeyMoveStates.Copied)]
    public async Task A_state_lost_on_the_way_there_is_rebuilt_held_and_goes_on_to_done(string stage)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        (await fleet.Cache(0).SetAsync("items:kept", new Item("v1"), token: Ct)).Should().BeTrue();
        await fleet.StampDryRunAsync();
        await MoveAsync(fleet, KeyMoveStates.Off, stage);
        var lost = await fleet.StateAsync();
        await fleet.DropStateAsync();
        await fleet.ReplaceNodeAsync(1);
        await fleet.ReadStateAsync();
        (await fleet.Cache(1).SetAsync("items:closed", new Item("v0"), token: Ct)).Should().BeFalse("a node started after the loss knows no stage");

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Rebuilt, fleet.Diagnostics());

        await RebuiltAsync(fleet, lost);
        (await fleet.Cache(1).GetAsync("items:kept", Ct)).Should().Be(new Item("v1"));
        await fleet.SetFlagAsync(5);
        for (var step = 0; step < 3; step++)
        {
            (await fleet.StepAsync())?.Plan.Kind.Should().NotBe(StepKind.Transit, "the group is held");
        }

        (await fleet.Operations.ResumeAsync(Group, Ct)).Resumed.Should().BeTrue();
        await MoveAsync(fleet, stage, KeyMoveStates.Done);
        (await fleet.Cache(1).GetAsync("items:kept", Ct)).Should().Be(new Item("v1"));
        (await fleet.Cache(0).SetAsync("items:kept", new Item("v2"), token: Ct)).Should().BeTrue();
    }

    [Theory]
    [InlineData(KeyMoveStates.Preparing)]
    [InlineData(KeyMoveStates.Copying)]
    [InlineData(KeyMoveStates.Copied)]
    public async Task A_state_lost_on_the_way_back_is_rebuilt_and_goes_on_to_off(string stage)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        (await fleet.Cache(0).SetAsync("items:kept", new Item("v1"), token: Ct)).Should().BeTrue();
        await fleet.StampDryRunAsync();
        await MoveAsync(fleet, KeyMoveStates.Off, KeyMoveStates.Copied);
        await fleet.SetFlagAsync(InstanceMoveFleet.Off);
        await fleet.AdvanceAsync(stage, Back);
        var lost = await fleet.StateAsync();
        await fleet.DropStateAsync();
        await fleet.ReadStateAsync();

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Rebuilt, fleet.Diagnostics());

        await RebuiltAsync(fleet, lost);
        (await fleet.Operations.ResumeAsync(Group, Ct)).Resumed.Should().BeTrue();
        await fleet.AdvanceAsync(KeyMoveStates.Off, "none", steps: 60);
        (await fleet.Cache(1).GetAsync("items:kept", Ct)).Should().Be(new Item("v1"));
    }

    // The control records alone do not prove that the nodes adopted the done state, so nothing is written over what they still serve.
    [Fact]
    public async Task A_done_state_that_was_lost_is_refused_with_its_reason()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.StampDryRunAsync();
        await MoveAsync(fleet, KeyMoveStates.Off, KeyMoveStates.Done);
        await fleet.DropStateAsync();

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Refused);

        fleet.Alerts.Should().Contain(alert => alert.Code == "rebuild_refused" && alert.Detail == "the terminal state has no surviving proof of adoption", fleet.Diagnostics());
        (await fleet.TryStateAsync()).Should().BeNull();
    }

    [Fact]
    public async Task Records_that_disagree_between_the_instances_are_refused()
    {
        await using var fleet = await LoseAtPreparingAsync();
        await SetRecordFieldAsync(RecordSide.Dst, fleet, StateFields.Id, "another");

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Refused);

        fleet.Alerts.Should().Contain(alert => alert.Code == "rebuild_refused" && alert.Detail == StateRecovery.RecordsDisagree, fleet.Diagnostics());
        (await fleet.TryStateAsync()).Should().BeNull();
    }

    // The repair may have been under way when its state was lost. Only a quarantine that names the repair settles that, and no operator command sends one.
    [Fact]
    public async Task Records_of_a_witness_repair_that_was_under_way_are_refused()
    {
        await using var fleet = await LoseAtPreparingAsync();
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var (records, key) = fleet.ControlRecord(side);
            await SetRecordFieldAsync(side, fleet, InstanceWitness.RepairIdentity, (await records.HashGetAsync(key, StateFields.Id)).ToString());
        }

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Refused);

        fleet.Alerts.Should().Contain(alert => alert.Code == "rebuild_refused" && alert.Detail.Contains("witness repair state was lost"), fleet.Diagnostics());
        (await fleet.TryStateAsync()).Should().BeNull();
    }

    // A state with no claim token has nothing to prove the move by on either instance, so its claims stay with no one to release them.
    [Theory]
    [InlineData("none", "none")]
    [InlineData("idle", "none")]
    [InlineData("open", "other")]
    [InlineData("open", "idle")]
    public async Task A_move_whose_claim_neither_side_shows_is_refused(string source, string mirror)
    {
        await using var fleet = await LoseAtPreparingAsync();
        await fleet.PutClaimsAsync(Claim(source), Claim(mirror));
        var claims = await fleet.ClaimsAsync();

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(fleet, StateRecovery.ClaimMissing);
        (await fleet.TryStateAsync()).Should().BeNull();
        (await fleet.ClaimsAsync()).Should().Equal(claims);
    }

    [Fact]
    public async Task A_move_back_whose_claim_neither_side_shows_is_refused()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.StampDryRunAsync();
        await MoveAsync(fleet, KeyMoveStates.Off, KeyMoveStates.Copied);
        await fleet.SetFlagAsync(InstanceMoveFleet.Off);
        await fleet.AdvanceAsync(KeyMoveStates.Preparing, Back);
        await fleet.DropStateAsync();
        await fleet.PutClaimsAsync(null, null);

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(fleet, StateRecovery.ClaimMissing);
        (await fleet.TryStateAsync()).Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_claim_that_one_side_lost_is_taken_from_the_other(bool sourceLost)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.StampDryRunAsync();
        await MoveAsync(fleet, KeyMoveStates.Off, KeyMoveStates.Preparing);
        var lost = await fleet.StateAsync();
        var claims = await fleet.ClaimsAsync();
        await fleet.DropStateAsync();
        await fleet.PutClaimsAsync(sourceLost ? null : claims[0], sourceLost ? claims[1] : null);

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Rebuilt, fleet.Diagnostics());

        (await fleet.StateAsync()).Claim.Should().Be(lost.Claim);
        await fleet.StepUpkeepAsync();
        (await fleet.ClaimsAsync()).Should().Equal(claims);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task A_claim_that_cannot_be_read_or_that_ended_later_than_the_records_is_refused(bool sourceMalformed, bool endedLater)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.StampDryRunAsync();
        await MoveAsync(fleet, KeyMoveStates.Off, KeyMoveStates.Preparing);
        var ep = (await fleet.StateAsync()).Ep;
        var claims = await fleet.ClaimsAsync();
        await fleet.DropStateAsync();
        await fleet.PutClaimsAsync(sourceMalformed ? "open|nothing" : claims[0], endedLater ? $"{claims[1]}{ep + 1}:S0" : sourceMalformed ? claims[1] : "open|nothing");

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(fleet, endedLater ? StateRecovery.RecordsBehind : StateRecovery.ClaimMalformed);
        (await fleet.TryStateAsync()).Should().BeNull();
        await fleet.PutClaimsAsync(claims[0], claims[1]);
    }

    // The move had ended and its state was lost before the claims of the two instances were released. They name the epoch that was lost, so only the rebuilt state can end them, and no move starts while they are open.
    [Theory]
    [InlineData(ClaimGrammar.Open, false)]
    [InlineData(ClaimGrammar.Open, true)]
    [InlineData(ClaimGrammar.Pending, false)]
    [InlineData(ClaimGrammar.Idle, true)]
    public async Task A_move_that_ended_before_copying_and_kept_its_claims_is_rebuilt_and_can_start_again(string status, bool certified)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.StampDryRunAsync();
        await MoveAsync(fleet, KeyMoveStates.Off, KeyMoveStates.Preparing);
        var token = (await fleet.StateAsync()).Claim;
        await fleet.SetFlagAsync(InstanceMoveFleet.Off);
        var off = await fleet.AdvanceAsync(KeyMoveStates.Off, "none");
        var claim = $"{status}|{token}|{InstanceMoveClaim.Descriptor}|{(certified ? off.Ep + ":S0" : string.Empty)}";
        await fleet.DropStateAsync();
        await fleet.PutClaimsAsync(claim, claim);

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Rebuilt, fleet.Diagnostics());
        await fleet.StepUpkeepAsync();

        (await fleet.ClaimsAsync()).Should().OnlyContain(value => ClaimGrammar.Parse(value)!.Status == ClaimGrammar.Idle, fleet.Diagnostics());
        (await fleet.StateAsync()).Should().Match<StateRecord>(state => state.State == KeyMoveStates.Off && state.Durable && state.Ep > off.Ep);
        (await fleet.Operations.ResumeAsync(Group, Ct)).Resumed.Should().BeTrue();
        await fleet.StampDryRunAsync();
        await MoveAsync(fleet, KeyMoveStates.Off, KeyMoveStates.Copying);
        (await fleet.StateAsync()).Claim.Should().NotBe(token);
    }

    [Theory]
    [InlineData("open", "none")]
    [InlineData("none", "open")]
    [InlineData("open", "other")]
    [InlineData("open", "idle")]
    public async Task A_move_that_ended_and_whose_two_claims_do_not_match_is_refused(string source, string mirror)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.StampDryRunAsync();
        await MoveAsync(fleet, KeyMoveStates.Off, KeyMoveStates.Preparing);
        await fleet.SetFlagAsync(InstanceMoveFleet.Off);
        await fleet.AdvanceAsync(KeyMoveStates.Off, "none");
        await fleet.DropStateAsync();
        await fleet.PutClaimsAsync(Claim(source), Claim(mirror));

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(fleet, StateRecovery.ClaimMissing);
        (await fleet.TryStateAsync()).Should().BeNull();
        await fleet.PutClaimsAsync(null, null);
    }

    // Only an earlier build turns a done instance move off, and its purge leaves no proof of its end on the claims.
    [Fact]
    public async Task A_done_move_that_was_turned_off_is_refused()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.StampDryRunAsync();
        await MoveAsync(fleet, KeyMoveStates.Off, KeyMoveStates.Done);
        await fleet.FlipOffAsync(await fleet.StateAsync());
        await fleet.DropStateAsync();

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(fleet, StateRecovery.PurgeUnknown);
        (await fleet.TryStateAsync()).Should().BeNull();
    }

    [Theory]
    [InlineData(StateFields.Ep, null)]
    [InlineData(StateFields.Ep, "none")]
    [InlineData(StateFields.Durable, null)]
    [InlineData(StateFields.Durable, "yes")]
    public async Task A_record_of_one_instance_that_cannot_be_read_is_refused(string field, string? value)
    {
        await using var fleet = await LoseAtPreparingAsync();
        await SetRecordFieldAsync(RecordSide.Dst, fleet, field, value);

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(fleet, StateRecovery.RecordsUnreadable);
        (await fleet.TryStateAsync()).Should().BeNull();
    }

    // The records of the two instances name one identity and one of them lost a cache, so the smaller set would drop that cache from the move.
    [Fact]
    public async Task Records_of_one_identity_that_name_two_cache_sets_are_refused()
    {
        await using var fleet = await LoseAtPreparingAsync();
        await SetRecordFieldAsync(RecordSide.Dst, fleet, "c:another", "OPEN:nonce");
        await SetRecordFieldAsync(RecordSide.Dst, fleet, "cl", null);

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(fleet, StateRecovery.RecordsDisagree);
    }

    [Fact]
    public async Task Records_of_one_identity_that_name_two_generations_are_refused()
    {
        await using var fleet = await LoseAtPreparingAsync();
        await SetRecordFieldAsync(RecordSide.Dst, fleet, StateFields.Fg, "another");

        (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Refused);

        RefusedFor(fleet, StateRecovery.RecordsDisagree);
    }

    // A node takes its acknowledgement back when the server puts an older state under it. It still says how far it went, and the node that is asked for the rebuild was started later and knows nothing.
    // Each server gets the node's entry by a write of its own, so the later epoch can be left on the source alone.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_peer_that_took_its_acknowledgement_back_still_tells_the_epoch_it_acted_on(bool sourceOnly)
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.StampDryRunAsync();
        await MoveAsync(fleet, KeyMoveStates.Off, KeyMoveStates.Preparing);
        var (source, sourceKey) = fleet.ControlRecord(RecordSide.Src);
        var (destination, destinationKey) = fleet.ControlRecord(RecordSide.Dst);
        var older = (State: await fleet.CopyStateAsync(), Source: await source.HashGetAllAsync(sourceKey), Destination: await destination.HashGetAllAsync(destinationKey));
        await MoveAsync(fleet, KeyMoveStates.Preparing, KeyMoveStates.Copying);
        await fleet.ApplyAsync();
        await fleet.RestoreStateAsync(older.State);
        await source.KeyDeleteAsync(sourceKey);
        await destination.KeyDeleteAsync(destinationKey);
        await source.HashSetAsync(sourceKey, older.Source);
        await destination.HashSetAsync(destinationKey, older.Destination);
        await fleet.ReleaseLeaseAsync();
        await fleet.ReplaceNodeAsync(1);
        await fleet.ApplyAsync();
        await fleet.DropStateAsync();
        if (sourceOnly)
        {
            await InstanceMoveFleet.ClearNodeListAsync(TwoServerFixture.Dst!);
        }

        (await RebuildAsync(fleet, 1)).Should().Be(KeyMoveRebuildResult.Refused, fleet.Diagnostics());

        RefusedFor(fleet, StateRecovery.RecordsBehind);
        (await fleet.TryStateAsync()).Should().BeNull();
    }

    [Fact]
    public async Task A_source_node_list_that_cannot_be_read_refuses_the_rebuild()
    {
        await using var fleet = await LoseAtPreparingAsync();
        await InstanceMoveFleet.ClearNodeListAsync(TwoServerFixture.Src!);
        var (source, _) = fleet.ControlRecord(RecordSide.Src);
        try
        {
            (await source.StringSetAsync(InstanceMoveFleet.NodeList, "not a list")).Should().BeTrue();

            (await RebuildAsync(fleet, 0)).Should().Be(KeyMoveRebuildResult.Refused);

            RefusedFor(fleet, KeyMoveNode.RedisUnavailable);
            (await fleet.TryStateAsync()).Should().BeNull();
        }
        finally
        {
            await InstanceMoveFleet.ClearNodeListAsync(TwoServerFixture.Src!);
        }
    }

    [Fact]
    public async Task Two_operators_on_two_nodes_rebuild_the_state_once()
    {
        await using var fleet = await InstanceMoveFleet.StartAsync(fixture);
        await fleet.StampDryRunAsync();
        await MoveAsync(fleet, KeyMoveStates.Off, KeyMoveStates.Preparing);
        var lost = await fleet.StateAsync();
        await fleet.DropStateAsync();

        var answers = await Task.WhenAll(RebuildAsync(fleet, 0), RebuildAsync(fleet, 1), RebuildAsync(fleet, 0), RebuildAsync(fleet, 1));

        answers.Should().ContainSingle(answer => answer == KeyMoveRebuildResult.Rebuilt, fleet.Diagnostics());
        answers.Should().OnlyContain(answer => answer == KeyMoveRebuildResult.Rebuilt || answer == KeyMoveRebuildResult.LeaseBusy || answer == KeyMoveRebuildResult.NotNeeded);
        (await fleet.StateAsync()).Should().Match<StateRecord>(state => state.Durable && state.Ep == lost.Ep + 1);
    }

    private static Task<KeyMoveRebuildResult> RebuildAsync(InstanceMoveFleet fleet, int node) =>
        fleet.OperationsOf(node).RebuildStateAsync(Group, Confirm, Operator, Reason, Ct);

    private static void RefusedFor(InstanceMoveFleet fleet, string reason) =>
        fleet.Alerts.Should().Contain(alert => alert.Code == "rebuild_refused" && alert.Detail == reason, fleet.Diagnostics());

    private static string? Claim(string kind) => kind switch
    {
        "open" => $"{ClaimGrammar.Open}|{Token}|{InstanceMoveClaim.Descriptor}|",
        "idle" => $"{ClaimGrammar.Idle}|{Token}|{InstanceMoveClaim.Descriptor}|",
        "other" => $"{ClaimGrammar.Open}|{Token.Replace('a', 'b')}|{InstanceMoveClaim.Descriptor}|",
        _ => null,
    };

    private static Task<bool> SetRecordFieldAsync(RecordSide side, InstanceMoveFleet fleet, string field, string? value)
    {
        var (records, key) = fleet.ControlRecord(side);
        return value is null ? records.HashDeleteAsync(key, field) : records.HashSetAsync(key, field, value);
    }

    private static async Task RebuiltAsync(InstanceMoveFleet fleet, StateRecord lost)
    {
        var state = await fleet.StateAsync();
        (state.State, state.Direction, state.NPop, state.Durable).Should().Be((lost.State, lost.Direction, lost.NPop, true));
        state.CacheIds.Should().BeEquivalentTo(lost.CacheIds);
        state.Claim.Should().Be(lost.Claim, "the claims on both instances name the move");
        state.Ep.Should().BeGreaterThan(lost.Ep);
        (await fleet.Operations.GetStatusAsync(Group, Ct))!.OperatorHold.Should().ContainAll(Operator, Reason);
        await fleet.ApplyAsync();
    }

    private static async Task MoveAsync(InstanceMoveFleet fleet, string from, string to)
    {
        var start = Array.FindIndex(Forward, step => step.Stage == from) + 1;
        foreach (var (stage, flag) in Forward[start..(Array.FindIndex(Forward, step => step.Stage == to) + 1)])
        {
            await fleet.SetFlagAsync(flag);
            await fleet.AdvanceAsync(stage);
        }
    }

    private async Task<InstanceMoveFleet> LoseAtPreparingAsync()
    {
        var fleet = await InstanceMoveFleet.StartAsync(fixture);
        try
        {
            await fleet.StampDryRunAsync();
            await MoveAsync(fleet, KeyMoveStates.Off, KeyMoveStates.Preparing);
            await fleet.DropStateAsync();
            return fleet;
        }
        catch
        {
            // Keys a fleet leaves on the destination refuse the start of every later instance move.
            await fleet.DisposeAsync();
            throw;
        }
    }
}
