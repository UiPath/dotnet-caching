using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The alert of a start that tolerated standard keys goes out once, when the start commits, whichever pass commits it.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StageDriverToleratedStartTests(RedisContainerFixture fixture)
{
    private const string Detail = "standard_keys:1/5,standard_no_ttl:0";

    private static readonly TimeSpan Ten = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task A_start_that_stalls_after_the_transit_raises_the_alert_when_a_resume_commits_it_and_once()
    {
        MarkerProbeSequence? probe = null;
        await using var kit = await CreateAsync(inner => probe = new MarkerProbeSequence(inner));
        kit.Facts.Claims = true;
        kit.Data.Standard = 1;
        await kit.PrepareAsync();
        kit.Claim.GuardBlocks = true;

        for (var step = 0; step < 4; step++)
        {
            await kit.StepAsync(Ten);
        }

        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S1" && !s.Durable, "the guard stopped the transition after TRANSIT");
        probe!.Blocked.Should().Contain("resume");
        kit.Alerts.Should().NotContain(a => a.Code == StartGates.StandardTolerated, "the start has not committed");

        kit.Claim.GuardBlocks = false;
        await kit.StepUntilAsync("S1", advance: Ten);
        await kit.StepAsync(Ten);

        kit.Alerts.Where(a => a.Code == StartGates.StandardTolerated).Should().ContainSingle().Which.Detail.Should().Be(Detail);
        (await kit.StateAsync()).Field(StateFields.StandardRules).Should().Be("1:1", "the rules went in with the transition the resume committed");
    }

    [Fact]
    public async Task A_start_that_commits_in_its_own_pass_raises_the_alert_once()
    {
        await using var kit = await CreateAsync();
        kit.Facts.Claims = true;
        kit.Data.Standard = 1;
        await kit.PrepareAsync();

        await kit.StepUntilAsync("S1");
        await kit.StepAsync();

        kit.Alerts.Where(a => a.Code == StartGates.StandardTolerated).Should().ContainSingle().Which.Detail.Should().Be(Detail);
    }

    [Fact]
    public async Task A_start_a_competing_claim_refuses_raises_no_alert_while_the_group_stays_off()
    {
        await using var kit = await CreateAsync();
        kit.Facts.Claims = true;
        kit.Data.Standard = 1;
        await kit.PrepareAsync();
        kit.Claim.Pend = ClaimOutcome.Refused;

        for (var step = 0; step < 3; step++)
        {
            await kit.StepAsync(Ten);
        }

        (await kit.StateAsync()).State.Should().Be("S0");
        kit.Alerts.Should().NotContain(a => a.Code == StartGates.StandardTolerated);

        kit.Claim.Pend = ClaimOutcome.Done;
        await kit.StepUntilAsync("S1");

        kit.Alerts.Where(a => a.Code == StartGates.StandardTolerated).Should().ContainSingle();
    }

    [Fact]
    public void The_alert_a_tolerated_start_left_with_its_transition_is_read_only_for_the_state_it_made()
    {
        var state = PlannerKit.State(fields: (StateFields.StandardTolerated, $"{PlannerKit.State().Id}:{Detail}"));

        StageDriver.ToleratedStandard(state).Should().Be(Detail);
        StageDriver.ToleratedStandard(state with { Id = "other" }).Should().BeNull("an earlier move's alert is not this one's");
        StageDriver.ToleratedStandard(PlannerKit.State()).Should().BeNull();
    }

    [Fact]
    public async Task A_start_whose_commit_was_uncertain_after_it_landed_raises_the_alert_before_the_group_goes_on()
    {
        await using var kit = await CreateAsync(inner => new LosingCompletion(inner), names: false);
        kit.Facts.Claims = true;
        kit.Data.Standard = 1;
        await kit.PrepareAsync();

        await kit.StepUntilAsync("S1");

        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.Durable && s.State == "S1", "the commit landed though the driver was told it did not");
        kit.Alerts.Should().NotContain(a => a.Code == StartGates.StandardTolerated, "the leader that started it never saw it complete");

        await kit.StepAsync();
        await kit.StepAsync();

        kit.Alerts.Where(a => a.Code == StartGates.StandardTolerated).Should().ContainSingle().Which.Detail.Should().Be(Detail);
        (await kit.StateAsync()).Field(StateFields.StandardTolerated).Should().BeEmpty("the alert is cleared from the state once raised");
        (await kit.StateAsync()).Field(StateFields.StandardRules).Should().Be("1:1", "the rules stay for the purge, unlike the alert");
    }

    [Fact]
    public async Task A_start_that_accepts_keys_stores_what_its_purge_may_delete_and_starts_the_count_again()
    {
        await using var kit = await CreateAsync();
        kit.Data.Standard = 1;
        var off = await kit.PrepareAsync();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, off.Id, [(StateFields.StandardRules, "9:0"), (StateFields.StandardPurged, "9")], []);

        var started = await kit.StepUntilAsync("S1");

        started.Field(StateFields.StandardRules).Should().Be("1:1", "one key was counted and the settings ask for a TTL");
        started.Field(StateFields.StandardPurged).Should().BeEmpty("the count of an earlier start is not this one's");
    }

    [Fact]
    public async Task A_start_that_accepts_no_key_stores_that_over_the_rules_and_the_count_an_earlier_start_left_and_purges_with_no_count()
    {
        await using var kit = await CreateAsync();
        var off = await kit.PrepareAsync();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, off.Id, [(StateFields.StandardRules, "9:0"), (StateFields.StandardPurged, "9")], []);

        var started = await kit.StepUntilAsync("S1");

        started.Field(StateFields.StandardRules).Should().Be("*:0", "every start stores its rules, so a state without them is not one a start wrote");
        started.Field(StateFields.StandardPurged).Should().BeEmpty();

        kit.Data.Standard = 2;
        await StepUntilPurgedAsync(kit, kit.Driver);

        kit.Data.Guards.Should().ContainSingle().Which.Revalidate.Should().Be(new PurgeRules(), "no TTL is asked and no count is held to, as before keys could be accepted");
    }

    [Theory]
    [InlineData(0, true)]
    [InlineData(50, false)]
    public async Task A_leader_with_other_settings_purges_by_the_rules_the_start_stored(int itsCap, bool itsRequireExpiry)
    {
        await using var kit = await CreateAsync();
        kit.Data.Standard = 1;
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Data.Guards.Should().BeEmpty("the start itself purges nothing");
        var other = kit.CreateDriver(options: kit.Options with { Leftovers = new KeyMoveLeftoverSettings { MaxStandardKeys = itsCap, RequireExpiry = itsRequireExpiry } });

        await StepUntilPurgedAsync(kit, other);

        kit.Data.Guards.Should().ContainSingle().Which.Revalidate.Should().Be(new PurgeRules(RequireExpiry: true, MaxKeys: 1), "the purge deletes what the start accepted, whoever leads");
    }

    [Fact]
    public async Task A_state_reasserted_after_a_loss_lets_its_purge_delete_no_standard_key()
    {
        await using var kit = await CreateAsync();
        kit.Data.Standard = 1;
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        await kit.Kit.Db.KeyDeleteAsync(kit.Kit.StateKey);

        (await kit.Kit.Recovery.ReassertAsync(kit.Group, "state lost", null, null, null, CancellationToken.None)).Outcome.Should().Be(RecoveryOutcome.Done);

        var rebuilt = await kit.StateAsync();
        rebuilt.State.Should().Be("S1");
        PurgeRules.Of(rebuilt).Should().Be(new PurgeRules(RequireExpiry: true, MaxKeys: 0), "what the start accepted went away with the state");
    }

    [Fact]
    public async Task A_state_recreated_from_a_peer_lets_its_purge_delete_no_standard_key()
    {
        await using var kit = await CreateAsync();
        kit.Data.Standard = 1;
        await kit.PrepareAsync();
        var started = await kit.StepUntilAsync("S1");
        await kit.Kit.Db.KeyDeleteAsync(kit.Kit.StateKey);

        (await kit.Kit.Recovery.RecreateAsync(kit.Group, [new PeerIdentity(started.State, started.Direction, started.Ep, started.Id)], ["a"], null, CancellationToken.None)).Outcome.Should().Be(RecoveryOutcome.Done);

        PurgeRules.Of(await kit.StateAsync()).Should().Be(new PurgeRules(RequireExpiry: true, MaxKeys: 0));
    }

    [Fact]
    public async Task A_reassert_over_a_state_that_is_still_there_keeps_the_rules_and_the_count_of_its_start()
    {
        await using var kit = await CreateAsync();
        kit.Data.Standard = 1;
        await kit.PrepareAsync();
        var started = await kit.StepUntilAsync("S1");
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, started.Id, [(StateFields.StandardPurged, "1")], []);

        (await kit.Kit.Recovery.ReassertAsync(kit.Group, "operator confirmed", null, null, null, CancellationToken.None)).Outcome.Should().Be(RecoveryOutcome.Done);

        var reasserted = await kit.StateAsync();
        reasserted.Id.Should().NotBe(started.Id);
        PurgeRules.Of(reasserted).Should().Be(new PurgeRules(RequireExpiry: true, MaxKeys: 1));
        PurgeRules.Spent(reasserted).Should().Be(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_reassert_over_an_older_state_the_server_restored_lets_its_purge_delete_no_standard_key(bool olderRules)
    {
        await using var kit = await CreateAsync();
        kit.Data.Standard = 1;
        var off = await kit.PrepareAsync();
        if (olderRules)
        {
            await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, off.Id, [(StateFields.StandardRules, "9:0"), (StateFields.StandardPurged, "2")], []);
        }

        var older = await kit.Kit.Db.HashGetAllAsync(kit.Kit.StateKey);
        var started = await kit.StepUntilAsync("S1");
        started.Field(StateFields.StandardRules).Should().Be("1:1");
        await kit.Kit.Db.KeyDeleteAsync(kit.Kit.StateKey);
        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, older);
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S0" && s.Ep < started.Ep, "the state is the one from before the start, and the control records still show the start");

        (await kit.Kit.Recovery.ReassertAsync(kit.Group, "state restored", null, null, null, CancellationToken.None)).Outcome.Should().Be(RecoveryOutcome.Done);

        var rebuilt = await kit.StateAsync();
        rebuilt.State.Should().Be("S1", "the control records show the start");
        PurgeRules.Of(rebuilt).Should().Be(new PurgeRules(RequireExpiry: true, MaxKeys: 0), "the older state says nothing of what this start accepted");
    }

    [Fact]
    public async Task A_reassert_of_a_tolerated_start_before_its_alert_went_out_binds_the_alert_to_the_new_identity()
    {
        await using var kit = await CreateAsync(inner => new LosingCompletion(inner));
        kit.Data.Standard = 1;
        await kit.PrepareAsync();
        var started = await kit.StepUntilAsync("S1");
        kit.Alerts.Should().NotContain(a => a.Code == StartGates.StandardTolerated, "the leader that started it never saw it complete");
        StageDriver.ToleratedStandard(started).Should().Be(Detail);

        (await kit.Kit.Recovery.ReassertAsync(kit.Group, "operator confirmed", null, null, null, CancellationToken.None)).Outcome.Should().Be(RecoveryOutcome.Done);

        var reasserted = await kit.StateAsync();
        reasserted.Id.Should().NotBe(started.Id);
        StageDriver.ToleratedStandard(reasserted).Should().Be(Detail, "the move is the same one, so its alert is still owed");

        await kit.StepAsync();
        await kit.StepAsync();

        kit.Alerts.Where(a => a.Code == StartGates.StandardTolerated).Should().ContainSingle().Which.Detail.Should().Be(Detail);
        (await kit.StateAsync()).Field(StateFields.StandardTolerated).Should().BeEmpty("the alert is cleared from the state once raised");
    }

    [Theory]
    [InlineData(nameof(PurgeRefusal.UnsafeKey), "standard_keys_unsafe")]
    [InlineData(nameof(PurgeRefusal.OverCount), "standard_keys_unsafe")]
    [InlineData(nameof(PurgeRefusal.LeaseLost), "standard_purge_failed:lease_lost")]
    [InlineData(nameof(PurgeRefusal.StateMoved), "standard_purge_failed:state_moved")]
    [InlineData(nameof(PurgeRefusal.ControlMismatch), "standard_purge_failed:control_mismatch")]
    [InlineData(nameof(PurgeRefusal.CountNotStored), "standard_purge_failed:count_not_stored")]
    [InlineData(nameof(PurgeRefusal.CountNotConfirmed), "standard_purge_failed:count_not_confirmed")]
    [InlineData(nameof(PurgeRefusal.KeysRemain), "standard_purge_failed:keys_remain")]
    public async Task A_refused_purge_holds_the_step_as_unsafe_only_when_a_key_is_and_names_its_reason_otherwise(string reason, string gate)
    {
        await using var kit = await CreateAsync();
        kit.Data.Standard = 1;
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S1");
        kit.Data.PurgeWorks = false;
        kit.Data.AfterStandardPurge = () => throw new PurgeRefusedException(Enum.Parse<PurgeRefusal>(reason), "the key 'app:km:n:cache_1:secret' was refused");

        await StepUntilPurgedAsync(kit, kit.Driver);

        var held = await kit.StateAsync();
        held.State.Should().Be("S1");
        held.Field(StateFields.Blocked).Should().Be($"stage_pending:{gate}", "the state keeps the reason and no key name");
        kit.Alerts.Should().Contain(("stage_pending", gate));
    }

    [Theory]
    [InlineData("*:0", false, null, 0L)]
    [InlineData("*:1", true, null, 0L)]
    [InlineData("3:1", true, 3L, 0L)]
    [InlineData("40:0", false, 40L, 7L)]
    [InlineData("0:1", true, 0L, 0L)]
    public void The_rules_and_the_count_are_read_from_the_fields_a_start_and_its_purges_wrote(string rules, bool requireExpiry, long? maxKeys, long purged)
    {
        var state = PlannerKit.State(fields: [(StateFields.StandardRules, rules), (StateFields.StandardPurged, purged == 0 ? string.Empty : purged.ToString(System.Globalization.CultureInfo.InvariantCulture))]);

        PurgeRules.Of(state).Should().Be(new PurgeRules(requireExpiry, maxKeys));
        PurgeRules.Spent(state).Should().Be(purged);
        PurgeRules.Encode(maxKeys, requireExpiry).Should().Be(rules);
    }

    [Theory]
    [InlineData("")]
    [InlineData("*")]
    [InlineData("*:2")]
    [InlineData("x")]
    [InlineData("3")]
    [InlineData("3:2")]
    [InlineData("-3:1")]
    [InlineData("3:1:1")]
    [InlineData(" 3:1")]
    public void Rules_that_cannot_be_read_let_no_key_pass(string rules) =>
        PurgeRules.Of(PlannerKit.State(fields: (StateFields.StandardRules, rules))).Should().BeSameAs(PurgeRules.Unreadable).And.Be(new PurgeRules(RequireExpiry: true, MaxKeys: 0));

    [Theory]
    [InlineData("many")]
    [InlineData("-1")]
    [InlineData("1.5")]
    public void A_count_that_cannot_be_read_leaves_nothing_of_what_the_start_accepted(string purged) =>
        PurgeRules.Spent(PlannerKit.State(fields: (StateFields.StandardPurged, purged))).Should().Be(long.MaxValue);

    [Fact]
    public async Task A_key_name_reaches_the_commit_alert_and_never_the_state()
    {
        await using var kit = await CreateAsync(inner => new LosingCompletion(inner), names: true);
        kit.Facts.Claims = true;
        kit.Data.Standard = 1;
        kit.Data.StandardNames = ["app:km:n:cache_1:secret"];
        await kit.PrepareAsync();

        await kit.StepUntilAsync("S1");

        (await kit.StateAsync()).Field(StateFields.StandardTolerated).Should().Be($"{(await kit.StateAsync()).Id}:{Detail}", "the state keeps the counts only");

        await kit.StepAsync();

        kit.Alerts.Should().ContainSingle(a => a.Code == StartGates.StandardTolerated).Which.Detail.Should().Be(Detail, "an alert raised from the state has no names");
    }

    [Fact]
    public async Task A_start_that_commits_in_its_own_pass_names_the_keys_as_a_json_array_and_clears_the_state()
    {
        await using var kit = await CreateAsync(names: true);
        kit.Facts.Claims = true;
        kit.Data.Standard = 2;
        kit.Data.StandardNames = ["app:km:n:cache_1:a,b", "app:km:n:cache_1:c]\n"];
        await kit.PrepareAsync();

        await kit.StepUntilAsync("S1");

        kit.Alerts.Where(a => a.Code == StartGates.StandardTolerated).Should().ContainSingle().Which.Detail
            .Should().Be("standard_keys:2/5,standard_no_ttl:0,names:[\"app:km:n:cache_1:a,b\",\"app:km:n:cache_1:c]\\n\"]");
        (await kit.StateAsync()).Field(StateFields.StandardTolerated).Should().BeEmpty();
    }

    // Steps the driver until it has asked for a purge of the standard side, letting each count it starts finish first.
    private static async Task StepUntilPurgedAsync(DriverKit kit, StageDriver driver)
    {
        for (var step = 0; step < 12 && kit.Data.Guards.Count == 0; step++)
        {
            await driver.StepAsync(kit.Group, CancellationToken.None);
            await driver.InventoryFlights(kit.Group);
            kit.Kit.Time.Advance(TimeSpan.FromSeconds(1));
        }
    }

    private Task<DriverKit> CreateAsync(Func<ITransitionSequence, ITransitionSequence>? wrapSequence = null, bool names = false) =>
        DriverKit.CreateAsync(
            fixture,
            options: new StageDriverOptions { NodeListStableWindow = TimeSpan.Zero, AckStableWindow = TimeSpan.Zero, CopiedSoak = TimeSpan.Zero, Leftovers = new KeyMoveLeftoverSettings { MaxStandardKeys = 5, LogKeyNames = names } },
            wrapSequence: wrapSequence);

    // The first transition that completes is reported as uncertain, as when the leader fails after DURABLE landed and before it saw the reply.
    private sealed class LosingCompletion(ITransitionSequence inner) : ITransitionSequence
    {
        private int _lost;

        public Task<bool> CanActivateClaimAsync(string group, bool bindPublication, CancellationToken cancellationToken) =>
            inner.CanActivateClaimAsync(group, bindPublication, cancellationToken);

        public async Task<TransitionResult> RunAsync(string group, StateExpectation expected, StateTarget target, SequenceOptions? sequence, CancellationToken cancellationToken)
        {
            var result = await inner.RunAsync(group, expected, target, sequence, cancellationToken);
            return result.Outcome == TransitionOutcome.Completed && Interlocked.Exchange(ref _lost, 1) == 0
                ? new TransitionResult(TransitionOutcome.CommitUncertain, Detail: "DURABLE landed but its replication is unconfirmed")
                : result;
        }

        public Task<TransitionResult> AbandonAsync(string group, bool advertAcknowledges, long updatedAt, SequenceOptions? sequence, CancellationToken cancellationToken) =>
            inner.AbandonAsync(group, advertAcknowledges, updatedAt, sequence, cancellationToken);

        public Task<TransitionResult> ResumeAsync(string group, SequenceOptions? sequence, CancellationToken cancellationToken) =>
            inner.ResumeAsync(group, sequence, cancellationToken);
    }
}