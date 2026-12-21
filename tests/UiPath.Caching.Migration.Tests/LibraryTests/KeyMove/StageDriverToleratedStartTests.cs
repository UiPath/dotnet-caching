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
    }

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