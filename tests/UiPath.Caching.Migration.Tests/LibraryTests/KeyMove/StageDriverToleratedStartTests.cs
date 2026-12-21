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

    private Task<DriverKit> CreateAsync(Func<ITransitionSequence, ITransitionSequence>? wrapSequence = null) =>
        DriverKit.CreateAsync(
            fixture,
            options: new StageDriverOptions { NodeListStableWindow = TimeSpan.Zero, AckStableWindow = TimeSpan.Zero, CopiedSoak = TimeSpan.Zero, Leftovers = new KeyMoveLeftoverSettings { MaxStandardKeys = 5 } },
            wrapSequence: wrapSequence);
}