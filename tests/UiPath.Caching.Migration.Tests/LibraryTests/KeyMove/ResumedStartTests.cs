using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A start interrupted by a barrier can resume or be abandoned before the commit.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class ResumedStartTests(RedisContainerFixture fixture)
{
    private static readonly TimeSpan Ten = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task An_X1_that_stuck_at_a_barrier_and_completed_on_a_resume_becomes_durable()
    {
        await using var kit = await StuckAsync();

        kit.Kit.Topology.Wait = (_, _) => 1;
        var outcome = await kit.StepAsync(Ten);

        outcome!.Plan.Kind.Should().Be(StepKind.Resume);
        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S1" && s.Durable);
    }

    [Fact]
    public async Task An_X1_abandoned_before_the_commit_returns_to_off()
    {
        await using var kit = await StuckAsync();
        kit.Fleet.All(n => n.Fl = 2);

        for (var n = 0; n < 8 && (await kit.StateAsync()).State != "S0"; n++)
        {
            await kit.StepAsync(TimeSpan.FromSeconds(70));
        }

        (await kit.StateAsync()).State.Should().Be("S0");
    }

    private async Task<DriverKit> StuckAsync()
    {
        var options = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 1, BarrierWait = TimeSpan.FromMilliseconds(50), EvictionPolicy = "noeviction" };
        var kit = await DriverKit.CreateAsync(fixture, state: options);
        kit.Kit.Topology.Probe = _ => new MasterProbe(1, "noeviction");
        kit.Kit.Topology.Wait = (_, _) => 0;
        await kit.PrepareAsync();
        for (var n = 0; n < 4 && (await kit.StateAsync()).State == "S0"; n++)
        {
            await kit.StepAsync(Ten);
        }

        (await kit.StateAsync()).Should().Match<StateRecord>(s => s.State == "S1" && !s.Durable, "barrier 1 cannot confirm");
        return kit;
    }
}
