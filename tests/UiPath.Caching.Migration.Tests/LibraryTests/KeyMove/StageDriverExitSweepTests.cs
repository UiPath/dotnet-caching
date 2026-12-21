using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Tests the driver sweeping the destination keys of a reverse exit after Off, with a probe sequence over one server.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StageDriverExitSweepTests(RedisContainerFixture fixture)
{
    private static readonly TimeSpan Ten = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task A_reverse_exit_keeps_the_destination_keys_until_off_and_sweeps_them_after()
    {
        var (kit, probe) = await CopiedBackAsync(fixture);
        await using var _ = kit;
        ClearOnSweep(kit, probe);
        kit.Data.Standard = 1;

        var off = await kit.StepUntilAsync(KeyMoveStates.Off, "none");

        kit.Data.Calls.Should().NotContain("purge_n");
        kit.Data.Standard.Should().Be(1);
        off.Field(StateFields.DestinationSweepPending).Should().Be(off.Id);

        await kit.StepAsync();

        kit.Data.Calls.Should().Contain("purge_n");
        kit.Data.Standard.Should().Be(0);
        kit.Data.Guards.Should().OnlyContain(g => g.Revalidate == null && g.Id == off.Id, "the sweep of the destination runs under the off state and asks nothing of a start");
        probe.Calls.Should().ContainInConsecutiveOrder("publish", "confirm").And.ContainSingle(c => c == "sweep");
        (await kit.StateAsync()).Field(StateFields.DestinationSweepPending).Should().BeEmpty();
    }

    [Fact]
    public async Task A_sweep_that_did_not_clear_waits_with_a_gate_and_no_move_starts_until_it_does()
    {
        var (kit, probe) = await CopiedBackAsync(fixture);
        await using var _ = kit;
        await kit.StepUntilAsync(KeyMoveStates.Off, "none");
        kit.Fleet.All(n => n.Fl = 4);

        for (var step = 0; step < 4; step++)
        {
            await kit.StepAsync(Ten);
        }

        var waiting = await kit.StateAsync();
        waiting.State.Should().Be(KeyMoveStates.Off);
        waiting.Field(StateFields.DestinationSweepPending).Should().Be(waiting.Id);
        waiting.Field(StateFields.Blocked).Should().Be("stage_pending:destination_sweep:not_cleared");
        probe.Calls.Count(c => c == "sweep").Should().BeGreaterThan(1);
        kit.Alerts.Should().Contain(("stage_pending", "destination_sweep:not_cleared"));

        var dry = new DryRunStamp(kit.Kit.Time.GetUtcNow(), 1_000, "ok", waiting.Id).Encode();
        await kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, waiting.Id, [(StateFields.DryRun, dry)], []);
        ClearOnSweep(kit, probe);
        (await kit.StepUntilAsync("S1", advance: Ten)).Field(StateFields.DestinationSweepPending).Should().BeEmpty();
    }

    [Fact]
    public async Task A_refused_sweep_purge_waits_with_its_reason_and_keeps_the_field()
    {
        var (kit, probe) = await CopiedBackAsync(fixture);
        await using var _ = kit;
        ClearOnSweep(kit, probe);
        await kit.StepUntilAsync(KeyMoveStates.Off, "none");
        kit.Data.AfterStandardPurge = () => throw new PurgeRefusedException(PurgeRefusal.UnsafeKey, "test refusal");

        await kit.StepAsync();

        var waiting = await kit.StateAsync();
        waiting.Field(StateFields.DestinationSweepPending).Should().Be(waiting.Id);
        waiting.Field(StateFields.Blocked).Should().Be("stage_pending:destination_sweep:test refusal");
        await kit.StepAsync();
        (await kit.StateAsync()).Field(StateFields.DestinationSweepPending).Should().BeEmpty();
    }

    [Fact]
    public async Task An_operator_hold_stops_the_sweep_until_it_is_resumed()
    {
        var (kit, probe) = await CopiedBackAsync(fixture);
        await using var _ = kit;
        ClearOnSweep(kit, probe);
        await kit.StepUntilAsync(KeyMoveStates.Off, "none");
        (await kit.Commands.HoldAsync(kit.Group, "operator pause")).Should().BeTrue();

        await kit.StepAsync(Ten);
        await kit.StepAsync(Ten);

        probe.Calls.Should().NotContain("sweep");
        kit.Data.Calls.Should().NotContain("purge_n");
        var held = await kit.StateAsync();
        held.Field(StateFields.DestinationSweepPending).Should().Be(held.Id);

        (await kit.Commands.ResumeAsync(kit.Group, TestContext.Current.CancellationToken)).Resumed.Should().BeTrue();
        await kit.StepAsync();

        probe.Calls.Should().ContainSingle(c => c == "sweep");
        (await kit.StateAsync()).Field(StateFields.DestinationSweepPending).Should().BeEmpty();
    }

    private static void ClearOnSweep(DriverKit kit, ExitProbeSequence probe) =>
        probe.ClearSweep = id => kit.Kit.Scripts.FieldsAsync(kit.Kit.StateKey, id, [], [StateFields.DestinationSweepPending]);

    private static async Task<(DriverKit Kit, ExitProbeSequence Probe)> CopiedBackAsync(RedisContainerFixture fixture)
    {
        ExitProbeSequence? probe = null;
        var kit = await DriverKit.CreateAsync(fixture, wrapSequence: inner => probe = new ExitProbeSequence(inner));
        await ToCopiedAsync(kit);
        kit.Fleet.All(n => n.Fl = 2);
        await kit.StepUntilAsync("S1", "rev", advance: Ten);
        await kit.StepUntilAsync("S4", "rev");
        probe!.Calls.Clear();
        return (kit, probe);
    }

    private static async Task ToCopiedAsync(DriverKit kit)
    {
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S3");
        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
        kit.Mover.Inventory = new Dictionary<string, long> { ["a"] = 0 };
        await kit.StepUntilAsync("S4");
    }
}
