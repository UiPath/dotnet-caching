using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Tests that the way back from copied scans the witnessed keys while the writes of the group are open, with a probe sequence over one server.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StageDriverEarlyScanTests(RedisContainerFixture fixture)
{
    private static readonly TimeSpan Ten = TimeSpan.FromSeconds(10);
    private static readonly GenerationPair Pair = new(new ServerGeneration("src-run", "src-replication"), new ServerGeneration("dst-run", "dst-replication"));

    [Fact]
    public async Task The_way_back_scans_the_keys_before_its_pending_state_and_gives_the_transition_the_pair()
    {
        var (kit, probe, copied) = await CopiedAsync();
        await using var _ = kit;
        probe.Prefence = Pair;
        StateRecord? during = null;
        probe.DuringPrefence = () => during = StateRecord.Parse(kit.Kit.Db.HashGetAll(kit.Kit.StateKey));

        await kit.StepUntilAsync("S1", "rev", advance: Ten);

        probe.Prefenced.Should().Equal(copied.Identity);
        during.Should().Match<StateRecord>(state => state.Durable && state.Id == copied.Id, "the writes of the group stay open during the scan");
        probe.Scans.Should().Equal(Pair);
    }

    [Fact]
    public async Task A_scan_with_no_pair_runs_once_more_and_leaves_the_keys_to_the_checkpoint()
    {
        var (kit, probe, copied) = await CopiedAsync();
        await using var _ = kit;

        await kit.StepUntilAsync("S1", "rev", advance: Ten);

        probe.Prefenced.Should().Equal(copied.Identity, copied.Identity);
        probe.Scans.Should().Equal([null]);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_way_back_that_was_put_off_reads_a_lost_write_again_only_after_a_failover(bool failedOver)
    {
        var (kit, probe, copied) = await CopiedAsync();
        await using var _ = kit;
        probe.LostUnder = Pair;
        probe.DuringPrefence = () => kit.Fleet.All(n => n.Fl = 4);
        for (var step = 0; step < 20 && probe.Prefenced.Count == 0; step++)
        {
            await kit.StepAsync(Ten);
        }

        probe.Prefenced.Should().Equal([copied.Identity, copied.Identity], "a write in flight can look lost once");
        probe.Calls.Should().BeEmpty();
        probe.DuringPrefence = null;
        probe.LostUnder = failedOver ? Pair with { Dst = new ServerGeneration("new-run", "new-replication") } : Pair;
        kit.Fleet.All(n => n.Fl = 2);

        await kit.StepUntilAsync("S1", "rev", advance: Ten);

        probe.Prefenced.Should().HaveCount(failedOver ? 4 : 2);
        probe.Scans.Should().Equal([null]);
    }

    [Fact]
    public async Task A_flag_raised_again_during_the_scan_calls_the_way_back_off()
    {
        var (kit, probe, copied) = await CopiedAsync();
        await using var _ = kit;
        probe.Prefence = Pair;
        probe.DuringPrefence = () => kit.Fleet.All(n => n.Fl = 4);

        for (var step = 0; step < 20 && probe.Prefenced.Count == 0; step++)
        {
            await kit.StepAsync(Ten);
        }

        probe.Prefenced.Should().Equal(copied.Identity);
        probe.Calls.Should().BeEmpty();
        (await kit.StateAsync()).Should().Match<StateRecord>(state => state.Durable && state.Id == copied.Id);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_way_back_that_was_put_off_scans_again_only_after_a_failover(bool failedOver)
    {
        var (kit, probe, copied) = await CopiedAsync();
        await using var _ = kit;
        var now = failedOver ? Pair with { Dst = new ServerGeneration("new-run", "new-replication") } : Pair;
        probe.Prefence = Pair;
        probe.DuringPrefence = () => kit.Fleet.All(n => n.Fl = 4);
        for (var step = 0; step < 20 && probe.Prefenced.Count == 0; step++)
        {
            await kit.StepAsync(Ten);
        }

        probe.Calls.Should().BeEmpty();
        probe.DuringPrefence = null;
        probe.Prefence = now;
        kit.Fleet.All(n => n.Fl = 2);

        await kit.StepUntilAsync("S1", "rev", advance: Ten);

        probe.Prefenced.Should().Equal(failedOver ? [copied.Identity, copied.Identity] : [copied.Identity]);
        probe.Scans.Should().Equal(now);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_forced_way_back_records_the_gates_that_fail_after_the_scan(bool after)
    {
        var (kit, probe, copied) = await CopiedAsync();
        await using var _ = kit;
        using var overrides = new KeyMoveMeterRecorder(KeyMoveTelemetry.GateOverridesInstrument, kit.Group);
        using var exceptions = new KeyMoveMeterRecorder(KeyMoveTelemetry.ExceptionOperationsInstrument, kit.Group);
        kit.Fleet.Nodes[1].Km = after;
        probe.Prefence = Pair;
        probe.DuringPrefence = () => kit.Fleet.Nodes[1].Km = !after;
        var confirm = ApprovalKinds.ConfirmTexts[ApprovalKinds.ForceReverse];
        (await kit.Commands.ApproveAsync(kit.Group, ApprovalKinds.ForceReverse, confirm, "op", CancellationToken.None)).Should().Be(ApproveResult.Stored);

        var back = await kit.StepUntilAsync("S1", "rev", advance: Ten);

        probe.Prefenced.Should().Equal(copied.Identity);
        kit.Alerts.Where(alert => alert == ("gate_override", ApprovalKinds.ForceReverse)).Should().ContainSingle();
        back.Field(StateFields.ForceReverseGates).Should().Be(after ? $"{back.Id}:{KeyMoveGateIds.StartKeyMoveSupport}" : string.Empty);
        exceptions.Measured.Should().HaveCount(after ? 1 : 0);
        overrides.Measured.Select(measured => measured.Tags["gate"]).Should().Equal(after ? [KeyMoveGateIds.StartKeyMoveSupport] : []);
    }

    private async Task<(DriverKit Kit, ExitProbeSequence Probe, StateRecord Copied)> CopiedAsync()
    {
        ExitProbeSequence? probe = null;
        var kit = await DriverKit.CreateAsync(fixture, wrapSequence: inner => probe = new ExitProbeSequence(inner));
        try
        {
            await kit.PrepareAsync();
            await kit.StepUntilAsync("S3");
            kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
            kit.Mover.Inventory = new Dictionary<string, long> { ["a"] = 0 };
            var copied = await kit.StepUntilAsync("S4");
            kit.Fleet.All(n => n.Fl = 2);
            probe!.Calls.Clear();
            probe.Scans.Clear();
            return (kit, probe, copied);
        }
        catch
        {
            await kit.DisposeAsync();
            throw;
        }
    }
}
