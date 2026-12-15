using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceExitPublicationTests
{
    [Fact]
    public async Task A_reverse_exit_publishes_a_pending_destination_sweep_that_outlives_its_commit()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);

        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var settling = (await kit.ReadStateAsync())!;
        settling.Field(StateFields.DestinationSweepPending).Should().Be(settling.Id);
        (await kit.Sequence.ConfirmExitAsync(kit.Group, lease, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);

        var off = (await kit.ReadStateAsync())!;
        off.Should().Match<StateRecord>(s => s.Durable && s.State == KeyMoveStates.Off);
        off.Field(StateFields.DestinationSweepPending).Should().Be(off.Id);
    }

    [Fact]
    public async Task A_forward_exit_publishes_no_destination_sweep()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedForwardAsync(kit);
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };

        (await kit.Sequence.PublishExitAsync(kit.Group, copied, target, await kit.ApproveAsync(copied, target, await LeaseAsync(kit)), null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);

        (await kit.ReadStateAsync())!.Field(StateFields.DestinationSweepPending).Should().BeEmpty();
    }

    [Fact]
    public async Task A_sweep_under_one_destination_generation_clears_the_pending_field()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (off, lease) = await OffAfterReverseExitAsync(kit);
        var purges = 0;

        var cleared = await kit.Sequence.SweepDestinationAsync(kit.Group, off.Id, _ => Purge(ref purges), lease.Fence, lease.HoldsLease!, Ct);

        cleared.Should().BeTrue();
        purges.Should().Be(1);
        (await kit.ReadStateAsync())!.Field(StateFields.DestinationSweepPending).Should().BeEmpty();
    }

    [Fact]
    public async Task A_destination_failover_during_the_purge_keeps_the_field_for_the_next_sweep()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (off, lease) = await OffAfterReverseExitAsync(kit);

        var first = await kit.Sequence.SweepDestinationAsync(kit.Group, off.Id, _ => FailOver(kit), lease.Fence, lease.HoldsLease!, Ct);

        first.Should().BeFalse();
        (await kit.ReadStateAsync())!.Field(StateFields.DestinationSweepPending).Should().Be(off.Id);
        (await kit.Sequence.SweepDestinationAsync(kit.Group, off.Id, _ => Task.CompletedTask, lease.Fence, lease.HoldsLease!, Ct)).Should().BeTrue();
        (await kit.ReadStateAsync())!.Field(StateFields.DestinationSweepPending).Should().BeEmpty();
    }

    [Fact]
    public async Task An_unreadable_destination_generation_runs_no_purge()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (off, lease) = await OffAfterReverseExitAsync(kit);
        var purges = 0;
        kit.Generations.Unknown(RecordSide.Dst, true);

        var cleared = await kit.Sequence.SweepDestinationAsync(kit.Group, off.Id, _ => Purge(ref purges), lease.Fence, lease.HoldsLease!, Ct);

        cleared.Should().BeFalse();
        purges.Should().Be(0);
        kit.Generations.Unknown(RecordSide.Dst, false);
        (await kit.ReadStateAsync())!.Field(StateFields.DestinationSweepPending).Should().Be(off.Id);
    }

    [Fact]
    public async Task A_sweep_that_lost_the_lease_retires_no_record_and_keeps_the_field()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (off, lease) = await OffAfterReverseExitAsync(kit);
        var purges = 0;
        var logical = kit.LibraryPrefix + "fenced";
        var fence = Records(kit, RecordSide.Dst, logical).Effect.Fence;
        await kit.RawDst.StringSetAsync(fence, "fence", TimeSpan.FromHours(1));
        await kit.RawDst.SetAddAsync(kit.Placement.Names(RecordSide.Dst).WitnessIndex(kit.Group, 0), logical);

        var cleared = await kit.Sequence.SweepDestinationAsync(kit.Group, off.Id, _ => Purge(ref purges), lease.Fence, () => false, Ct);

        cleared.Should().BeFalse();
        (await kit.RawDst.KeyExistsAsync(fence)).Should().BeTrue("no record is retired without the lease");
        (await kit.ReadStateAsync())!.Field(StateFields.DestinationSweepPending).Should().Be(off.Id);
        (await kit.Sequence.SweepDestinationAsync(kit.Group, off.Id, _ => Purge(ref purges), lease.Fence, lease.HoldsLease!, Ct)).Should().BeTrue();
        purges.Should().Be(2);
        (await kit.RawDst.KeyExistsAsync(fence)).Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_sweep_for_another_state_or_a_stale_lease_clears_nothing(bool staleLease)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (off, lease) = await OffAfterReverseExitAsync(kit);
        var fence = staleLease ? lease.Fence! with { Token = "stale" } : lease.Fence;

        var cleared = await kit.Sequence.SweepDestinationAsync(kit.Group, staleLease ? off.Id : "other", _ => Task.CompletedTask, fence, lease.HoldsLease!, Ct);

        cleared.Should().BeFalse();
        (await kit.ReadStateAsync())!.Field(StateFields.DestinationSweepPending).Should().Be(off.Id);
    }

    private static Task Purge(ref int purges)
    {
        purges++;
        return Task.CompletedTask;
    }

    private static Task FailOver(TwoServerKit kit)
    {
        kit.Generations.Change(RecordSide.Dst);
        return Task.CompletedTask;
    }

    private static async Task<(StateRecord Off, SequenceOptions Lease)> OffAfterReverseExitAsync(TwoServerKit kit)
    {
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        (await kit.Sequence.ConfirmExitAsync(kit.Group, lease, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        return ((await kit.ReadStateAsync())!, lease);
    }
}
