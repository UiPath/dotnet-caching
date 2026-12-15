using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceExitPublicationTests
{
    [Fact]
    public async Task An_open_exit_abandons_back_to_copied_and_lifts_both_fences()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);

        var result = await kit.Sequence.AbandonAsync(kit.Group, false, 1, lease, Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        await ShouldBeAbandonedAsync(kit, copied);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_exit_whose_kept_side_entered_refuses_the_abandon(bool forward)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = forward ? await CopiedForwardAsync(kit) : await CopiedBackAsync(kit);
        var target = forward ? TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 } : ExitTarget(copied);
        var lease = await LeaseAsync(kit);
        var sequence = forward ? await kit.ApproveAsync(copied, target, lease) : lease;
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, target, sequence, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await witness.ReleaseExitSettleAsync(kit.Group, ExitSettleRecord.Of((await kit.ReadStateAsync())!)!, lease.Fence!)).Should().Be(MoveScripts.Written);

        // The kept control as its enter leaves it, with the dropped side and the state still pending.
        var kept = forward ? RecordSide.Dst : RecordSide.Src;
        var control = kit.Placement.Control(kept, kit.Group).Single().Key;
        await (forward ? kit.RawDst : kit.RawSrc).HashSetAsync(control, [new(StateFields.Id, target.Id), new(StateFields.Ep, target.Ep), new(StateFields.Durable, 0)]);

        var result = await kit.Sequence.AbandonAsync(kit.Group, false, 1, lease, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.AbandonRefused, Detail: InstanceTransitionSequence.ExitKeptEntered));
        (await kit.ReadStateAsync())!.Id.Should().Be(target.Id);
    }

    private static async Task ShouldBeAbandonedAsync(TwoServerKit kit, StateRecord copied)
    {
        var state = (await kit.ReadStateAsync())!;
        state.Should().Match<StateRecord>(s => s.Durable && s.State == KeyMoveStates.Copied && s.Ep == copied.Ep + 2);
        (await ControlAsync(kit, RecordSide.Src)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        (await ControlAsync(kit, RecordSide.Dst)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
    }
}
