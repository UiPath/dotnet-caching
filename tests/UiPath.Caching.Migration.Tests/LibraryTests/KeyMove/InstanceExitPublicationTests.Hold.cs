using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceExitPublicationTests
{
    [Theory]
    [InlineData(false, StateFields.HoldOp, "operator", false)]
    [InlineData(false, StateFields.HoldOp, RouterMoveClaim.ConflictReason, true)]
    [InlineData(false, StateFields.HoldOp, StateRecovery.QuarantineHold, true)]
    [InlineData(false, StateFields.HoldAuto, "failure:src:failover", true)]
    [InlineData(true, StateFields.HoldOp, "operator", true)]
    [InlineData(true, StateFields.HoldAuto, "failure:src:failover", true)]
    public async Task Only_the_exit_of_the_way_back_is_fenced_under_an_operators_hold(bool forward, string field, string hold, bool stops)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (copied, target) = await CopiedAsync(kit, forward);
        var sequence = await kit.ApproveAsync(copied, target, await LeaseAsync(kit));
        await kit.RawDst.HashSetAsync(kit.StateKey, field, hold);

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, target, sequence, null, Ct);

        result.Outcome.Should().Be(stops ? TransitionOutcome.StateChanged : TransitionOutcome.ExitSettling);
        (await kit.ReadStateAsync())!.Id.Should().Be(stops ? copied.Id : target.Id);
        (await ControlAsync(kit, RecordSide.Src)).ContainsKey(MoveScripts.ExitFenceEpochField).Should().Be(!stops);
        (await ControlAsync(kit, RecordSide.Dst)).ContainsKey(MoveScripts.ExitFenceEpochField).Should().Be(!stops);
    }

    // The hold is set after the fences, so only the script of the publication sees it.
    [Theory]
    [InlineData(false, StateFields.HoldOp, "operator", MoveScripts.Written)]
    [InlineData(false, StateFields.HoldOp, RouterMoveClaim.ConflictReason, MoveScripts.ExitPublicationRefused)]
    [InlineData(false, StateFields.HoldOp, StateRecovery.QuarantineHold, MoveScripts.ExitPublicationRefused)]
    [InlineData(false, StateFields.HoldAuto, "failure:src:failover", MoveScripts.ExitPublicationRefused)]
    [InlineData(true, StateFields.HoldOp, "", MoveScripts.Written)]
    [InlineData(true, StateFields.HoldOp, "operator", MoveScripts.ExitPublicationRefused)]
    [InlineData(true, StateFields.HoldAuto, "failure:src:failover", MoveScripts.ExitPublicationRefused)]
    public async Task Only_the_exit_transit_of_the_way_back_is_written_under_an_operators_hold(bool forward, string field, string hold, long code)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (copied, target) = await CopiedAsync(kit, forward);
        var lease = await LeaseAsync(kit);
        var exit = await FenceBothAsync(kit, copied);
        await kit.RawDst.HashSetAsync(kit.StateKey, field, hold);
        var op = MoveScripts.ExitTransitOp(kit.StateKey, kit.DstRecord, StateExpectation.Holding(copied.Ep, copied.Id, 1), target, lease.Fence!, exit);

        (await kit.DstState.RunAsync(op, false)).Code.Should().Be(code);

        (await kit.ReadStateAsync())!.Id.Should().Be(code == MoveScripts.Written ? target.Id : copied.Id);
    }

    [Theory]
    [InlineData(false, StateFields.HoldOp, "operator", MoveScripts.Written)]
    [InlineData(false, StateFields.HoldOp, RouterMoveClaim.ConflictReason, MoveScripts.StateHeld)]
    [InlineData(false, StateFields.HoldOp, StateRecovery.QuarantineHold, MoveScripts.StateHeld)]
    [InlineData(true, StateFields.HoldOp, "operator", MoveScripts.StateHeld)]
    [InlineData(false, StateFields.HoldAuto, StateFields.ContractHoldPrefix + "src: refused", MoveScripts.StateHeld)]
    [InlineData(true, StateFields.HoldAuto, StateFields.ContractHoldPrefix + "src: refused", MoveScripts.StateHeld)]
    [InlineData(false, StateFields.HoldAuto, "failure:src:failover", MoveScripts.Written)]
    [InlineData(true, StateFields.HoldAuto, "failure:src:failover", MoveScripts.Written)]
    public async Task An_exit_is_not_released_under_a_hold_that_stops_it_or_a_broken_contract(bool forward, string field, string hold, long code)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (copied, target) = await CopiedAsync(kit, forward);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, target, await kit.ApproveAsync(copied, target, lease), null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        await kit.RawDst.HashSetAsync(kit.StateKey, field, hold);
        var settle = ExitSettleRecord.Of((await kit.ReadStateAsync())!)!;

        (await kit.Placement.Witnesses(kit.Generations, kit.Time).ReleaseExitSettleAsync(kit.Group, settle, lease.Fence!)).Should().Be(code);

        (await kit.ReadStateAsync())!.Field(StateFields.ExitSettleConfirmed).Length.Should().Be(code == MoveScripts.Written ? settle.Id.Length + 1 + settle.KeptGeneration.Length : 0);
    }

    [Fact]
    public async Task The_way_back_reaches_off_under_an_operators_hold_and_keeps_it()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var target = ExitTarget(copied);
        var lease = await LeaseAsync(kit);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldOp, "operator");

        (await kit.Sequence.PublishExitAsync(kit.Group, copied, target, lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        (await kit.Sequence.ConfirmExitAsync(kit.Group, lease, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);

        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(state => state.Id == target.Id && state.Durable && state.State == KeyMoveStates.Off && state.HoldOp == "operator");
    }

    private static async Task<(StateRecord Copied, StateTarget Target)> CopiedAsync(TwoServerKit kit, bool forward)
    {
        if (!forward)
        {
            var back = await CopiedBackAsync(kit);
            return (back, ExitTarget(back));
        }

        var copied = await CopiedForwardAsync(kit);
        return (copied, TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 });
    }
}
