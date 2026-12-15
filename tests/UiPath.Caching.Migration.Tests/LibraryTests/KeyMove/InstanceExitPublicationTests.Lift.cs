using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceExitPublicationTests
{
    [Fact]
    public async Task A_forward_publication_that_fails_twice_lifts_both_fences_without_its_gate_approval()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedForwardAsync(kit);
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };
        var sequence = await kit.ApproveAsync(copied, target, await LeaseAsync(kit));
        sequence.GateApproval.Should().NotBeNull();
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "TRANSIT", TwoServerKit.CutMode.Down, times: 2 * TransitSendsPerAttempt));

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, target, sequence, null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.ExitNotPublished);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(s => s.Durable && s.State == KeyMoveStates.Copied && s.Ep == copied.Ep + 1);
        (await ControlAsync(kit, RecordSide.Src)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        (await ControlAsync(kit, RecordSide.Dst)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
    }

    [Fact]
    public async Task A_fence_lift_that_fails_reports_its_own_outcome_not_an_unpublished_exit()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "TRANSIT", TwoServerKit.CutMode.Down, times: 2 * TransitSendsPerAttempt));
        var transits = 0;
        kit.OnExec = step =>
        {
            if (step == DstTransitStep && ++transits == 2 * TransitSendsPerAttempt)
            {
                kit.RawDst.HashSet(kit.StateKey, StateFields.Id, "other");
            }
        };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        (await ControlAsync(kit, RecordSide.Src)).Should().ContainKey(MoveScripts.ExitFenceEpochField);
        kit.Reports.Should().Contain((InstanceTransitionSequence.ExitLiftFailedAlert, $"{result.Outcome}:{result.Detail}"), "the fences stay up until the upkeep rebuilds the group");
    }

    [Fact]
    public async Task A_transit_refused_for_its_fences_is_retried_after_the_fences_are_applied_again()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var refused = false;
        kit.OnExec = step =>
        {
            if (step == DstTransitStep && !refused)
            {
                refused = true;
                kit.RawDst.HashDelete(kit.DstRecord, MoveScripts.ExitFenceEpochField);
            }
        };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleClean));
        refused.Should().BeTrue();
    }

    [Fact]
    public async Task A_state_that_changes_its_id_after_both_enters_is_not_committed()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var entered = false;
        var changed = false;
        kit.BeforeExecAsync = _ => Task.CompletedTask;
        kit.OnExec = step => entered |= step == "dst:ctlsync";
        kit.BeforeHashGetAllOf = (side, key) =>
        {
            if (entered && !changed && side == RecordSide.Dst && key == kit.StateKey)
            {
                changed = true;
                kit.RawDst.HashSet(kit.StateKey, StateFields.Id, "other");
            }
        };

        var result = await kit.Sequence.ConfirmExitAsync(kit.Group, lease, Ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        changed.Should().BeTrue();
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
    }
}
