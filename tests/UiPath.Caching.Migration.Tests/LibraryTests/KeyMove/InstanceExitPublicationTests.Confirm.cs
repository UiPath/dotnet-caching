using System.Globalization;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceExitPublicationTests
{
    private const string ChangeReplicationId = "CHANGE-REPL-ID";

    [Fact]
    public async Task A_confirmed_exit_turns_durable_with_no_fence_and_no_open_settle()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var target = ExitTarget(copied);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, target, lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var kept = (await kit.ReadStateAsync())!.Field(StateFields.ExitSettleGeneration);

        var result = await kit.Sequence.ConfirmExitAsync(kit.Group, lease, Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;
        state.Durable.Should().BeTrue();
        state.Id.Should().Be(target.Id);
        state.Field(StateFields.ExitSettle).Should().BeEmpty();
        state.Field(StateFields.ExitSettleConfirmed).Should().Be($"{target.Id}|{kept}");
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var control = await ControlAsync(kit, side);
            control[StateFields.Id].Should().Be(target.Id);
            control.Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        }
    }

    [Fact]
    public async Task A_confirmed_forward_exit_turns_durable_at_done_with_no_fence_and_no_open_settle()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedForwardAsync(kit);
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, target, await kit.ApproveAsync(copied, target, lease), null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);

        var result = await kit.Sequence.ConfirmExitAsync(kit.Group, kit.WithGateRecovery(lease), Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.Completed));
        var state = (await kit.ReadStateAsync())!;
        state.Should().Match<StateRecord>(s => s.Durable && s.State == KeyMoveStates.Done && s.Id == target.Id);
        state.Field(StateFields.ExitSettle).Should().BeEmpty();
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var control = await ControlAsync(kit, side);
            control[StateFields.Id].Should().Be(target.Id);
            control.Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        }
    }

    [Theory]
    [InlineData(null)]
    [InlineData("id")]
    [InlineData("unfenced")]
    [InlineData("generation")]
    public async Task The_kept_primary_confirms_only_its_settled_generation_and_fence(string? refusal)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var settle = ExitSettleRecord.Of((await kit.ReadStateAsync())!)!;
        switch (refusal)
        {
            case "id":
                await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Id, "other");
                break;
            case "unfenced":
                await kit.RawSrc.HashDeleteAsync(kit.SrcRecord, MoveScripts.ExitFenceEpochField);
                break;
            case "generation":
                settle = settle with { KeptGeneration = "other-run:other-replication" };
                break;
        }

        var confirmed = await kit.Placement.Witnesses(kit.Generations, kit.Time).ConfirmExitSettleAsync(kit.Group, settle);

        confirmed.Should().Be(refusal switch { null => MoveScripts.Written, "generation" => MoveScripts.ControlGenerationChanged, _ => MoveScripts.ExpectationFailed });
    }

    [Theory]
    [InlineData("unfenced", MoveScripts.ExpectationFailed)]
    [InlineData("id", MoveScripts.ExpectationFailed)]
    [InlineData("lease", MoveScripts.LeaseNotHeld)]
    [InlineData("held", MoveScripts.StateHeld)]
    [InlineData("absent", MoveScripts.ExpectationFailed)]
    [InlineData("epoch", MoveScripts.ExpectationFailed)]
    [InlineData("durable", MoveScripts.ExpectationFailed)]
    [InlineData("control", MoveScripts.ExpectationFailed)]
    public async Task The_release_refuses_unless_the_state_and_the_destination_fence_still_hold(string refusal, long code)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var settle = ExitSettleRecord.Of((await kit.ReadStateAsync())!)!;
        var fence = lease.Fence!;
        switch (refusal)
        {
            case "unfenced":
                await kit.RawDst.HashDeleteAsync(kit.DstRecord, MoveScripts.ExitFenceEpochField);
                break;
            case "id":
                settle = settle with { Id = "other" };
                break;
            case "lease":
                fence = fence with { Token = "other" };
                break;
            case "absent":
                await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.ExitSettle);
                break;
            case "epoch":
                await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.Ep, settle.FenceEp + 1);
                break;
            case "durable":
                await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.Durable, 1);
                break;
            case "control":
                await kit.RawDst.HashSetAsync(kit.DstRecord, StateFields.Id, "other");
                break;
            default:
                await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldOp, "operator");
                break;
        }

        var released = await kit.Placement.Witnesses(kit.Generations, kit.Time).ReleaseExitSettleAsync(kit.Group, settle, fence);

        released.Should().Be(code);
        var state = (await kit.ReadStateAsync())!;
        state.Field(StateFields.ExitSettle).Should().Be(refusal == "absent" ? string.Empty : state.Id);
        state.Field(StateFields.ExitSettleConfirmed).Should().BeEmpty();
    }

    [Theory]
    [InlineData(true, "entered")]
    [InlineData(false, "entered")]
    [InlineData(true, "fenced")]
    [InlineData(true, "unfenced")]
    public async Task A_release_lost_after_the_kept_enter_releases_again_and_rolls_out(bool scripts, string dropped)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var fenceEp = ExitSettleRecord.Of((await kit.ReadStateAsync())!)!.FenceEp;
        var halted = new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "halted before DURABLE");
        (await kit.Sequence.ConfirmExitAsync(kit.Group, lease with { BeforeDurable = _ => Task.FromResult<TransitionResult?>(halted) }, Ct)).Should().Be(halted);
        var released = (await kit.ReadStateAsync())!;

        // A Dst failover drops the release, and the Dst enter with it unless it was kept.
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.ExitSettle, released.Id);
        await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.ExitSettleConfirmed);
        if (dropped != "entered")
        {
            await kit.RawDst.HashSetAsync(kit.DstRecord, [new(StateFields.Id, copied.Id), new(StateFields.Ep, copied.Ep), new(MoveScripts.ExitFenceEpochField, fenceEp)]);
        }

        if (dropped == "unfenced")
        {
            await kit.RawDst.HashDeleteAsync(kit.DstRecord, MoveScripts.ExitFenceEpochField);
        }

        (await new MoveScripts(kit.RawDst, scripts, kit.DstCapabilities.Version).DurableAsync(kit.StateKey, released.Id)).Should().Be(MoveScripts.ExpectationFailed);

        var result = await kit.ResumeAsync(kit.Group, lease, Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        var state = (await kit.ReadStateAsync())!;
        state.Durable.Should().BeTrue();
        state.Field(StateFields.ExitSettle).Should().BeEmpty();
        state.Field(StateFields.ExitSettleConfirmed).Should().StartWith(released.Id + "|");
        (await ControlAsync(kit, RecordSide.Dst))[StateFields.Id].Should().Be(released.Id);
    }

    [Fact]
    public async Task A_release_lost_after_the_kept_enter_refuses_a_destination_control_at_another_id()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var halted = new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "halted before DURABLE");
        (await kit.Sequence.ConfirmExitAsync(kit.Group, lease with { BeforeDurable = _ => Task.FromResult<TransitionResult?>(halted) }, Ct)).Should().Be(halted);
        var released = (await kit.ReadStateAsync())!;
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.ExitSettle, released.Id);
        await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.ExitSettleConfirmed);
        await kit.RawDst.HashSetAsync(kit.DstRecord, StateFields.Id, "other");

        var result = await kit.ResumeAsync(kit.Group, lease, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleOpen));
        (await kit.ReadStateAsync())!.Field(StateFields.ExitSettle).Should().Be(released.Id);
        (await ControlAsync(kit, RecordSide.Dst))[StateFields.Id].Should().Be("other");
    }

    [Fact]
    public async Task A_released_exit_whose_kept_side_failed_over_before_its_enter_reopens_the_settle()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await witness.ReleaseExitSettleAsync(kit.Group, ExitSettleRecord.Of((await kit.ReadStateAsync())!)!, lease.Fence!)).Should().Be(MoveScripts.Written);
        var confirmed = ExitSettleRecord.ConfirmedGeneration((await kit.ReadStateAsync())!);
        await kit.RawSrc.ExecuteAsync("DEBUG", ChangeReplicationId);

        var result = await kit.ResumeAsync(kit.Group, lease, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleReopened));
        var state = (await kit.ReadStateAsync())!;
        state.Field(StateFields.ExitSettle).Should().Be(state.Id);
        state.Field(StateFields.ExitSettleConfirmed).Should().BeEmpty();
        state.Field(StateFields.ExitSettleGeneration).Should().Be(confirmed);
        (await ControlAsync(kit, RecordSide.Src))[StateFields.Id].Should().Be(copied.Id);
        (await ControlAsync(kit, RecordSide.Dst))[StateFields.Id].Should().Be(copied.Id);
        (await kit.Sequence.ConfirmExitAsync(kit.Group, lease, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleOpen);

        (await kit.ResumeAsync(kit.Group, lease, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        (await kit.ReadStateAsync())!.Field(StateFields.ExitSettleGeneration).Should().NotBe(confirmed);
    }

    [Fact]
    public async Task A_reopened_settle_whose_two_sides_both_changed_generation_abandons_with_an_alert()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await witness.ReleaseExitSettleAsync(kit.Group, ExitSettleRecord.Of((await kit.ReadStateAsync())!)!, lease.Fence!)).Should().Be(MoveScripts.Written);
        await kit.RawSrc.ExecuteAsync("DEBUG", ChangeReplicationId);
        await kit.RawDst.ExecuteAsync("DEBUG", ChangeReplicationId);
        (await kit.ResumeAsync(kit.Group, lease, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleReopened);

        var result = await kit.ResumeAsync(kit.Group, lease, Ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        kit.Reports.Should().ContainSingle(report => report.Kind == BarrierStuckAlert && report.Detail == result.Detail);
        await ShouldBeAbandonedAsync(kit, copied);
    }

    [Fact]
    public async Task A_reopen_under_another_lease_token_writes_nothing()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await witness.ReleaseExitSettleAsync(kit.Group, ExitSettleRecord.Of((await kit.ReadStateAsync())!)!, lease.Fence!)).Should().Be(MoveScripts.Written);
        var released = (await kit.ReadStateAsync())!;

        (await witness.ReopenExitSettleAsync(kit.Group, released.Id, lease.Fence! with { Token = "other" })).Should().BeFalse();

        var state = (await kit.ReadStateAsync())!;
        state.Field(StateFields.ExitSettle).Should().BeEmpty();
        state.Field(StateFields.ExitSettleConfirmed).Should().Be(released.Field(StateFields.ExitSettleConfirmed));
    }

    [Theory]
    [InlineData("generation")]
    [InlineData("unfenced")]
    public async Task A_confirmation_the_kept_primary_refuses_releases_nothing(string refusal)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        if (refusal == "generation")
        {
            await kit.RawSrc.ExecuteAsync("DEBUG", ChangeReplicationId);
        }
        else
        {
            await kit.RawSrc.HashDeleteAsync(kit.SrcRecord, MoveScripts.ExitFenceEpochField);
        }

        var result = await kit.Sequence.ConfirmExitAsync(kit.Group, lease, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleOpen));
        var state = (await kit.ReadStateAsync())!;
        state.Field(StateFields.ExitSettle).Should().Be(state.Id);
        state.Field(StateFields.ExitSettleConfirmed).Should().BeEmpty();
        (await ControlAsync(kit, RecordSide.Src))[StateFields.Id].Should().Be(copied.Id);
    }

    [Fact]
    public async Task A_failed_preflight_writes_nothing_to_the_kept_side()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await witness.ReleaseExitSettleAsync(kit.Group, ExitSettleRecord.Of((await kit.ReadStateAsync())!)!, lease.Fence!)).Should().Be(MoveScripts.Written);
        // One replica more than the destination has, on either pair.
        var options = kit.Options with { ExpectedReplicasPerMaster = int.Parse(TwoServerFixture.Replicas, CultureInfo.InvariantCulture) + 1 };
        var sequence = new InstanceTransitionSequence(kit.Placement, kit.Conns, kit.DstState, kit.SrcWriter, _ => kit.DstMaster, kit.Views, kit.Generations, options, kit.Time, null, replicas: TwoServerKit.UnconfirmedModes());

        var result = await sequence.ResumeAsync(kit.Group, lease, Ct);

        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        result.Detail.Should().Contain(KeyMoveGateIds.DstPreflight);
        (await ControlAsync(kit, RecordSide.Src))[StateFields.Id].Should().Be(copied.Id);
        (await ControlAsync(kit, RecordSide.Dst))[StateFields.Id].Should().Be(copied.Id);
    }

    [Fact]
    public async Task A_confirmed_generation_that_is_not_a_server_generation_enters_neither_side()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await witness.ReleaseExitSettleAsync(kit.Group, ExitSettleRecord.Of((await kit.ReadStateAsync())!)!, lease.Fence!)).Should().Be(MoveScripts.Written);
        var released = (await kit.ReadStateAsync())!;
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.ExitSettleConfirmed, $"{released.Id}|no-separator");

        var result = await kit.ResumeAsync(kit.Group, lease, Ct);

        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        kit.Reports.Should().ContainSingle(report => report.Kind == BarrierStuckAlert && report.Detail == result.Detail);
        (await ControlAsync(kit, RecordSide.Src))[StateFields.Id].Should().Be(copied.Id);
        (await ControlAsync(kit, RecordSide.Dst))[StateFields.Id].Should().Be(copied.Id);
    }

    [Fact]
    public async Task A_confirmed_record_that_names_another_id_is_not_a_released_settle()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await witness.ReleaseExitSettleAsync(kit.Group, ExitSettleRecord.Of((await kit.ReadStateAsync())!)!, lease.Fence!)).Should().Be(MoveScripts.Written);
        var generation = ExitSettleRecord.ConfirmedGeneration((await kit.ReadStateAsync())!);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.ExitSettleConfirmed, $"other|{generation}");

        var state = (await kit.ReadStateAsync())!;

        ExitSettleRecord.Released(state).Should().BeNull();
        ExitSettleRecord.ConfirmedGeneration(state).Should().BeNull();
    }

    [Fact]
    public async Task A_released_exit_on_its_confirmed_generation_turns_durable_on_resume()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        (await witness.ReleaseExitSettleAsync(kit.Group, ExitSettleRecord.Of((await kit.ReadStateAsync())!)!, lease.Fence!)).Should().Be(MoveScripts.Written);

        var result = await kit.ResumeAsync(kit.Group, lease, Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Fact]
    public async Task A_kept_failover_after_its_enter_goes_on_without_the_binding()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var halted = new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "halted before DURABLE");
        (await kit.Sequence.ConfirmExitAsync(kit.Group, lease with { BeforeDurable = _ => Task.FromResult<TransitionResult?>(halted) }, Ct)).Should().Be(halted);
        await kit.RawSrc.ExecuteAsync("DEBUG", ChangeReplicationId);

        var result = await kit.ResumeAsync(kit.Group, lease, Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Theory]
    [InlineData("held")]
    [InlineData("lease")]
    [InlineData("unfenced")]
    public async Task A_refused_release_enters_neither_side(string refusal)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        switch (refusal)
        {
            case "held":
                await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldOp, "operator");
                break;
            case "lease":
                lease = lease with { Fence = lease.Fence! with { Token = "other" } };
                break;
            default:
                await kit.RawDst.HashDeleteAsync(kit.DstRecord, MoveScripts.ExitFenceEpochField);
                break;
        }

        var result = await kit.Sequence.ConfirmExitAsync(kit.Group, lease, Ct);

        result.Outcome.Should().Be(refusal == "lease" ? TransitionOutcome.LeaseLost : TransitionOutcome.ExitSettling);
        (await ControlAsync(kit, RecordSide.Src))[StateFields.Id].Should().Be(copied.Id);
        (await ControlAsync(kit, RecordSide.Dst))[StateFields.Id].Should().Be(copied.Id);
    }

    [Fact]
    public async Task A_released_exit_whose_kept_control_moved_stops()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        (await kit.Placement.Witnesses(kit.Generations, kit.Time).ReleaseExitSettleAsync(kit.Group, ExitSettleRecord.Of((await kit.ReadStateAsync())!)!, lease.Fence!)).Should().Be(MoveScripts.Written);
        await kit.RawSrc.ExecuteAsync("DEBUG", ChangeReplicationId);
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Id, "other");

        var result = await kit.ResumeAsync(kit.Group, lease, Ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        (await kit.ReadStateAsync())!.Field(StateFields.ExitSettle).Should().BeEmpty();
    }

    [Fact]
    public async Task The_confirmation_and_the_release_need_scripts()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var settle = ExitSettleRecord.Of((await kit.ReadStateAsync())!)!;

        (await new MoveScripts(kit.RawSrc, false, kit.SrcCapabilities.Version).ConfirmExitSettleAsync(kit.SrcRecord, settle.CopiedId, settle.FenceEp, settle.KeptGeneration))
            .Should().Be(MoveScripts.ExpectationFailed);
        (await new MoveScripts(kit.RawDst, false, kit.DstCapabilities.Version).ExitReleaseAsync(kit.StateKey, lease.Fence!, kit.DstRecord, settle, settle.KeptGeneration, keptEntered: false))
            .Should().Be(MoveScripts.ExpectationFailed);
        (await kit.ReadStateAsync())!.Field(StateFields.ExitSettle).Should().Be(settle.Id);
    }

    [Fact]
    public async Task A_lease_lost_after_the_source_fence_leaves_the_destination_unfenced()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        var sequence = lease with { HoldsLease = () => !kit.RawSrc.HashExists(kit.SrcRecord, MoveScripts.ExitFenceEpochField) };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), sequence, null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.LeaseLost);
        (await ControlAsync(kit, RecordSide.Src))[MoveScripts.ExitFenceEpochField].Should().Be((copied.Ep + 1).ToString(CultureInfo.InvariantCulture));
        (await ControlAsync(kit, RecordSide.Dst)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        (await kit.ReadStateAsync())!.Id.Should().Be(copied.Id);
    }
}
