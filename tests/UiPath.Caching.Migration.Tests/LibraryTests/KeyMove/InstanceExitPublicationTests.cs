using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed partial class InstanceExitPublicationTests(TwoServerFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task The_exit_is_published_over_both_fences_with_its_settle_record()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var target = ExitTarget(copied);

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, target, await LeaseAsync(kit), null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.ExitSettling);
        var published = (await kit.ReadStateAsync())!;
        published.Id.Should().Be(target.Id);
        published.Durable.Should().BeFalse();
        var src = await ControlAsync(kit, RecordSide.Src);
        var dst = await ControlAsync(kit, RecordSide.Dst);
        src[MoveScripts.ExitFenceEpochField].Should().Be((copied.Ep + 1).ToString(System.Globalization.CultureInfo.InvariantCulture));
        dst[MoveScripts.ExitFenceEpochField].Should().Be(src[MoveScripts.ExitFenceEpochField]);
        published.Field(StateFields.ExitSettle).Should().Be(target.Id);
        published.Field(StateFields.ExitSettleKept).Should().Be("src");
        published.Field(StateFields.ExitSettleGeneration).Should().Be(src[MoveScripts.ExitFenceGenerationField]);
        published.Field(StateFields.ExitSettleSource).Should().Be($"{copied.Ep}|{copied.Id}|{src[MoveScripts.ExitFenceGenerationField]}");
        published.Field(StateFields.ExitSettleDestination).Should().Be($"{copied.Ep}|{copied.Id}|{dst[MoveScripts.ExitFenceGenerationField]}");
        src[StateFields.Id].Should().Be(copied.Id);
        dst[StateFields.Id].Should().Be(copied.Id);
    }

    [Fact]
    public async Task A_repeated_exit_transit_reports_the_repeat()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var target = ExitTarget(copied) with { Set = [(StateFields.ExitSettle, "x")] };
        var lease = await LeaseAsync(kit);
        var exit = await FenceBothAsync(kit, copied);
        var op = MoveScripts.ExitTransitOp(kit.StateKey, kit.DstRecord, StateExpectation.Holding(copied.Ep, copied.Id, 1), target, lease.Fence!, exit);

        (await kit.DstState.RunAsync(op, false)).Code.Should().Be(MoveScripts.Written);
        (await kit.DstState.RunAsync(op, false)).Code.Should().Be(MoveScripts.Repeated);
    }

    [Theory]
    [InlineData("generation")]
    [InlineData("unfenced")]
    [InlineData("source")]
    [InlineData("held")]
    [InlineData("pending")]
    public async Task The_exit_transit_refuses_a_publication_that_does_not_match_the_fences(string mismatch)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var target = ExitTarget(copied);
        var lease = await LeaseAsync(kit);
        var exit = await FenceBothAsync(kit, copied);
        switch (mismatch)
        {
            case "generation":
                exit = exit with { Destination = exit.Destination with { FencedGeneration = "other:generation" } };
                break;
            case "unfenced":
                await kit.RawDst.HashDeleteAsync(kit.DstRecord, MoveScripts.ExitFenceEpochField);
                break;
            case "source":
                exit = exit with { Source = exit.Source with { Ep = copied.Ep - 1 } };
                break;
            case "held":
                await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldOp, RouterMoveClaim.ConflictReason);
                break;
            default:
                await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.Durable, "0");
                break;
        }

        var op = MoveScripts.ExitTransitOp(
            kit.StateKey, kit.DstRecord, StateExpectation.Holding(copied.Ep, copied.Id, mismatch == "pending" ? 0 : 1), target, lease.Fence!, exit);

        (await kit.DstState.RunAsync(op, false)).Code.Should().Be(MoveScripts.ExitPublicationRefused);
        (await kit.ReadStateAsync())!.Id.Should().Be(copied.Id);
    }

    [Fact]
    public async Task A_forward_exit_is_published_through_its_gate_and_keeps_the_destination()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedForwardAsync(kit);
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };
        var sequence = await kit.ApproveAsync(copied, target, await LeaseAsync(kit));

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, target, sequence, null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.ExitSettling);
        var published = (await kit.ReadStateAsync())!;
        published.Field(StateFields.ExitSettleKept).Should().Be("dst");
        published.Field(StateFields.ExitSettleGeneration).Should().Be((await ControlAsync(kit, RecordSide.Dst))[MoveScripts.ExitFenceGenerationField]);
        published.Field(StateFields.GatedTransit).Should().Be(target.Id);
    }

    [Theory]
    [InlineData("forward population")]
    [InlineData("off population")]
    [InlineData("stale")]
    [InlineData("unleased")]
    [InlineData("lost")]
    [InlineData("epoch")]
    [InlineData("control")]
    public async Task An_exit_that_cannot_be_published_leaves_no_fence(string refusal)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = refusal == "forward population" ? await CopiedForwardAsync(kit) : await CopiedBackAsync(kit);
        var target = refusal == "forward population" ? TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 0 } : ExitTarget(copied);
        var sequence = await LeaseAsync(kit);
        switch (refusal)
        {
            case "off population":
                target = target with { NPop = 1 };
                break;
            case "stale":
                copied = copied with { Ep = copied.Ep - 1 };
                target = ExitTarget(copied);
                break;
            case "unleased":
                sequence = new SequenceOptions();
                break;
            case "lost":
                sequence = sequence with { HoldsLease = () => false };
                break;
            case "epoch":
                target = target with { Ep = target.Ep + 1 };
                break;
            case "control":
                await kit.RawSrc.HashSetAsync(kit.SrcRecord, StateFields.Id, "other");
                break;
        }

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, target, sequence, null, Ct);

        result.Outcome.Should().Be(refusal is "unleased" or "lost" ? TransitionOutcome.LeaseLost : TransitionOutcome.StateChanged);
        (await kit.ReadStateAsync())!.Field(StateFields.ExitSettle).Should().BeEmpty();
        (await ControlAsync(kit, RecordSide.Src)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        (await ControlAsync(kit, RecordSide.Dst)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
    }

    [Fact]
    public async Task The_exit_transit_refuses_without_scripts_and_reads_its_own_write()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        var exit = await FenceBothAsync(kit, copied);
        var op = MoveScripts.ExitTransitOp(kit.StateKey, kit.DstRecord, StateExpectation.Holding(copied.Ep, copied.Id, 1), ExitTarget(copied), lease.Fence!, exit);
        var before = await kit.RawDst.HashGetAllAsync(kit.StateKey, CommandFlags.DemandMaster);

        op.Plan(before).Code.Should().Be(MoveScripts.ExitPublicationRefused);
        op.Applied(before).Should().BeFalse();
        (await kit.DstState.RunAsync(op, false)).Code.Should().Be(MoveScripts.Written);
        op.Applied(await kit.RawDst.HashGetAllAsync(kit.StateKey, CommandFlags.DemandMaster)).Should().BeTrue();
    }

    [Fact]
    public async Task A_refused_gate_leaves_no_fence()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedForwardAsync(kit);
        var target = TwoServerKit.Target(copied, KeyMoveStates.Done) with { NPop = 1 };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, target, await LeaseAsync(kit), null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        (await ControlAsync(kit, RecordSide.Src)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        (await ControlAsync(kit, RecordSide.Dst)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
    }

    [Fact]
    public async Task A_held_group_is_not_fenced()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldAuto, "failures");

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        (await ControlAsync(kit, RecordSide.Src)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        (await ControlAsync(kit, RecordSide.Dst)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Commit_begin_and_durable_refuse_while_the_settle_is_open(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var target = ExitTarget(copied);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, target, await LeaseAsync(kit), null, Ct)).Outcome.Should().Be(TransitionOutcome.ExitSettling);
        var moves = new MoveScripts(kit.RawDst, scripts, kit.DstCapabilities.Version);
        var held = await kit.RawDst.HashGetAllAsync(kit.StateKey, CommandFlags.DemandMaster);

        (await moves.CommitBeginAsync(kit.StateKey, target.Id)).Should().Be(MoveScripts.ExpectationFailed);
        (await moves.DurableAsync(kit.StateKey, target.Id)).Should().Be(MoveScripts.ExpectationFailed);
        MoveScripts.CommitBeginOp(kit.StateKey, target.Id, null).Plan(held).Code.Should().Be(MoveScripts.ExpectationFailed);
        MoveScripts.DurableOp(kit.StateKey, target.Id, string.Empty, null).Plan(held).Code.Should().Be(MoveScripts.ExpectationFailed);
        MoveScripts.CommitBeginOp(kit.StateKey, "other", null).Plan(held).Code.Should().Be(MoveScripts.ExpectationFailed);
        var state = (await kit.ReadStateAsync())!;
        state.Durable.Should().BeFalse();
        state.Field(StateFields.CommitBegun).Should().NotBe(target.Id);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_enter_at_the_next_epoch_removes_the_fence(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(SrcScripts: scripts, DstScripts: scripts));
        var copied = await CopiedBackAsync(kit);
        foreach (var (db, key) in new[] { (kit.RawSrc, kit.SrcRecord), (kit.RawDst, kit.DstRecord) })
        {
            await db.HashSetAsync(key, [new(MoveScripts.ExitFenceEpochField, copied.Ep + 1), new(MoveScripts.ExitFenceGenerationField, "run:replication")]);
        }

        var same = TwoServerKit.Target(copied, KeyMoveStates.Copied, "rev") with { NPop = copied.NPop };
        (await kit.RunAsync(copied, same)).Outcome.Should().Be(TransitionOutcome.Completed);

        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var control = await ControlAsync(kit, side);
            control[StateFields.Ep].Should().Be(same.Ep.ToString(System.Globalization.CultureInfo.InvariantCulture));
            control.Should().NotContainKeys(MoveScripts.ExitFenceEpochField, MoveScripts.ExitFenceGenerationField);
        }
    }

    [Fact]
    public async Task Upkeep_lifts_a_fence_left_over_a_durable_state()
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = recovery.Kit;
        var copied = await CopiedBackAsync(kit);
        await FenceBothAsync(kit, copied);

        await recovery.Upkeep.CheckOnceAsync(kit.Group, Ct);

        var rebuilt = (await kit.ReadStateAsync())!;
        rebuilt.Ep.Should().Be(copied.Ep + 1);
        rebuilt.Durable.Should().BeTrue();
        (await ControlAsync(kit, RecordSide.Src)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        (await ControlAsync(kit, RecordSide.Dst)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
    }

    private static StateTarget ExitTarget(StateRecord copied) => TwoServerKit.Target(copied, KeyMoveStates.Off, "none");

    private static async Task<StateRecord> CopiedBackAsync(TwoServerKit kit)
    {
        var state = await kit.SeedAsync();
        (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copying, "rev") with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        state = (await kit.ReadStateAsync())!;
        (await kit.RunAsync(state, TwoServerKit.Target(state, KeyMoveStates.Copied, "rev") with { NPop = 1 })).Outcome.Should().Be(TransitionOutcome.Completed);
        return (await kit.ReadStateAsync())!;
    }

    private static async Task<StateRecord> CopiedForwardAsync(TwoServerKit kit)
    {
        await CopiedBackAsync(kit);
        await kit.RawDst.HashSetAsync(kit.StateKey, [new(StateFields.Direction, "fwd"), new(StateFields.NPop, 1)]);
        return (await kit.ReadStateAsync())!;
    }

    private static async Task<SequenceOptions> LeaseAsync(TwoServerKit kit)
    {
        var lease = kit.Placement.CreateLeaderLease(kit.Group, kit.Options, kit.Time);
        (await lease.TryHoldAsync()).Should().BeTrue();
        return new SequenceOptions(HoldsLease: () => lease.HoldsLease, Fence: lease.Fence);
    }

    private static async Task<ExitPublication> FenceBothAsync(TwoServerKit kit, StateRecord copied)
    {
        var fence = new InstanceExitFence(kit.Placement.Witnesses(kit.Generations, kit.Time));
        var (src, _) = await fence.FenceAsync(kit.Group, RecordSide.Src, copied.Id, copied.Ep, copied.Ep + 1);
        var (dst, _) = await fence.FenceAsync(kit.Group, RecordSide.Dst, copied.Id, copied.Ep, copied.Ep + 1);
        return new ExitPublication(src!, dst!, RecordSide.Src);
    }

    private static Task<Dictionary<string, string>> ControlAsync(TwoServerKit kit, RecordSide side) => kit.RecordAsync(side);
}
