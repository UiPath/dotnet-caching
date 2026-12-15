using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceExitPublicationTests
{
    // One publication attempt sends its TRANSIT twice before it gives up.
    private const int TransitSendsPerAttempt = 2;

    [Fact]
    public async Task A_transit_that_fails_once_publishes_on_the_single_retry()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var cut = new TwoServerKit.Cut(RecordSide.Dst, "TRANSIT", TwoServerKit.CutMode.Down, times: TransitSendsPerAttempt);
        kit.Cuts.Add(cut);

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleClean));
        cut.Fired.Should().Be(TransitSendsPerAttempt);
    }

    [Fact]
    public async Task A_transit_that_fails_twice_lifts_both_fences_in_one_transition()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var cut = new TwoServerKit.Cut(RecordSide.Dst, "TRANSIT", TwoServerKit.CutMode.Down, times: 2 * TransitSendsPerAttempt);
        kit.Cuts.Add(cut);

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.ExitNotPublished);
        cut.Fired.Should().Be(2 * TransitSendsPerAttempt);
        var state = (await kit.ReadStateAsync())!;
        state.Should().Match<StateRecord>(s => s.Durable && s.State == KeyMoveStates.Copied && s.Ep == copied.Ep + 1);
        state.Field(StateFields.ExitSettle).Should().BeEmpty();
        (await ControlAsync(kit, RecordSide.Src)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        (await ControlAsync(kit, RecordSide.Dst)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
    }

    [Fact]
    public async Task A_transit_whose_reply_is_lost_reads_back_the_published_exit_and_settles()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "TRANSIT", TwoServerKit.CutMode.Lost, times: 1));

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.ExitSettling, Detail: InstanceTransitionSequence.ExitSettleClean));
        var state = (await kit.ReadStateAsync())!;
        state.Field(StateFields.ExitSettle).Should().Be(state.Id);
    }

    [Fact]
    public async Task A_destination_fence_refused_after_the_source_fence_lifts_the_source_fence()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        await kit.RawDst.HashSetAsync(kit.DstRecord, StateFields.Id, "other");

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.ExitNotPublished);
        (await ControlAsync(kit, RecordSide.Src)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        (await kit.ReadStateAsync())!.Field(StateFields.ExitSettle).Should().BeEmpty();
    }
}
