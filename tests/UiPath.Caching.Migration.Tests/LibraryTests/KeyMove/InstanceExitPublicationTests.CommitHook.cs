using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceExitPublicationTests
{
    [Fact]
    public async Task A_commit_hook_that_refuses_before_the_release_releases_nothing()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var refused = new TransitionResult(TransitionOutcome.StateChanged, Detail: "refused before the release");

        var result = await kit.Sequence.ConfirmExitAsync(kit.Group, lease with { BeforeCommit = _ => Task.FromResult<TransitionResult?>(refused) }, Ct);

        result.Should().Be(refused);
        var state = (await kit.ReadStateAsync())!;
        state.Field(StateFields.ExitSettle).Should().Be(state.Id);
        state.Field(StateFields.ExitSettleConfirmed).Should().BeEmpty();
        (await ControlAsync(kit, RecordSide.Src))[StateFields.Id].Should().Be(copied.Id);
        (await ControlAsync(kit, RecordSide.Dst)).Should().ContainKey(MoveScripts.ExitFenceEpochField);
    }

    [Fact]
    public async Task A_confirmation_runs_the_commit_hook_once_before_the_kept_enter()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var calls = 0;

        var result = await kit.Sequence.ConfirmExitAsync(kit.Group, lease with { BeforeCommit = _ => Task.FromResult<TransitionResult?>(++calls > 1 ? new TransitionResult(TransitionOutcome.StateChanged) : null) }, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.Completed));
        calls.Should().Be(1);
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Fact]
    public async Task A_resumed_exit_whose_kept_side_entered_commits_without_the_commit_hook()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        var halted = new TransitionResult(TransitionOutcome.CommitIncomplete, Detail: "halted before DURABLE");
        (await kit.Sequence.ConfirmExitAsync(kit.Group, lease with { BeforeDurable = _ => Task.FromResult<TransitionResult?>(halted) }, Ct)).Should().Be(halted);
        var released = (await kit.ReadStateAsync())!;

        // A Dst failover drops the release after both sides entered.
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.ExitSettle, released.Id);
        await kit.RawDst.HashDeleteAsync(kit.StateKey, StateFields.ExitSettleConfirmed);
        var refused = new TransitionResult(TransitionOutcome.StateChanged, Detail: "refused after the kept enter");

        var result = await kit.ResumeAsync(kit.Group, lease with { BeforeCommit = _ => Task.FromResult<TransitionResult?>(refused) }, Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(s => s.Durable && s.Id == released.Id);
    }

    [Fact]
    public async Task A_resumed_release_whose_kept_side_has_not_entered_runs_the_commit_hook_first()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Src, "CTLSYNC", TwoServerKit.CutMode.Down));
        (await kit.Sequence.ConfirmExitAsync(kit.Group, lease, Ct)).Outcome.Should().NotBe(TransitionOutcome.Completed);
        kit.Cuts.Clear();
        (await kit.ReadStateAsync())!.Field(StateFields.ExitSettleConfirmed).Should().NotBeEmpty();
        var refused = new TransitionResult(TransitionOutcome.StateChanged, Detail: "refused before the kept enter");

        (await kit.ResumeAsync(kit.Group, lease with { BeforeCommit = _ => Task.FromResult<TransitionResult?>(refused) }, Ct)).Should().Be(refused);
        (await ControlAsync(kit, RecordSide.Src))[StateFields.Id].Should().Be(copied.Id);

        var calls = 0;
        var result = await kit.ResumeAsync(kit.Group, lease with { BeforeCommit = _ => Task.FromResult<TransitionResult?>(++calls > 1 ? refused : null) }, Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        calls.Should().Be(1);
        (await kit.ReadStateAsync())!.Durable.Should().BeTrue();
    }

    [Fact]
    public async Task A_resumed_release_whose_kept_side_entered_commits_without_the_commit_hook()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (copied, lease) = await KeptEnteredReleaseAsync(kit);
        var refused = new TransitionResult(TransitionOutcome.StateChanged, Detail: "refused after the kept enter");

        var result = await kit.ResumeAsync(kit.Group, lease with { BeforeCommit = _ => Task.FromResult<TransitionResult?>(refused) }, Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(s => s.Durable && s.Id == copied.Id);
    }

    [Fact]
    public async Task A_resumed_release_that_cannot_read_the_kept_control_runs_the_commit_hook()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (_, lease) = await KeptEnteredReleaseAsync(kit);
        var failed = false;
        kit.BeforeHashGetOf = (side, _, fields) =>
        {
            if (side == RecordSide.Src && fields is [var id, var ep] && id == StateFields.Id && ep == StateFields.Ep && !failed)
            {
                failed = true;
                throw new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the kept control read failed", null, CommandStatus.Sent);
            }
        };
        var refused = new TransitionResult(TransitionOutcome.StateChanged, Detail: "refused on an unreadable kept control");

        var result = await kit.ResumeAsync(kit.Group, lease with { BeforeCommit = _ => Task.FromResult<TransitionResult?>(refused) }, Ct);

        failed.Should().BeTrue();
        result.Should().Be(refused);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
    }

    [Fact]
    public async Task A_plain_transition_to_an_exit_is_refused_with_an_alert()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);

        var result = await kit.RunAsync(copied, ExitTarget(copied));

        result.Should().Be(new TransitionResult(TransitionOutcome.BarrierStuck, Detail: InstanceTransitionSequence.ExitOutsideSettle));
        kit.Reports.Should().ContainSingle(report => report.Kind == BarrierStuckAlert && report.Detail == result.Detail);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(s => s.Durable && s.Id == copied.Id);
    }

    // The confirmation releases and the kept side enters, then the dropped enter is cut, so the release stays open with the kept side entered.
    private static async Task<(StateRecord Copied, SequenceOptions Lease)> KeptEnteredReleaseAsync(TwoServerKit kit)
    {
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "CTLSYNC", TwoServerKit.CutMode.Down));
        (await kit.Sequence.ConfirmExitAsync(kit.Group, lease, Ct)).Outcome.Should().NotBe(TransitionOutcome.Completed);
        kit.Cuts.Clear();
        var released = (await kit.ReadStateAsync())!;
        released.Field(StateFields.ExitSettleConfirmed).Should().NotBeEmpty();
        released.Durable.Should().BeFalse();
        (await ControlAsync(kit, RecordSide.Src))[StateFields.Id].Should().Be(released.Id);
        return (released, lease);
    }
}
