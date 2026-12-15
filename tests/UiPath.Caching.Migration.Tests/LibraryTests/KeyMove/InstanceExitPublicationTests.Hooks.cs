using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceExitPublicationTests
{
    [Fact]
    public async Task An_automatic_abandon_runs_none_of_the_exit_hooks_and_releases_no_claim()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Outcome.Should().Be(TransitionOutcome.ExitSettling);
        await kit.RawDst.HashSetAsync(kit.StateKey, [
            new(StateFields.ExitSettleGeneration, "lost-run:lost-replication"),
            new(StateFields.ExitSettleDestination, $"{copied.Ep}|{copied.Id}|other-run:other-replication"),
        ]);
        var hooks = new List<string>();

        var result = await kit.ResumeAsync(kit.Group, WithExitHooks(lease, hooks), Ct);

        result.Outcome.Should().Be(TransitionOutcome.StateChanged);
        await ShouldBeAbandonedAsync(kit, copied);
        hooks.Should().BeEmpty();
        (await kit.ReadStateAsync())!.Field(StateFields.Release).Should().BeEmpty();
    }

    [Fact]
    public async Task A_fence_lift_runs_none_of_the_exit_hooks_and_releases_no_claim()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "TRANSIT", TwoServerKit.CutMode.Down, times: 2 * TransitSendsPerAttempt));
        var hooks = new List<string>();

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), WithExitHooks(await LeaseAsync(kit), hooks), null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.ExitNotPublished);
        hooks.Should().BeEmpty();
        var state = (await kit.ReadStateAsync())!;
        state.Should().Match<StateRecord>(s => s.Durable && s.State == KeyMoveStates.Copied && s.Ep == copied.Ep + 1);
        state.Field(StateFields.Release).Should().BeEmpty();
    }

    [Fact]
    public async Task A_source_fence_refused_on_the_retry_lifts_both_fences()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        kit.Cuts.Add(new TwoServerKit.Cut(RecordSide.Dst, "TRANSIT", TwoServerKit.CutMode.Down, times: TransitSendsPerAttempt));
        var transits = 0;
        kit.OnExec = step =>
        {
            if (step == "dst:transit" && ++transits == TransitSendsPerAttempt)
            {
                kit.RawSrc.HashSet(kit.SrcRecord, StateFields.Id, "other");
            }
        };

        var result = await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), await LeaseAsync(kit), null, Ct);

        result.Outcome.Should().Be(TransitionOutcome.ExitNotPublished);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(s => s.Durable && s.State == KeyMoveStates.Copied && s.Ep == copied.Ep + 1);
        (await ControlAsync(kit, RecordSide.Src)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
        (await ControlAsync(kit, RecordSide.Dst)).Should().NotContainKey(MoveScripts.ExitFenceEpochField);
    }

    [Fact]
    public async Task A_kept_enter_no_replica_holds_stops_the_exit_even_on_a_way_back()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(ExpectedReplicas: 1));
        var keptLost = false;
        kit.WaitAcknowledgments = (side, requested) => keptLost && side == RecordSide.Src ? 0 : requested;
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        keptLost = true;

        var result = await kit.Sequence.ConfirmExitAsync(kit.Group, lease with { WayBack = true }, Ct);

        result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        result.Detail.Should().Contain("kept exit control record");
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
    }

    [Fact]
    public async Task A_way_back_resume_commits_once_the_kept_replica_acknowledges_again()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(ExpectedReplicas: 1));
        var keptLost = false;
        kit.WaitAcknowledgments = (side, requested) => keptLost && side == RecordSide.Src ? 0 : requested;
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        keptLost = true;
        (await kit.Sequence.ConfirmExitAsync(kit.Group, lease with { WayBack = true }, Ct)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        keptLost = false;

        var result = await kit.ResumeAsync(kit.Group, lease with { WayBack = true }, Ct);

        result.Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.ReadStateAsync())!.Should().Match<StateRecord>(s => s.Durable && s.State == KeyMoveStates.Off);
    }

    private static SequenceOptions WithExitHooks(SequenceOptions lease, List<string> hooks) => lease with
    {
        Release = "probe-token:1:" + KeyMoveStates.Off,
        BindClaimPublication = true,
        BeforeCommit = _ => Hook(hooks, "commit"),
        BeforeDurable = _ => Hook(hooks, "durable"),
        AfterMarker = (_, _) => Hook(hooks, "marker"),
    };

    private static Task<TransitionResult?> Hook(List<string> hooks, string name)
    {
        hooks.Add(name);
        return Task.FromResult<TransitionResult?>(null);
    }
}
