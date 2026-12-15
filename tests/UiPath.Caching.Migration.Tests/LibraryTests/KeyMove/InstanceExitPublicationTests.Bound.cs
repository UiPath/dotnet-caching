using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceExitPublicationTests
{
    private const string DstTransitStep = "dst:transit";

    // The read of the single retry among the state reads that follow a landed TRANSIT.
    private const int RetryStateRead = 3;

    [Theory]
    [InlineData("durable fallback", true)]
    [InlineData("durable fallback", false)]
    [InlineData("commit begin fallback", true)]
    [InlineData("commit begin fallback", false)]
    [InlineData("durable plan", true)]
    [InlineData("durable plan", false)]
    [InlineData("commit begin plan", true)]
    [InlineData("commit begin plan", false)]
    public async Task A_scripts_off_write_refuses_when_the_exit_release_changes_before_its_exec(string write, bool released)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture, new TwoServerKit.KitOptions(SrcScripts: false, DstScripts: false));
        var copied = await CopiedBackAsync(kit);
        var target = ExitTarget(copied);
        var scripts = new MoveScripts(kit.RawDst, true, kit.DstCapabilities.Version);
        (await scripts.TransitAsync(kit.StateKey, StateExpectation.Holding(copied.Ep, copied.Id, 1), target)).Should().Be(MoveScripts.Written);
        if (released)
        {
            await kit.RawDst.HashSetAsync(kit.StateKey, [new(StateFields.ExitSettleKept, "src"), new(StateFields.ExitSettleConfirmed, $"{target.Id}|run:replication")]);
        }

        // A named release drops between the read and the EXEC; an absent one is replaced by the release of another exit.
        var step = write.StartsWith("durable", StringComparison.Ordinal) ? "dst:durable" : "dst:cmt";
        var changed = false;
        kit.BeforeExecAsync = _ => Task.CompletedTask;
        kit.AfterCommitBeginAsync = () => Task.CompletedTask;
        kit.OnExec = executed =>
        {
            if (executed != step || changed)
            {
                return;
            }

            changed = true;
            if (released)
            {
                kit.RawDst.HashDelete(kit.StateKey, StateFields.ExitSettleConfirmed);
            }
            else
            {
                kit.RawDst.HashSet(kit.StateKey, [new(StateFields.ExitSettleKept, "src"), new(StateFields.ExitSettleConfirmed, "other|run:replication")]);
            }
        };
        var fallback = new MoveScripts(kit.DstDb, false, kit.DstCapabilities.Version);

        var code = write switch
        {
            "durable fallback" => await fallback.DurableAsync(kit.StateKey, target.Id),
            "commit begin fallback" => await fallback.CommitBeginAsync(kit.StateKey, target.Id),
            "durable plan" => (await kit.DstState.RunAsync(MoveScripts.DurableOp(kit.StateKey, target.Id, string.Empty, null), false)).Code,
            _ => (await kit.DstState.RunAsync(MoveScripts.CommitBeginOp(kit.StateKey, target.Id, null), false)).Code,
        };

        changed.Should().BeTrue();
        code.Should().Be(MoveScripts.ExpectationFailed);
        var state = (await kit.ReadStateAsync())!;
        state.Durable.Should().BeFalse();
        state.Field(StateFields.CommitBegun).Should().NotBe(target.Id);
    }

    [Fact]
    public async Task An_exit_whose_kept_control_cannot_be_read_refuses_the_abandon()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        var target = ExitTarget(copied);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, target, lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);

        // A string where the control hash belongs makes the read fail with a server error.
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        await kit.RawSrc.StringSetAsync(kit.SrcRecord, "unreadable");

        var result = await kit.Sequence.AbandonAsync(kit.Group, false, 1, lease, Ct);

        result.Should().Be(new TransitionResult(TransitionOutcome.AbandonRefused, Detail: InstanceTransitionSequence.ExitKeptEntered));
        (await kit.ReadStateAsync())!.Id.Should().Be(target.Id);
    }

    [Fact]
    public async Task A_reselect_of_a_pending_exit_whose_kept_control_holds_the_target_is_refused()
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        var target = ExitTarget(copied);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, target, lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        await kit.RawSrc.HashSetAsync(kit.SrcRecord, [new(StateFields.Id, target.Id), new(StateFields.Ep, target.Ep), new(StateFields.Durable, 0)]);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.RecoveryAdmissionId, target.Id);
        var published = (await kit.ReadStateAsync())!;
        var nonce = MoveScripts.NewNonce();
        var next = new StateTarget(published.State, published.Direction, published.NPop, published.Ep + 1, nonce, published.Prev, 2) { Set = [(StateFields.RecoveryAdmissionId, nonce)] };

        var result = await kit.Sequence.RunAsync(kit.Group, StateExpectation.Holding(published.Ep, published.Id, 0), next, lease, Ct);

        result.Outcome.Should().Be(TransitionOutcome.CommitIncomplete);
        (await kit.ReadStateAsync())!.Id.Should().Be(target.Id);
    }
}
