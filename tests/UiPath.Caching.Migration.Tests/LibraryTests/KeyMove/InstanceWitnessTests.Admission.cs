using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Theory]
    [InlineData(true, true, true)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(false, false, true)]
    public async Task Recovery_keeps_a_repair_marker_restored_after_an_absent_control_was_admitted(bool scripts, bool recreate, bool markerOnly)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var prepared = await PrepareAsync(kit);
        (await kit.RunAsync(prepared, TwoServerKit.Target(prepared, KeyMoveStates.Off, "none"))).Outcome.Should().Be(TransitionOutcome.Completed);
        var off = (await kit.ReadStateAsync())!;
        await kit.RawDst.KeyDeleteAsync(kit.StateKey);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        var marker = new HashEntry(InstanceWitness.RepairIdentity, "rolled-repair");
        HashEntry[] restored = markerOnly ? [marker] : [marker, new(StateFields.Ep, off.Ep - 1), new(StateFields.Id, "rolled-repair"), new(StateFields.Durable, "1")];
        var reachedCut = false;
        kit.BeforeExecAsync = step =>
        {
            if (step == "src:ctlsync")
            {
                RestoreControl();
            }

            return Task.CompletedTask;
        };

        var result = recreate
            ? await recovery.StateRecovery.RecreateAsync(kit.Group, [new PeerIdentity(off.State, off.Direction, off.Ep, off.Id)], ["c1"], null, Ct)
            : await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", null, null, null, Ct);

        reachedCut.Should().BeTrue();
        result.Transition.Should().NotBeNull();
        result.Transition!.Outcome.Should().NotBe(TransitionOutcome.Completed);
        (await kit.RawSrc.HashGetAllAsync(kit.SrcRecord)).Should().BeEquivalentTo(restored);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();

        void RestoreControl()
        {
            if (!reachedCut)
            {
                reachedCut = true;
                kit.Generations.Change(RecordSide.Src);
                kit.RawSrc.HashSet(kit.SrcRecord, restored);
            }
        }
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task Named_reassert_recovers_a_promotion_after_commit_begin(bool scripts, bool lostControl)
    {
        await using var recovery = await InstanceRecoveryKit.CreateAsync(fixture, new(SrcScripts: scripts, DstScripts: scripts));
        var kit = recovery.Kit;
        var prepared = await PrepareAsync(kit);
        (await kit.RunAsync(prepared, TwoServerKit.Target(prepared, KeyMoveStates.Copying) with { NPop = 1 }))
            .Outcome.Should().Be(TransitionOutcome.Completed);
        await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
        await kit.RawDst.KeyDeleteAsync(kit.DstRecord);
        var (stop, unpause) = await PauseAfterCommitBeginAsync(kit, async () =>
        {
            kit.Generations.Change(RecordSide.Src);
            if (lostControl)
            {
                await kit.RawSrc.KeyDeleteAsync(kit.SrcRecord);
            }
        });

        var result = await recovery.StateRecovery.ReassertAsync(kit.Group, "confirmed", (KeyMoveStates.Copying, "fwd"), ["c1"], null, Ct, stop);

        result.Transition!.Outcome.Should().Be(TransitionOutcome.LeaseLost);
        var pending = (await kit.ReadStateAsync())!;
        pending.Field(StateFields.CommitBegun).Should().Be(pending.Id);
        unpause();
        pending.Field(StateFields.RecoveryAdmission).Should().MatchRegex("^[0-9A-F]{64}$");
        (await kit.ResumeAsync(kit.Group, stop, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
        var adopted = (await kit.ReadStateAsync())!;
        adopted.Id.Should().Be(pending.Id);
        adopted.Durable.Should().BeTrue();
        adopted.Field(StateFields.RecoveryAdmission).Should().BeEmpty();
        adopted.Field(StateFields.RecoveryAdmissionId).Should().BeEmpty();
        await AssertCheckpointAsync(kit, adopted.Id);
    }
}
