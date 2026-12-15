using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceExitPublicationTests
{
    [Theory]
    [InlineData(true, null)]
    [InlineData(false, null)]
    [InlineData(true, "other")]
    [InlineData(false, "other")]
    public async Task A_pending_exit_without_a_release_that_names_it_never_commits(bool scripts, string? releasedFor)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (pending, lease) = await UnsettledExitAsync(kit, releasedFor);
        var moves = new MoveScripts(kit.RawDst, scripts, kit.DstCapabilities.Version);
        var held = await kit.RawDst.HashGetAllAsync(kit.StateKey, CommandFlags.DemandMaster);

        (await moves.CommitBeginAsync(kit.StateKey, pending.Id)).Should().Be(MoveScripts.ExpectationFailed);
        (await moves.DurableAsync(kit.StateKey, pending.Id)).Should().Be(MoveScripts.ExpectationFailed);
        MoveScripts.CommitBeginOp(kit.StateKey, pending.Id, null).Plan(held).Code.Should().Be(MoveScripts.ExpectationFailed);
        MoveScripts.DurableOp(kit.StateKey, pending.Id, string.Empty, null).Plan(held).Code.Should().Be(MoveScripts.ExpectationFailed);
        (await kit.ResumeAsync(kit.Group, lease, Ct)).Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.ReadStateAsync())!.Durable.Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_pending_exit_whose_release_names_it_commits(bool scripts)
    {
        await using var kit = await TwoServerKit.CreateAsync(fixture);
        var (pending, _) = await UnsettledExitAsync(kit, "own");
        var moves = new MoveScripts(kit.RawDst, scripts, kit.DstCapabilities.Version);
        var held = await kit.RawDst.HashGetAllAsync(kit.StateKey, CommandFlags.DemandMaster);

        MoveScripts.CommitBeginOp(kit.StateKey, pending.Id, null).Plan(held).Code.Should().Be(MoveScripts.Written);
        (await moves.CommitBeginAsync(kit.StateKey, pending.Id)).Should().Be(MoveScripts.Written);
        (await moves.DurableAsync(kit.StateKey, pending.Id)).Should().Be(MoveScripts.Written);
    }

    // A published exit whose open settle and release record are gone, with an optional release record put back.
    private static async Task<(StateRecord Pending, SequenceOptions Lease)> UnsettledExitAsync(TwoServerKit kit, string? releasedFor)
    {
        var copied = await CopiedBackAsync(kit);
        var lease = await LeaseAsync(kit);
        (await kit.Sequence.PublishExitAsync(kit.Group, copied, ExitTarget(copied), lease, null, Ct)).Detail.Should().Be(InstanceTransitionSequence.ExitSettleClean);
        await kit.RawDst.HashDeleteAsync(kit.StateKey, [StateFields.ExitSettle, StateFields.ExitSettleConfirmed]);
        var pending = (await kit.ReadStateAsync())!;
        if (releasedFor is not null)
        {
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.ExitSettleConfirmed, $"{(releasedFor == "own" ? pending.Id : releasedFor)}|run:replication");
        }

        return (pending, lease);
    }
}
