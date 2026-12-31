using UiPath.Caching.Migration.KeyMove;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed class WatchedWitnessRefusalTests
{
    private const string Reason = "unverified";

    [Theory]
    [InlineData(true, true, true, null, MoveScripts.WatchAborted, false)]
    [InlineData(true, true, true, true, MoveScripts.WatchAborted, false)]
    [InlineData(true, false, true, true, MoveScripts.ExitFenced, false)]
    [InlineData(false, false, true, true, MoveScripts.ExitFenced, false)]
    [InlineData(false, true, true, true, MoveScripts.IdentityMismatch, false)]
    [InlineData(true, true, false, true, MoveScripts.ExpectationFailed, false)]
    [InlineData(true, true, true, false, MoveScripts.WitnessesFull, true)]
    [InlineData(true, true, false, false, MoveScripts.ExpectationFailed, true)]
    [InlineData(false, true, true, false, MoveScripts.IdentityMismatch, false)]
    public void A_watched_witness_refusal_is_read_from_its_conditions(bool identity, bool unfenced, bool held, bool? room, long code, bool atCapacity) =>
        MoveScripts.WitnessRefusal(identity, unfenced, held, room).Should().Be((code, atCapacity));

    [Fact]
    public void An_abort_with_every_condition_held_leaves_the_write_unknown_with_its_contract()
    {
        var aborted = InstanceWitness.Unverified(MoveScripts.WatchAborted, Reason);

        aborted.Outcome.Should().Be(CheckedMoveOutcome.Unknown);
        aborted.LostContract.Should().BeFalse();
    }

    [Fact]
    public void A_fenced_reply_keeps_the_contract_and_a_refusal_loses_it()
    {
        var fenced = InstanceWitness.Unverified(MoveScripts.ExitFenced, Reason);
        var refused = InstanceWitness.Unverified(MoveScripts.ExpectationFailed, Reason);

        fenced.Should().Be(new CheckedMoveResult(CheckedMoveOutcome.Unknown, InstanceWriteResult.ExitFenced));
        refused.LostContract.Should().BeTrue();
    }

    [Fact]
    public void A_full_witness_set_is_no_proof_and_keeps_the_contract() =>
        InstanceWitness.Unverified(MoveScripts.WitnessesFull, Reason).Should().Be(new CheckedMoveResult(CheckedMoveOutcome.Unknown, CheckedMoveResult.TokenCapacity));

    [Fact]
    public void A_token_check_that_meets_a_newer_identity_keeps_the_contract() =>
        InstanceWitness.Unverified(MoveScripts.IdentityMismatch, Reason).Should().Be(new CheckedMoveResult(CheckedMoveOutcome.Unknown, InstanceWriteResult.IdentityChanged));
}
