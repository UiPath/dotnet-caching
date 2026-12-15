using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// A repair of a forward done instance move keeps its sweep, so the source sweep does not open again after the source stopped.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceRepairSweepTests(TwoServerFixture fixture)
{
    [Theory]
    [InlineData("current")]
    [InlineData("stale")]
    [InlineData("none")]
    public async Task A_reassert_of_a_forward_done_state_carries_only_the_sweep_of_its_own_identity(string swept)
    {
        await using var rk = await InstanceRecoveryKit.CreateAsync(fixture);
        var kit = rk.Kit;
        var moved = await rk.MoveToS1Async();
        foreach (var (database, record) in new[] { (kit.RawDst, kit.StateKey), (kit.RawSrc, kit.SrcRecord), (kit.RawDst, kit.DstRecord) })
        {
            await database.HashSetAsync(record, StateFields.State, KeyMoveStates.Done);
        }

        if (swept != "none")
        {
            await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.Swept, swept == "current" ? moved.Id : MoveScripts.NewNonce());
        }

        var result = await rk.StateRecovery.ReassertAsync(kit.Group, "confirm", null, null, null, TestContext.Current.CancellationToken);

        result.Outcome.Should().Be(RecoveryOutcome.Done);
        var state = (await kit.ReadStateAsync())!;
        state.Id.Should().NotBe(moved.Id);
        state.State.Should().Be(KeyMoveStates.Done);
        state.Swept.Should().Be(swept == "current" ? state.Id : string.Empty, "a sweep of an older identity proves nothing about this one");
    }
}
