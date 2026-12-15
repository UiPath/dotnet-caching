using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public async Task A_peer_witness_lost_after_the_local_effect_is_recovered_by_the_next_settle(bool scripts, bool clusterSource)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "crash";
        var placement = ClusterPlacement(kit, clusterSource, dstCluster: false);
        await InstallControlIdsAsync(kit, placement, state.Id, logical);
        var src = placement.Names(RecordSide.Src).WitnessRecords(RecordSide.Src, kit.Group, logical);
        var dst = placement.Names(RecordSide.Dst).WitnessRecords(RecordSide.Dst, kit.Group, logical);
        var failure = new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the process stopped before the peer write");
        var crashing = WithDatabases(kit, kit.RawSrc, FailWrites(kit.RawDst, failure), placement: placement);

        (await EffectAsync(crashing, kit, state.Id, logical, RecordSide.Src, RedisValue.Null, "value")).Outcome.Should().Be(CheckedMoveOutcome.Unknown);
        (await kit.RawDst.SetLengthAsync(dst.PeerWitnesses)).Should().Be(0);

        // Only the index entry that the local effect wrote leads the leader to the key.
        var recovered = placement.Witnesses(kit.Generations, kit.Time);
        (await recovered.SettleAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();
        (await kit.RawDst.SetMembersAsync(dst.PeerWitnesses)).Should().Equal(await kit.RawSrc.SetMembersAsync(src.Effect.Tokens));
        (await recovered.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"value");
    }
}
