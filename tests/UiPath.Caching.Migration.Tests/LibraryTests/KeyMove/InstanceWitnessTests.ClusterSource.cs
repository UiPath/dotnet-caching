using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_tagged_key_on_a_multislot_source_can_read_and_settle(bool scripts)
    {
        var endpoint = Environment.GetEnvironmentVariable("REDIS_CLUSTER_CONNECTION_STRING");
        Assert.SkipUnless(!string.IsNullOrEmpty(endpoint), "Set REDIS_CLUSTER_CONNECTION_STRING to run the cluster witness test.");
        await using var kit = await OpenAsync(scripts);
        await using var cluster = await ConnectionMultiplexer.ConnectAsync(endpoint ?? throw new InvalidOperationException("The cluster endpoint is missing."));
        var database = cluster.GetDatabase();
        using var views = MoveViews.Create(database, kit.RawDst, string.Empty);
        var placement = new MovePlacement(views, TwoServerKit.App, kit.LibraryPrefix, kit.SrcCapabilities, kit.DstCapabilities, dstCluster: false, srcCluster: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "{customer42}:value";
        var src = placement.Names(RecordSide.Src).WitnessRecords(RecordSide.Src, kit.Group, logical);
        await database.HashSetAsync(src.Effect.Control, StateFields.Id, state.Id);
        var witness = placement.Witnesses(kit.Generations, kit.Time);
        (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Src, RedisValue.Null, "value")).Outcome.Should().Be(CheckedMoveOutcome.Applied);

        (await witness.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"value");
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawDst.KeyDeleteAsync(dst.PeerWitnesses);
        (await witness.SettleAsync(kit.Group, state.Id, () => true, Ct)).Should().BeTrue();
        (await kit.RawDst.SetMembersAsync(dst.PeerWitnesses)).Should().Equal(await database.SetMembersAsync(src.Effect.Tokens));
    }
}
