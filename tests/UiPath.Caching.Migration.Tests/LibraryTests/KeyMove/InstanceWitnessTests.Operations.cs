using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_retry_with_the_same_operation_after_an_unknown_outcome_completes_the_witness(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "retry";
        var src = Records(kit, RecordSide.Src, logical);
        var dst = Records(kit, RecordSide.Dst, logical);
        var failure = new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the reply was lost");
        var lost = WithDatabases(kit, kit.RawSrc, FailWrites(kit.RawDst, failure));

        (await EffectAsync(lost, kit, state.Id, logical, RecordSide.Src, RedisValue.Null, "value", "operation-1")).Outcome.Should().Be(CheckedMoveOutcome.Unknown);
        (await kit.RawDst.SetLengthAsync(dst.PeerWitnesses)).Should().Be(0);

        var retry = await EffectAsync(kit.Placement.Witnesses(kit.Generations, kit.Time), kit, state.Id, logical, RecordSide.Src, RedisValue.Null, "value", "operation-1");

        retry.Outcome.Should().Be(CheckedMoveOutcome.AlreadyApplied);
        var token = (await kit.RawSrc.SetMembersAsync(src.Effect.Tokens)).Should().ContainSingle().Which;
        token.ToString().Should().Be(state.Id + "/operation-1");
        (await kit.RawDst.SetMembersAsync(dst.PeerWitnesses)).Should().Equal(token);
        (await kit.RawSrc.StringGetAsync(src.Effect.Data)).Should().Be((RedisValue)"value");
    }

    [Fact]
    public async Task An_operation_id_cannot_stand_in_for_a_repair_proof()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);
        var logical = kit.LibraryPrefix + "value";

        await ((Func<Task>)(() => EffectAsync(witness, kit, state.Id, logical, RecordSide.Dst, RedisValue.Null, "value", string.Empty))).Should().ThrowAsync<ArgumentException>();
        await ((Func<Task>)(() => EffectAsync(witness, kit, state.Id, logical, RecordSide.Dst, RedisValue.Null, "value", "repair-dst"))).Should().ThrowAsync<ArgumentException>();
    }
}
