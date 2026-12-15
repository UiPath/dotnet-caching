using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task An_empty_logical_key_is_refused_before_it_reaches_the_server(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);

        await ((Func<Task>)(() => EffectAsync(witness, kit, state.Id, string.Empty, RecordSide.Dst, RedisValue.Null, "value"))).Should().ThrowAsync<ArgumentException>();
        await ((Func<Task>)(() => witness.ReadAsync(kit.Group, string.Empty, state, Ct))).Should().ThrowAsync<ArgumentException>();
        await ((Func<Task>)(() => witness.SettleKeyAsync(kit.Group, string.Empty, state.Id, () => true, Ct))).Should().ThrowAsync<ArgumentException>();
        ((Action)(() => witness.CreateRepairTarget(state, string.Empty, RecordSide.Dst))).Should().Throw<ArgumentException>();
    }

    [Fact]
    public async Task A_persistent_effect_refuses_an_index_entry_without_a_name()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "value";
        var keys = Records(kit, RecordSide.Dst, logical).Effect;
        var scripts = kit.DstCapabilities.MoveScriptsOn(kit.RawDst, "dst");
        var index = new WitnessIndex(kit.Placement.Names(RecordSide.Dst).WitnessIndex(kit.Group, 0), RedisValue.EmptyString);

        await ((Func<Task>)(() => scripts.PersistentCheckedEffectAsync(
            keys, new CheckedMoveExpectation(state.Id, RedisValue.Null, RedisValue.Null, RedisValue.Null), "value", MoveScripts.NoExpiry, "token", index, kit.Time, Ct)))
            .Should().ThrowAsync<ArgumentException>();
        await ((Func<Task>)(() => scripts.WriteWitnessAsync(keys.Control, keys.Tokens, state.Id, ["token"], index))).Should().ThrowAsync<ArgumentException>();
    }
}
