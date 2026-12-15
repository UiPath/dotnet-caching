using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstanceWitnessTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_value_deleted_on_the_destination_does_not_fall_back_to_the_source_copy(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "deleted";
        await kit.RawSrc.StringSetAsync(logical, "old-source");
        await kit.RawDst.StringSetAsync(logical, "value");
        var witness = kit.Placement.Witnesses(kit.Generations, kit.Time);

        (await witness.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"value");
        (await EffectAsync(witness, kit, state.Id, logical, RecordSide.Dst, "value", RedisValue.Null)).Outcome.Should().Be(CheckedMoveOutcome.Applied);

        (await witness.ReadAsync(kit.Group, logical, state, Ct)).IsNull.Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_key_the_destination_never_wrote_still_reads_the_source_copy(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "untouched";
        await kit.RawSrc.StringSetAsync(logical, "source");

        (await kit.Placement.Witnesses(kit.Generations, kit.Time).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"source");
    }
}
