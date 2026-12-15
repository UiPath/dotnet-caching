using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstancePromotionTests
{
    [Theory]
    [InlineData(KeyMoveStates.Copying, StateFields.HoldOp, false)]
    [InlineData(KeyMoveStates.Copying, StateFields.HoldAuto, false)]
    [InlineData(KeyMoveStates.Copying, StateFields.HoldOp, true)]
    [InlineData(KeyMoveStates.Copied, StateFields.HoldAuto, true)]
    public async Task A_held_record_admits_no_promotion_and_no_cleanup(string stage, string hold, bool cleanup)
    {
        await using var kit = await OpenAsync(scripts: true);
        var adopted = (await kit.ReadStateAsync())!;
        var state = hold == StateFields.HoldOp ? adopted with { State = stage, HoldOp = "reconcile" } : adopted with { State = stage, HoldAuto = "reconcile" };
        var logical = kit.LibraryPrefix + "held";
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawSrc.StringSetAsync(L(kit, logical), "old");
        await kit.RawDst.StringSetAsync(dst.Effect.Data, "written");
        await kit.RawDst.StringSetAsync(dst.Effect.Marker, "m1");
        var witness = Witness(kit);

        var outcome = cleanup
            ? await witness.CleanMarkerAsync(kit.Group, logical, state, "m1", null, Ct)
            : await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        outcome.Should().Be(InstancePromotionOutcome.Held);
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"old");
        (await kit.RawDst.StringGetAsync(dst.Effect.Marker)).Should().Be((RedisValue)"m1");
        (await kit.RawDst.KeyExistsAsync(dst.Effect.Fence)).Should().BeFalse();
        (await kit.RawSrc.SetLengthAsync(Records(kit, RecordSide.Src, logical).Effect.Tokens)).Should().Be(0);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_hold_placed_during_the_unit_stops_it_before_the_source_delete(bool scripts, bool marker)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "held-in-flight";
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1");
        if (marker)
        {
            await kit.RawDst.StringSetAsync(dst.Effect.Data, "written");
            await kit.RawDst.StringSetAsync(dst.Effect.Marker, "m1");
        }

        // The leader holds the record for reconciliation right before the source delete: after the CHK of the publish on the Dst, or after the Src read
        // that comes right before CLEAN1 in a cleanup.
        var witness = marker ? Witness(kit, src: AtCall(kit.RawSrc, 1, after: HoldAsync)) : Witness(kit, dst: AtCall(kit.RawDst, CheckCall, after: HoldAsync));

        (await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Held);

        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v1");
        (await kit.RawDst.StringGetAsync(dst.Effect.Data)).Should().Be((RedisValue)(marker ? "written" : "v1"));
        (await kit.RawSrc.SetLengthAsync(Records(kit, RecordSide.Src, logical).Effect.Tokens)).Should().Be(0);

        Task HoldAsync() => kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldAuto, "reconcile");
    }
}
