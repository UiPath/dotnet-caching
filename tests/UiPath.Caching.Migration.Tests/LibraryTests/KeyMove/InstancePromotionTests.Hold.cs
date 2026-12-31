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

    [Theory]
    [InlineData(StateFields.HoldOp, "operator", false)]
    [InlineData(StateFields.HoldOp, "reassert", false)]
    [InlineData(StateFields.HoldOp, RouterMoveClaim.ConflictReason, true)]
    [InlineData(StateFields.HoldOp, StateRecovery.QuarantineHold, true)]
    [InlineData(StateFields.HoldAuto, "failure:src:failover", true)]
    public async Task The_way_back_promotes_and_cleans_under_an_operators_hold_only(string field, string hold, bool stops)
    {
        await using var kit = await OpenAsync(scripts: true, reverse: true);
        await kit.RawDst.HashSetAsync(kit.StateKey, field, hold);
        var state = (await kit.ReadStateAsync())!;
        var (moved, marked) = (kit.LibraryPrefix + "way-back", kit.LibraryPrefix + "way-back-marked");
        await kit.RawDst.StringSetAsync(N(kit, moved), "v1");
        var src = Records(kit, RecordSide.Src, marked).Effect;
        await kit.RawDst.StringSetAsync(N(kit, marked), "old");
        await kit.RawSrc.StringSetAsync(src.Data, "written");
        await kit.RawSrc.StringSetAsync(src.Marker, "m1");
        var witness = Witness(kit);

        (await witness.PromoteAsync(kit.Group, moved, state, Options(kit), Ct)).Should().Be(stops ? InstancePromotionOutcome.Held : InstancePromotionOutcome.Moved);
        (await witness.CleanMarkerAsync(kit.Group, marked, state, "m1", null, Ct)).Should().Be(stops ? InstancePromotionOutcome.Held : InstancePromotionOutcome.MarkerCleaned);

        (await kit.RawDst.KeyExistsAsync(N(kit, moved))).Should().Be(stops);
        (await kit.RawSrc.StringGetAsync(L(kit, moved))).Should().Be(stops ? RedisValue.Null : "v1");
        (await kit.RawDst.KeyExistsAsync(N(kit, marked))).Should().Be(stops);
        (await kit.RawSrc.KeyExistsAsync(src.Marker)).Should().Be(stops);
    }

    // The operator held the group before the unit began, so only a hold of another kind can stop it.
    [Theory]
    [InlineData(StateFields.HoldAuto, "failure:src:failover", false, true)]
    [InlineData(StateFields.HoldAuto, "failure:src:failover", true, true)]
    [InlineData(StateFields.HoldOp, RouterMoveClaim.ConflictReason, false, true)]
    [InlineData(StateFields.HoldOp, RouterMoveClaim.ConflictReason, true, true)]
    [InlineData(StateFields.HoldOp, "another operator", false, false)]
    [InlineData(StateFields.HoldOp, "another operator", true, false)]
    public async Task A_pause_placed_during_a_unit_of_a_held_way_back_stops_it_before_the_source_delete(string field, string hold, bool marker, bool stops)
    {
        await using var kit = await OpenAsync(scripts: true, reverse: true);
        await kit.RawDst.HashSetAsync(kit.StateKey, StateFields.HoldOp, "operator");
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "way-back-in-flight";
        await kit.RawDst.StringSetAsync(N(kit, logical), "v1");
        if (marker)
        {
            var src = Records(kit, RecordSide.Src, logical).Effect;
            await kit.RawSrc.StringSetAsync(src.Data, "written");
            await kit.RawSrc.StringSetAsync(src.Marker, "m1");
        }

        var witness = marker ? Witness(kit, dst: AtCall(kit.RawDst, 1, after: HoldAsync)) : Witness(kit, src: AtCall(kit.RawSrc, CheckCall, after: HoldAsync));

        var outcome = await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        var ran = marker ? InstancePromotionOutcome.MarkerCleaned : InstancePromotionOutcome.Moved;
        outcome.Should().Be(stops ? InstancePromotionOutcome.Held : ran);
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().Be(stops);
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)(marker ? "written" : "v1"));

        Task HoldAsync() => kit.RawDst.HashSetAsync(kit.StateKey, field, hold);
    }
}
