using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The writer rule a promotion relies on, with the library's writer: every two-copy write and delete ends on the new side and replaces its fence.
public sealed partial class InstancePromotionTests
{
    [Theory]
    [InlineData(true, false, false, false)]
    [InlineData(false, false, false, false)]
    [InlineData(true, true, false, false)]
    [InlineData(false, true, false, false)]
    [InlineData(true, false, true, false)]
    [InlineData(false, false, true, false)]
    [InlineData(true, true, true, false)]
    [InlineData(false, true, true, false)]
    [InlineData(true, false, false, true)]
    [InlineData(false, false, false, true)]
    public async Task The_writer_between_the_publish_and_the_source_delete_ends_on_the_target_and_a_read_returns_it(bool scripts, bool reverse, bool delete, bool noOrigin)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "writer-after-publish";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var (from, to) = (Records(kit, source, logical).Effect, Records(kit, target, logical).Effect);
        await Raw(kit, source).StringSetAsync(from.Data, "v1");
        var written = delete ? RedisValue.Null : (RedisValue)"v2";
        var results = new List<InstanceWriteResult>();

        // The writer runs once the publish of v1 is proven and before the compare-delete of the source copy.
        var cut = AtCall(Raw(kit, target), CheckCall, after: async () =>
            results.Add(await Writer(kit).WriteAsync(kit.Group, logical, noOrigin ? NoOriginCache : OriginBacked, state, written, MoveScripts.NoExpiry, Ct)));
        var promoter = target == RecordSide.Src ? Witness(kit, src: cut) : Witness(kit, dst: cut);

        var first = await promoter.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);
        var readAfterFirst = await Witness(kit).ReadAsync(kit.Group, logical, state, Ct);
        var second = await Witness(kit).PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        results.Should().Equal(InstanceWriteResult.Applied);
        first.Should().Be(delete ? InstancePromotionOutcome.TargetGone : InstancePromotionOutcome.SourceChanged);
        readAfterFirst.Should().Be(written);
        second.Should().Be(InstancePromotionOutcome.SourceAbsent);
        (await Raw(kit, target).StringGetAsync(to.Data)).Should().Be(written);
        (await Raw(kit, source).KeyExistsAsync(from.Data)).Should().BeFalse();
        (await Raw(kit, target).KeyExistsAsync(to.Marker)).Should().BeFalse();
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be(written);
    }

    [Theory]
    [InlineData(true, false, false)]
    [InlineData(false, false, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(true, true, true)]
    public async Task The_writer_between_an_abandoned_unit_and_its_retry_leaves_no_source_copy_for_the_retry(bool scripts, bool noOrigin, bool delete)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "writer-after-abandon";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));
        var written = delete ? RedisValue.Null : (RedisValue)"v2";

        // The unit publishes a copy of v1 and is abandoned before its compare-delete, so the source still holds v1.
        (await Witness(kit, dst: EndAfterPublish(kit)).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Abandoned);
        var write = await Writer(kit).WriteAsync(kit.Group, logical, noOrigin ? NoOriginCache : OriginBacked, state, written, MoveScripts.NoExpiry, Ct);
        var retry = await Witness(kit).PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        write.Should().Be(InstanceWriteResult.Applied);
        retry.Should().Be(InstancePromotionOutcome.SourceAbsent);
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be(written);
        (await kit.RawDst.KeyExistsAsync(Records(kit, RecordSide.Dst, logical).Effect.Marker)).Should().BeFalse();
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be(written);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_publish_that_captured_the_fence_before_a_write_is_refused(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "writer-before-publish";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1");
        var results = new List<InstanceWriteResult>();

        // The whole write runs right before the publish is sent: its BUMP replaced the fence the unit captured.
        var cut = AtCall(kit.RawDst, PublishCall, before: async () =>
            results.Add(await Writer(kit).WriteAsync(kit.Group, logical, OriginBacked, state, "v2", MoveScripts.NoExpiry, Ct)));

        var outcome = await Witness(kit, dst: cut).PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        results.Should().Equal(InstanceWriteResult.Applied);
        outcome.Should().Be(InstancePromotionOutcome.FenceMoved);
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v2");
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v2");
    }
}
