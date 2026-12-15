using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using InstanceWitness = UiPath.Caching.Migration.KeyMove.InstanceWitness;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstancePromotionTests
{
    private const string SourceStep = "/source";
    private const string TargetStep = "/target";

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_witnessed_delete_on_the_destination_is_never_published_over(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "deleted";
        var dst = Records(kit, RecordSide.Dst, logical);
        var src = Records(kit, RecordSide.Src, logical);
        await kit.RawSrc.StringSetAsync(src.Effect.Data, "old");
        var witness = Witness(kit);
        (await witness.EffectAsync(kit.Group, logical, RecordSide.Dst, Expecting(state, RedisValue.Null), "written", MoveScripts.NoExpiry, "write", Ct))
            .Outcome.Should().Be(CheckedMoveOutcome.Applied);
        (await witness.EffectAsync(kit.Group, logical, RecordSide.Dst, Expecting(state, "written"), RedisValue.Null, MoveScripts.NoExpiry, "delete", Ct))
            .Outcome.Should().Be(CheckedMoveOutcome.Applied);
        (await witness.ReadAsync(kit.Group, logical, state, Ct)).Should().Be(RedisValue.Null);

        var outcome = await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        // The delete stays, and the copy it outranks goes: a destination that later loses its effects can never bring the old value back.
        // The unit records its own token beside the delete and proves it on the source first.
        using var scope = new AssertionScope();
        outcome.Should().Be(InstancePromotionOutcome.SourceRetired);
        (await kit.RawDst.StringGetAsync(dst.Effect.Data)).Should().Be(RedisValue.Null);
        var effects = await kit.RawDst.SetMembersAsync(dst.Effect.Tokens);
        effects.Should().HaveCount(3);
        (await kit.RawSrc.SetMembersAsync(src.PeerWitnesses)).Should().BeEquivalentTo(effects);
        (await kit.RawSrc.StringGetAsync(src.Effect.Data)).Should().Be(RedisValue.Null);
        (await witness.ReadAsync(kit.Group, logical, state, Ct)).Should().Be(RedisValue.Null);
        var retired = await kit.RawSrc.SetMembersAsync(src.Effect.Tokens);
        retired.Should().ContainSingle();
        (await kit.RawDst.SetMembersAsync(dst.PeerWitnesses)).Should().BeEquivalentTo(retired);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_writers_source_delete_witnessed_before_the_publish_stops_it_and_the_write_ends_on_the_target(bool scripts, bool reverse)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "written-before-publish";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var (from, to) = (Records(kit, source, logical).Effect, Records(kit, target, logical).Effect);
        await Raw(kit, source).StringSetAsync(from.Data, "v1");
        var writer = Witness(kit);

        // The writer program's first half runs after VCHK, right before the publish is sent: the source copy is deleted and proven on both primaries.
        var cut = AtCall(Raw(kit, target), PublishCall, before: () => DeleteSourceCopyAsync(kit, writer, state, logical, source, "write"));
        var promoter = target == RecordSide.Src ? Witness(kit, src: cut) : Witness(kit, dst: cut);

        var first = await promoter.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);
        var published = await Raw(kit, target).StringGetAsync(to.Data);

        // The writer then ends on the target, and a second unit finds no source copy.
        await EndOnTargetAsync(kit, writer, state, logical, target, "v2", MoveScripts.NoExpiry, "write");
        var readAfterWrite = await writer.ReadAsync(kit.Group, logical, state, Ct);
        var second = await writer.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        first.Should().Be(InstancePromotionOutcome.SourceChanged);
        published.Should().Be(RedisValue.Null);
        readAfterWrite.Should().Be((RedisValue)"v2");
        second.Should().Be(InstancePromotionOutcome.SourceAbsent);
        (await Raw(kit, target).StringGetAsync(to.Data)).Should().Be((RedisValue)"v2");
        (await Raw(kit, source).KeyExistsAsync(from.Data)).Should().BeFalse();
        (await writer.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v2");
    }

    [Theory]
    [InlineData(true, false, false)]
    [InlineData(false, false, false)]
    [InlineData(true, true, false)]
    [InlineData(false, true, false)]
    [InlineData(true, false, true)]
    [InlineData(false, false, true)]
    [InlineData(true, true, true)]
    [InlineData(false, true, true)]
    public async Task A_writer_between_the_publish_and_the_source_delete_ends_on_the_target_and_a_read_returns_its_effect(bool scripts, bool reverse, bool delete)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "written-after-publish";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var (from, to) = (Records(kit, source, logical).Effect, Records(kit, target, logical).Effect);
        await Raw(kit, source).StringSetAsync(from.Data, "v1");
        var writer = Witness(kit);
        var written = delete ? RedisValue.Null : (RedisValue)"v2";

        // The whole writer program runs once the publish of v1 is proven: it deletes the source copy, then writes or deletes the target under a new fence.
        var cut = AtCall(Raw(kit, target), CheckCall, after: () => WriteProgramAsync(kit, writer, state, logical, source, written, MoveScripts.NoExpiry, "write"));
        var promoter = target == RecordSide.Src ? Witness(kit, src: cut) : Witness(kit, dst: cut);

        var first = await promoter.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);
        var readAfterFirst = await writer.ReadAsync(kit.Group, logical, state, Ct);
        var second = await writer.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        first.Should().Be(delete ? InstancePromotionOutcome.TargetGone : InstancePromotionOutcome.SourceChanged);
        readAfterFirst.Should().Be(written);
        second.Should().Be(InstancePromotionOutcome.SourceAbsent);
        (await Raw(kit, target).StringGetAsync(to.Data)).Should().Be(written);
        (await Raw(kit, source).KeyExistsAsync(from.Data)).Should().BeFalse();
        (await writer.ReadAsync(kit.Group, logical, state, Ct)).Should().Be(written);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_destination_that_holds_another_value_keeps_the_source_copy(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "differs";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v2");
        await kit.RawDst.StringSetAsync(N(kit, logical), "v1");
        var witness = Witness(kit);

        var outcome = await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        // Nothing tells which copy is the newer one, so the unit deletes neither.
        using var scope = new AssertionScope();
        outcome.Should().Be(InstancePromotionOutcome.TargetDiffers);
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v1");
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v2");
        (await kit.RawDst.SetLengthAsync(Records(kit, RecordSide.Dst, logical).Effect.Tokens)).Should().Be(0);
        (await kit.RawSrc.SetLengthAsync(Records(kit, RecordSide.Src, logical).Effect.Tokens)).Should().Be(0);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_destination_that_holds_the_same_value_retires_the_source_copy(bool scripts, bool shorter)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "same";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1");
        if (shorter)
        {
            // A copy that expires while the source would not is only a miss.
            await kit.RawDst.StringSetAsync(N(kit, logical), "v1", TimeSpan.FromHours(1));
        }
        else
        {
            await kit.RawDst.StringSetAsync(N(kit, logical), "v1");
        }

        var witness = Witness(kit);

        (await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Moved);

        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v1");
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
        var recorded = (await kit.RawDst.SetMembersAsync(Records(kit, RecordSide.Dst, logical).Effect.Tokens)).Should().ContainSingle().Which;
        (await kit.RawSrc.SetContainsAsync(Records(kit, RecordSide.Src, logical).PeerWitnesses, recorded)).Should().BeTrue();
        (await witness.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_copy_or_delete_found_on_the_target_is_proven_before_the_source_delete(bool scripts, bool deleted)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "found";
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1");
        var lost = await ImageAsync(kit, RecordSide.Dst, logical);

        // An earlier unit left the equal copy, or a delete, and ended before it proved anything: the source holds no witness of the target.
        if (deleted)
        {
            await kit.RawDst.SetAddAsync(dst.Effect.Tokens, state.Id + "/unproven");
        }
        else
        {
            await kit.RawDst.StringSetAsync(N(kit, logical), "v1");
        }

        var trace = new List<string>();
        var options = Options(kit) with
        {
            ReplicaWait = (side, _, _) =>
            {
                trace.Add("wait:" + side);
                return Task.CompletedTask;
            },
        };
        var reported = new List<RecordSide>();
        var witness = Witness(kit, Trace(kit.RawSrc, "src", trace), report: (_, _, side) => reported.Add(side));

        var outcome = await witness.PromoteAsync(kit.Group, logical, state, options, Ct);

        // The replica wait and the witness of the unit's own token run before the source delete, as after a publish.
        using var scope = new AssertionScope();
        outcome.Should().Be(deleted ? InstancePromotionOutcome.SourceRetired : InstancePromotionOutcome.Moved);
        if (scripts)
        {
            trace.Should().StartWith(["wait:Dst", "src:witness", "src:effect"]);
        }
        else
        {
            trace.Should().StartWith(["wait:Dst", "wait:Src"]);
        }

        var proven = (await kit.RawSrc.SetMembersAsync(Records(kit, RecordSide.Src, logical).PeerWitnesses)).Should().ContainSingle().Which;
        (await kit.RawDst.SetContainsAsync(dst.Effect.Tokens, proven)).Should().BeTrue();

        // A failover of the target to a replica that holds neither: the source's witness now shows the target rolled, so the loss is reported.
        await lost();
        (await witness.ReadAsync(kit.Group, logical, state, Ct)).Should().Be(RedisValue.Null);
        reported.Should().Contain(RecordSide.Dst);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_destination_that_holds_the_same_value_for_longer_keeps_the_source_copy(bool scripts, bool forever)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "outlives";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));
        if (forever)
        {
            await kit.RawDst.StringSetAsync(N(kit, logical), "v1");
        }
        else
        {
            await kit.RawDst.StringSetAsync(N(kit, logical), "v1", TimeSpan.FromHours(2));
        }

        var twin = await ExpiryTwinAsync(kit.RawDst, N(kit, logical));

        var outcome = await Witness(kit).PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        // The copy would outlive the source copy, so the source copy stays and the copy keeps the life it had.
        using var scope = new AssertionScope();
        outcome.Should().Be(InstancePromotionOutcome.TargetDiffers);
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v1");
        (await kit.RawSrc.SetLengthAsync(Records(kit, RecordSide.Src, logical).Effect.Tokens)).Should().Be(0);
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v1");
        if (forever)
        {
            (await kit.RawDst.KeyTimeToLiveAsync(N(kit, logical))).Should().BeNull();
        }
        else
        {
            (await ExpiryGapAsync(kit.RawDst, N(kit, logical), twin)).Should().BeInRange(-PttlReadSlack, PttlReadSlack);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_shorter_life_written_after_a_publish_ends_on_the_destination_and_the_retry_keeps_it(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "shortened";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(2));
        var writer = Witness(kit);

        // A first unit publishes and ends before its delete. A writer then stores another value with a shorter life: it deletes L and ends on N.
        (await Witness(kit, dst: EndAfterPublish(kit)).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Abandoned);
        await WriteProgramAsync(kit, writer, state, logical, RecordSide.Src, "v2", (long)TimeSpan.FromHours(1).TotalMilliseconds, "shorten");
        var readAfterWrite = await writer.ReadAsync(kit.Group, logical, state, Ct);

        var retry = await writer.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        readAfterWrite.Should().Be((RedisValue)"v2");
        retry.Should().Be(InstancePromotionOutcome.SourceAbsent);
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v2");
        (await kit.RawDst.KeyTimeToLiveAsync(N(kit, logical))).Should().BeGreaterThan(TimeSpan.Zero).And.BeLessThanOrEqualTo(TimeSpan.FromHours(1));
        (await writer.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v2");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_published_copy_whose_life_ends_after_a_write_never_lets_the_retry_delete_the_write(bool scripts)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "expired-copy";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));
        var writer = Witness(kit);

        // A first unit publishes v1 with its life and ends before its delete.
        (await Witness(kit, dst: EndAfterPublish(kit)).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Abandoned);
        var publishedLife = await kit.RawDst.KeyTimeToLiveAsync(N(kit, logical));

        // A writer stores v2 without a life. It ends on N, so it replaces the published copy and the life v1 had there.
        await WriteProgramAsync(kit, writer, state, logical, RecordSide.Src, "v2", MoveScripts.NoExpiry, "write");

        // The deadline of v1 then passes. Redis time cannot be stepped, so the test proves N no longer carries any life:
        // that deadline removes nothing, and N never holds tokens without a value that the retry would take for a delete.
        var lifeAtDeadline = await kit.RawDst.KeyTimeToLiveAsync(N(kit, logical));
        var retry = await writer.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        publishedLife.Should().NotBeNull();
        lifeAtDeadline.Should().BeNull();
        retry.Should().Be(InstancePromotionOutcome.SourceAbsent);
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v2");
        (await writer.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v2");
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_unit_that_ended_before_its_delete_is_finished_by_a_retry_whatever_its_capture_to_snapshot_time(bool scripts, bool longer)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "finished";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));

        // The capture of one of the two units is a minute old at its snapshot. When that is the retry, its own deadline is a minute before the copy's expiry,
        // so only the copy record lets it go on: the source expiry the first unit bounded the copy by has not moved, and the copy expires with its record.
        var aged = TimeSpan.FromMinutes(-1);
        var cut = EndAfterPublish(kit, ReadCapture(kit.RawDst, new Readings(), longer ? default : aged));
        (await Witness(kit, dst: cut).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Abandoned);
        var twin = await ExpiryTwinAsync(kit.RawDst, N(kit, logical));
        var next = Witness(kit, dst: ReadCapture(kit.RawDst, new Readings(), longer ? aged : default));

        var outcome = await next.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        outcome.Should().Be(InstancePromotionOutcome.Moved);
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v1");
        (await ExpiryGapAsync(kit.RawDst, N(kit, logical), twin)).Should().BeInRange(-PttlReadSlack, PttlReadSlack);
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
        (await next.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task A_copy_that_outlives_the_source_after_its_unit_ended_keeps_the_source_copy(bool scripts, bool lengthened)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "outlived";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromHours(1));
        (await Witness(kit, dst: EndAfterPublish(kit)).PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Abandoned);

        // Test devices outside the writer rule: the copy's life grows past its record, or the source's life shrinks below the record.
        // Either way the copy would outlive the source copy, so the retry, a minute late at its snapshot, keeps both.
        var (side, key, life) = lengthened ? (kit.RawDst, N(kit, logical), TimeSpan.FromHours(2)) : (kit.RawSrc, L(kit, logical), TimeSpan.FromMinutes(30));
        (await side.KeyExpireAsync(key, life)).Should().BeTrue();
        var next = Witness(kit, dst: ReadCapture(kit.RawDst, new Readings(), TimeSpan.FromMinutes(-1)));

        var outcome = await next.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        outcome.Should().Be(InstancePromotionOutcome.TargetDiffers);
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"v1");
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task An_equal_copy_keeps_the_source_copy_only_when_it_outlives_the_publish_deadline(bool scripts, bool outlives)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "deadline";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "v1", TimeSpan.FromMinutes(60));
        await kit.RawDst.StringSetAsync(N(kit, logical), "v1", TimeSpan.FromMinutes(outlives ? 55 : 45));
        var twin = await ExpiryTwinAsync(kit.RawDst, N(kit, logical));

        // The publish runs ten minutes after the capture, so its deadline is fifty minutes away: less than the life SNAP read, and less than the longer copy has left.
        var witness = Witness(kit, dst: ReadCapture(kit.RawDst, new Readings(), TimeSpan.FromMinutes(-10)));

        var outcome = await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        using var scope = new AssertionScope();
        outcome.Should().Be(outlives ? InstancePromotionOutcome.TargetDiffers : InstancePromotionOutcome.Moved);
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().Be(outlives);
        (await kit.RawDst.StringGetAsync(N(kit, logical))).Should().Be((RedisValue)"v1");
        (await ExpiryGapAsync(kit.RawDst, N(kit, logical), twin)).Should().BeInRange(-PttlReadSlack, PttlReadSlack);
        (await witness.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v1");
    }

    [Theory]
    [InlineData(true, false, "v1")]
    [InlineData(false, false, "v1")]
    [InlineData(true, true, "v1")]
    [InlineData(false, true, "v1")]
    [InlineData(true, false, "v2")]
    [InlineData(false, false, "v2")]
    [InlineData(true, true, "v2")]
    [InlineData(false, true, "v2")]
    public async Task Outside_the_writer_rule_a_raw_source_write_after_the_publish_refuses_the_source_delete(bool scripts, bool reverse, string written)
    {
        await using var kit = await OpenAsync(scripts, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "rewritten";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var from = Records(kit, source, logical).Effect;
        await Raw(kit, source).StringSetAsync(from.Data, "v1");
        var writer = Witness(kit);

        // Not a writer of the contract: a raw effect that ends on the source after the publish is proven, which the writer rule forbids.
        // The delete still refuses it, by its value or, for the same value, by the source tokens alone. Nothing repairs a forward read:
        // it ranks N first and returns the published v1 until the next write, so another value reads stale. A reverse read ranks N, its source, first.
        var cut = AtCall(Raw(kit, target), CheckCall, after: async () =>
            (await writer.EffectAsync(kit.Group, logical, source, Expecting(state, "v1"), written, MoveScripts.NoExpiry, "rewrite", Ct)).Outcome.Should().Be(CheckedMoveOutcome.Applied));
        var promoter = target == RecordSide.Src ? Witness(kit, src: cut) : Witness(kit, dst: cut);

        var outcome = await promoter.PromoteAsync(kit.Group, logical, state, Options(kit), Ct);

        // The contract defines the refused source delete and its outcome, not what a read returns after an effect the rule forbids.
        // The source keeps the written value and the writer's token alone: the delete left no token of its own.
        using var scope = new AssertionScope();
        outcome.Should().Be(InstancePromotionOutcome.SourceChanged);
        (await Raw(kit, source).StringGetAsync(from.Data)).Should().Be((RedisValue)written);
        (await Raw(kit, source).SetMembersAsync(from.Tokens)).Should().Equal((RedisValue)(state.Id + "/rewrite"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_reverse_publish_lands_on_a_side_that_holds_only_effects(bool scripts)
    {
        await using var kit = await OpenAsync(scripts, reverse: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "reverse-deleted";
        var src = Records(kit, RecordSide.Src, logical);
        await kit.RawDst.StringSetAsync(N(kit, logical), "v1");
        var witness = Witness(kit);
        (await witness.EffectAsync(kit.Group, logical, RecordSide.Src, Expecting(state, RedisValue.Null), RedisValue.Null, MoveScripts.NoExpiry, "delete", Ct))
            .Outcome.Should().Be(CheckedMoveOutcome.Applied);

        // In reverse a read ranks the value of N first, so effects without a value on L outrank nothing.
        (await witness.PromoteAsync(kit.Group, logical, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Moved);

        (await kit.RawSrc.StringGetAsync(src.Effect.Data)).Should().Be((RedisValue)"v1");
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
        (await witness.ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)"v1");
    }

    private static CheckedMoveExpectation Expecting(StateRecord state, RedisValue data) => new(state.Id, RedisValue.Null, data, RedisValue.Null);

    // Ends a forward unit after its publish is proven on both primaries and before its source delete, by a connection change of the source.
    private static IDatabase EndAfterPublish(TwoServerKit kit, IDatabase? target = null) => AtCall(target ?? kit.RawDst, CheckCall, after: () =>
    {
        kit.Views.Changes.Observe(RecordSide.Src);
        return Task.CompletedTask;
    });

    // The model's stage 3 writer (WProg in Mv4.tla), in both directions: delete the source copy and prove it, then write or delete the target and replace its fence.
    // A delete passes a null value. Every write and delete ends on the target, which a read ranks first.
    private static async Task WriteProgramAsync(TwoServerKit kit, InstanceWitness writer, StateRecord state, string logical, RecordSide source, RedisValue value, long lifetime, string operation)
    {
        await DeleteSourceCopyAsync(kit, writer, state, logical, source, operation);
        await EndOnTargetAsync(kit, writer, state, logical, source == RecordSide.Src ? RecordSide.Dst : RecordSide.Src, value, lifetime, operation);
    }

    // SDEL of the source copy and its witness on the target.
    private static async Task DeleteSourceCopyAsync(TwoServerKit kit, InstanceWitness writer, StateRecord state, string logical, RecordSide source, string operation) =>
        (await writer.EffectAsync(kit.Group, logical, source, await CurrentAsync(kit, state, source, logical), RedisValue.Null, MoveScripts.NoExpiry, operation + SourceStep, Ct))
            .Outcome.Should().Be(CheckedMoveOutcome.Applied);

    // BUMP of the target and its witness on the source. BUMP replaces the fence and writes in one step: the test replaces the fence and then sends
    // the checked effect, with nothing in between, so a publish that captured the old fence is refused either way.
    private static async Task EndOnTargetAsync(TwoServerKit kit, InstanceWitness writer, StateRecord state, string logical, RecordSide target, RedisValue value, long lifetime, string operation)
    {
        await Raw(kit, target).StringSetAsync(Records(kit, target, logical).Effect.Fence, state.Id + "/" + operation);
        (await writer.EffectAsync(kit.Group, logical, target, await CurrentAsync(kit, state, target, logical), value, lifetime, operation + TargetStep, Ct))
            .Outcome.Should().Be(CheckedMoveOutcome.Applied);
    }

    private static async Task<CheckedMoveExpectation> CurrentAsync(TwoServerKit kit, StateRecord state, RecordSide side, string logical)
    {
        var keys = Records(kit, side, logical).Effect;
        var raw = Raw(kit, side);
        return new CheckedMoveExpectation(state.Id, await raw.StringGetAsync(keys.Fence), await raw.StringGetAsync(keys.Data), await raw.StringGetAsync(keys.Marker));
    }
}
