using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstancePromotionTests
{
    private const string TargetHash = "hash";
    private const string TargetString = "string";
    private const string TargetLarger = "larger";

    [Theory]
    [InlineData(InstancePromotionOptions.DefaultMaxHashFields, false)]
    [InlineData(InstancePromotionOptions.DefaultMaxHashFields, true)]
    [InlineData(MoveScripts.HashChunk * 2 + 1, false)]
    [InlineData(MoveScripts.HashChunk * 2 + 1, true)]
    public async Task A_hash_up_to_the_field_limit_moves_whole(int count, bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:whole";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var fields = Fields(count);
        await Raw(kit, source).HashSetAsync(Records(kit, source, logical).Effect.Data, fields);

        var outcome = await Witness(kit).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit), Ct);

        outcome.Should().Be(InstancePromotionOutcome.Moved);
        Sorted(await Raw(kit, target).HashGetAllAsync(Records(kit, target, logical).Effect.Data)).Should().Equal(Sorted(fields));
        (await Raw(kit, source).KeyExistsAsync(Records(kit, source, logical).Effect.Data)).Should().BeFalse();
    }

    [Fact]
    public async Task A_hash_one_field_over_the_default_limit_stays_on_its_side()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:over";
        await kit.RawSrc.HashSetAsync(L(kit, logical), Fields(InstancePromotionOptions.DefaultMaxHashFields + 1));

        var outcome = await Witness(kit).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit), Ct);

        outcome.Should().Be(InstancePromotionOutcome.HashTooLarge);
        (await kit.RawSrc.HashLengthAsync(L(kit, logical))).Should().Be(InstancePromotionOptions.DefaultMaxHashFields + 1);
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
    }

    [Fact]
    public async Task A_field_ttl_on_the_last_field_a_large_hash_returns_keeps_it_on_its_side()
    {
        await using var kit = await OpenAsync(scripts: true);
        var version = kit.RawSrc.Multiplexer.GetServer(kit.RawSrc.Multiplexer.GetEndPoints()[0]).Version;
        Assert.SkipUnless(version >= new Version(7, 4), "Field TTL needs Redis 7.4 on the source.");
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:lastttl";
        await kit.RawSrc.HashSetAsync(L(kit, logical), Fields(2000));
        var last = (await kit.RawSrc.HashGetAllAsync(L(kit, logical)))[^1].Name;
        await kit.RawSrc.ExecuteAsync("HPEXPIRE", L(kit, logical), 600_000, "FIELDS", 1, last);

        var outcome = await Witness(kit).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit), Ct);

        outcome.Should().Be(InstancePromotionOutcome.HashFieldTtl);
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
    }

    [Fact]
    public async Task An_equal_target_hash_lets_the_source_go()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:equal";
        var fields = Fields(3);
        await kit.RawSrc.HashSetAsync(L(kit, logical), fields);
        await kit.RawDst.HashSetAsync(N(kit, logical), [.. fields.Reverse()]);

        var outcome = await Witness(kit).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit), Ct);

        outcome.Should().Be(InstancePromotionOutcome.Moved);
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeFalse();
        (await kit.RawDst.HashGetAllAsync(N(kit, logical))).Should().BeEquivalentTo(fields);
    }

    [Theory]
    [InlineData(TargetHash)]
    [InlineData(TargetString)]
    [InlineData(TargetLarger)]
    public async Task A_differing_target_keeps_both_copies(string held)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:differs";
        var fields = Fields(3);
        await kit.RawSrc.HashSetAsync(L(kit, logical), fields);
        Task write = held switch
        {
            TargetHash => kit.RawDst.HashSetAsync(N(kit, logical), [new HashEntry("other", "1")]),
            TargetString => kit.RawDst.StringSetAsync(N(kit, logical), "other"),
            _ => kit.RawDst.HashSetAsync(N(kit, logical), [.. fields, new HashEntry("extra", "1")]),
        };
        await write;

        var outcome = await Witness(kit).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit), Ct);

        outcome.Should().Be(InstancePromotionOutcome.TargetDiffers);
        (await kit.RawSrc.HashGetAllAsync(L(kit, logical))).Should().BeEquivalentTo(fields);
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeTrue();
        (await StagingKeysAsync(kit, RecordSide.Dst, logical)).Should().BeEmpty();
    }

    [Fact]
    public async Task A_string_under_a_hash_unit_is_refused_and_kept()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:string";
        await kit.RawSrc.StringSetAsync(L(kit, logical), "s");

        var outcome = await Witness(kit).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit), Ct);

        outcome.Should().Be(InstancePromotionOutcome.Refused);
        (await kit.RawSrc.StringGetAsync(L(kit, logical))).Should().Be((RedisValue)"s");
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
    }

    [Fact]
    public async Task A_staging_hash_lost_before_the_publish_refuses_it()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:lost";
        await kit.RawSrc.HashSetAsync(L(kit, logical), Fields(3));
        var dst = At(kit.RawDst, HashPublishStep, before: async () => await kit.RawDst.KeyDeleteAsync(await StagingKeysAsync(kit, RecordSide.Dst, logical)));

        var outcome = await Witness(kit, dst: dst).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit), Ct);

        outcome.Should().Be(InstancePromotionOutcome.Refused);
        (await kit.RawSrc.HashLengthAsync(L(kit, logical))).Should().Be(3);
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_hash_marker_cleans_the_source_copy_unless_a_field_write_races_it(bool raced)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:marked";
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawSrc.HashSetAsync(L(kit, logical), "f", "old");
        await kit.RawDst.HashSetAsync(dst.Effect.Data, "f", "written");
        await kit.RawDst.StringSetAsync(dst.Effect.Marker, "m1");
        var src = AfterFirstCall(kit.RawSrc, () => raced ? kit.RawSrc.HashSetAsync(L(kit, logical), "g", "new") : Task.CompletedTask);

        var outcome = await Witness(kit, src: src).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit), Ct);

        outcome.Should().Be(raced ? InstancePromotionOutcome.Refused : InstancePromotionOutcome.MarkerCleaned);
        (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().Be(raced);
        (await kit.RawDst.KeyExistsAsync(dst.Effect.Marker)).Should().Be(raced);
        (await kit.RawDst.HashGetAsync(dst.Effect.Data, "f")).Should().Be((RedisValue)"written");
    }

    [Fact]
    public async Task The_done_sweep_keeps_a_source_hash_over_the_field_limit_that_a_same_count_write_changed()
    {
        await using var kit = await OpenAsync(scripts: true);
        foreach (var (database, key) in new[] { (kit.RawDst, kit.StateKey), (kit.RawSrc, kit.SrcRecord), (kit.RawDst, kit.DstRecord) })
        {
            await database.HashSetAsync(key, StateFields.State, KeyMoveStates.Done);
        }

        var done = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:over-swept";
        await kit.RawSrc.HashSetAsync(L(kit, logical), [new HashEntry("f", "old"), new HashEntry("g", "old")]);
        var src = At(kit.RawSrc, SnapshotStep, after: () => kit.RawSrc.HashSetAsync(L(kit, logical), "f", "new"));

        var outcome = await Witness(kit, src: src).SweepAsync(kit.Group, logical, KeyMoveKind.Hash, done, Options(kit) with { MaxHashFields = 1 }, Ct);

        outcome.Should().Be(InstancePromotionOutcome.SourceChanged);
        (await kit.RawSrc.HashGetAsync(L(kit, logical), "f")).Should().Be((RedisValue)"new");
    }

    [Fact]
    public async Task A_hash_marker_over_the_field_limit_keeps_a_source_copy_that_a_same_count_write_changed()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:over-marked";
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawSrc.HashSetAsync(L(kit, logical), [new HashEntry("f", "old"), new HashEntry("g", "old")]);
        await kit.RawDst.HashSetAsync(dst.Effect.Data, "f", "written");
        await kit.RawDst.StringSetAsync(dst.Effect.Marker, "m1");
        var src = AfterFirstCall(kit.RawSrc, () => kit.RawSrc.HashSetAsync(L(kit, logical), "f", "new"));

        var outcome = await Witness(kit, src: src).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit) with { MaxHashFields = 1 }, Ct);

        outcome.Should().Be(InstancePromotionOutcome.Refused);
        (await kit.RawSrc.HashGetAsync(L(kit, logical), "f")).Should().Be((RedisValue)"new");
        (await kit.RawDst.StringGetAsync(dst.Effect.Marker)).Should().Be((RedisValue)"m1");
    }

    [Fact]
    public async Task A_hash_marker_on_sides_without_scripts_is_refused_and_both_copies_stay()
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:unscripted-marker";
        var dst = Records(kit, RecordSide.Dst, logical);
        await kit.RawSrc.HashSetAsync(L(kit, logical), "f", "old");
        await kit.RawDst.HashSetAsync(dst.Effect.Data, "f", "written");
        await kit.RawDst.StringSetAsync(dst.Effect.Marker, "m1");

        var outcome = await Witness(kit).CleanMarkerAsync(kit.Group, logical, state, "m1", InstancePromotionOptions.DefaultMaxHashFields, null, Ct);

        outcome.Should().Be(InstancePromotionOutcome.Refused);
        (await kit.RawSrc.HashGetAsync(L(kit, logical), "f")).Should().Be((RedisValue)"old");
        (await kit.RawDst.StringGetAsync(dst.Effect.Marker)).Should().Be((RedisValue)"m1");
    }

    // A hash's fields in byte order of their names, compared as one ordered list instead of a loose-order match.
    private static string[] Sorted(HashEntry[] entries) =>
        [.. entries.Select(static entry => $"{entry.Name}={entry.Value}").Order(StringComparer.Ordinal)];

    // Fields whose names share a long prefix, as the cache's field names do.
    private static HashEntry[] Fields(int count) =>
        [.. Enumerable.Range(0, count).Select(static i => new HashEntry($"shared-field-name-prefix-{i:D6}", $"value-{i}"))];
}
