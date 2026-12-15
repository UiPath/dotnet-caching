using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public sealed partial class InstancePromotionTests
{
    private const string HashPublishStep = "local staging = KEYS[7]";
    private static readonly RedisValue BinaryValue = new byte[] { 0x00, 0xff, 0x0a, 0x80 };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_hash_moves_as_its_raw_field_bytes_with_a_deadline_no_later_than_the_source(bool reverse)
    {
        await using var kit = await OpenAsync(scripts: true, reverse);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:moved";
        var (source, target) = reverse ? (RecordSide.Dst, RecordSide.Src) : (RecordSide.Src, RecordSide.Dst);
        var (sourceDb, targetDb) = (Raw(kit, source), Raw(kit, target));
        var (from, to) = (Records(kit, source, logical), Records(kit, target, logical));
        HashEntry[] fields = [new("f", "v1"), new("bin", BinaryValue), new("__meta", "{\"m\":1}")];
        await sourceDb.HashSetAsync(from.Effect.Data, fields);
        // Half the fence life, so a copy that kept the staging hash's life would outlive the source.
        await sourceDb.KeyExpireAsync(from.Effect.Data, TimeSpan.FromMinutes(30));
        if (reverse)
        {
            // The reverse publish overwrites: a stale copy on the old server loses every field the moving copy lacks.
            await targetDb.HashSetAsync(to.Effect.Data, [new HashEntry("stale", "x")]);
        }

        var outcome = await Witness(kit).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit), Ct);

        outcome.Should().Be(InstancePromotionOutcome.Moved);
        (await targetDb.HashGetAllAsync(to.Effect.Data)).Should().BeEquivalentTo(fields);
        ((byte[]?)await targetDb.HashGetAsync(to.Effect.Data, "bin")).Should().Equal((byte[])BinaryValue!);
        var life = await targetDb.KeyTimeToLiveAsync(to.Effect.Data);
        life.Should().NotBeNull().And.BeLessThanOrEqualTo(TimeSpan.FromMinutes(30)).And.BeGreaterThan(TimeSpan.FromMinutes(29));
        (await sourceDb.KeyExistsAsync(from.Effect.Data)).Should().BeFalse();
        (await targetDb.SetLengthAsync(to.Effect.Tokens)).Should().Be(1);
        (await sourceDb.SetLengthAsync(from.Effect.Tokens)).Should().Be(1);
        (await StagingKeysAsync(kit, target, logical)).Should().BeEmpty();
    }

    [Fact]
    public async Task A_hash_with_no_expiry_moves_with_no_expiry()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:persistent";
        await kit.RawSrc.HashSetAsync(L(kit, logical), "f", "v");

        (await Witness(kit).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Moved);

        (await kit.RawDst.KeyTimeToLiveAsync(N(kit, logical))).Should().BeNull("the staging hash's life ends with the rename");
        (await kit.RawDst.HashGetAsync(N(kit, logical), "f")).Should().Be((RedisValue)"v");
    }

    [Fact]
    public async Task A_write_that_replaces_the_target_fence_after_the_snapshot_refuses_the_hash_publish_and_leaves_no_staging()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:raced";
        await kit.RawSrc.HashSetAsync(L(kit, logical), "f", "v1");
        var fence = Records(kit, RecordSide.Dst, logical).Effect.Fence;
        var src = AfterFirstCall(kit.RawSrc, () => kit.RawDst.StringSetAsync(fence, "writer-bump"));

        var outcome = await Witness(kit, src: src).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit), Ct);

        outcome.Should().Be(InstancePromotionOutcome.FenceMoved);
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
        (await kit.RawSrc.HashGetAsync(L(kit, logical), "f")).Should().Be((RedisValue)"v1");
        (await StagingKeysAsync(kit, RecordSide.Dst, logical)).Should().BeEmpty("a refused publish deletes its staging hash");
    }

    [Theory]
    [InlineData("field_delete")]
    [InlineData("field_write")]
    [InlineData("expired")]
    public async Task A_source_hash_that_changed_after_the_publish_is_not_deleted(string change)
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:changed";
        await kit.RawSrc.HashSetAsync(L(kit, logical), [new HashEntry("f", "v1"), new HashEntry("g", "v2")]);
        await kit.RawSrc.KeyExpireAsync(L(kit, logical), TimeSpan.FromHours(1));
        Func<Task> act = change switch
        {
            "field_delete" => () => kit.RawSrc.HashDeleteAsync(L(kit, logical), "g"),
            "field_write" => () => kit.RawSrc.HashSetAsync(L(kit, logical), "g", "v3"),
            _ => () => kit.RawSrc.KeyDeleteAsync(L(kit, logical)),
        };
        var dst = At(kit.RawDst, HashPublishStep, after: act);

        var outcome = await Witness(kit, dst: dst).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit), Ct);

        // The token set of the source did not change, so only the digest tells the compare that the fields did.
        outcome.Should().Be(InstancePromotionOutcome.SourceChanged);
        (await kit.RawDst.HashGetAllAsync(N(kit, logical))).Should().BeEquivalentTo([new HashEntry("f", "v1"), new HashEntry("g", "v2")]);
        (await kit.RawDst.KeyTimeToLiveAsync(N(kit, logical))).Should().BeLessThanOrEqualTo(TimeSpan.FromHours(1));
        if (change != "expired")
        {
            (await kit.RawSrc.KeyExistsAsync(L(kit, logical))).Should().BeTrue("the compare keeps a source copy that no longer holds the snapshot");
        }
    }

    [Fact]
    public async Task The_hash_digest_ignores_field_order_and_tells_field_and_value_bytes_apart()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var (one, two, three) = (kit.LibraryPrefix + "hash:d1", kit.LibraryPrefix + "hash:d2", kit.LibraryPrefix + "hash:d3");
        var (left, right) = (kit.LibraryPrefix + "hash:d4", kit.LibraryPrefix + "hash:d5");
        await kit.RawSrc.HashSetAsync(L(kit, one), [new HashEntry("a", "1"), new HashEntry("b", "2")]);
        await kit.RawSrc.HashSetAsync(L(kit, two), [new HashEntry("b", "2"), new HashEntry("a", "1")]);
        await kit.RawSrc.HashSetAsync(L(kit, three), [new HashEntry("a", "1b2")]);
        await kit.RawSrc.HashSetAsync(L(kit, left), [new HashEntry("ab", "c")]);
        await kit.RawSrc.HashSetAsync(L(kit, right), [new HashEntry("a", "bc")]);
        var scripts = kit.SrcCapabilities.MoveScriptsOn(kit.RawSrc, "src");

        async Task<RedisValue> DigestAsync(string logical) =>
            (await scripts.InstanceHashSnapshotAsync(Witness(kit).Keys(kit.Group, logical, RecordSide.Src), state.Id, 10))!.Value.Snapshot.Value;

        (await DigestAsync(one)).Should().Be(await DigestAsync(two));
        (await DigestAsync(one)).Should().NotBe(await DigestAsync(three));
        (await DigestAsync(left)).Should().NotBe(await DigestAsync(right), "the same bytes split at another field and value boundary are other content");
    }

    [Fact]
    public async Task A_hash_over_the_field_limit_stays_on_its_side()
    {
        await using var kit = await OpenAsync(scripts: true);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:wide";
        await kit.RawSrc.HashSetAsync(L(kit, logical), [new HashEntry("a", "1"), new HashEntry("b", "2"), new HashEntry("c", "3")]);

        var outcome = await Witness(kit).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit) with { MaxHashFields = 2 }, Ct);

        outcome.Should().Be(InstancePromotionOutcome.HashTooLarge);
        (await kit.RawSrc.HashLengthAsync(L(kit, logical))).Should().Be(3);
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
        (await StagingKeysAsync(kit, RecordSide.Dst, logical)).Should().BeEmpty();
    }

    [Fact]
    public async Task A_hash_with_a_field_ttl_stays_on_its_side()
    {
        await using var kit = await OpenAsync(scripts: true);
        var version = kit.RawSrc.Multiplexer.GetServer(kit.RawSrc.Multiplexer.GetEndPoints()[0]).Version;
        Assert.SkipUnless(version >= new Version(7, 4), "Field TTL needs Redis 7.4 on the source.");
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:fieldttl";
        await kit.RawSrc.HashSetAsync(L(kit, logical), [new HashEntry("kept", "1"), new HashEntry("timed", "2")]);
        await kit.RawSrc.ExecuteAsync("HPEXPIRE", L(kit, logical), 600_000, "FIELDS", 1, "timed");

        var outcome = await Witness(kit).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit), Ct);

        outcome.Should().Be(InstancePromotionOutcome.HashFieldTtl);
        (await kit.RawSrc.HashLengthAsync(L(kit, logical))).Should().Be(2);
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse("a copy would keep the field past its own expiry");
    }

    [Fact]
    public async Task A_hash_moves_and_is_swept_only_through_scripts()
    {
        await using var kit = await OpenAsync(scripts: false);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hash:unscripted";
        await kit.RawSrc.HashSetAsync(L(kit, logical), "f", "v");

        (await Witness(kit).PromoteAsync(kit.Group, logical, KeyMoveKind.Hash, state, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Refused);
        var done = state with { State = KeyMoveStates.Done };
        (await Witness(kit).SweepAsync(kit.Group, logical, KeyMoveKind.Hash, done, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.Refused);

        (await kit.RawSrc.HashGetAsync(L(kit, logical), "f")).Should().Be((RedisValue)"v");
        (await kit.RawDst.KeyExistsAsync(N(kit, logical))).Should().BeFalse();
    }

    [Fact]
    public async Task The_done_sweep_deletes_a_source_hash_and_keeps_one_whose_fields_changed()
    {
        // The close to done is gated by approvals the kit does not run, so the stage is set directly on the state and on both control records.
        await using var kit = await OpenAsync(scripts: true);
        foreach (var (database, key) in new[] { (kit.RawDst, kit.StateKey), (kit.RawSrc, kit.SrcRecord), (kit.RawDst, kit.DstRecord) })
        {
            await database.HashSetAsync(key, StateFields.State, KeyMoveStates.Done);
        }

        var done = (await kit.ReadStateAsync())!;
        var (swept, raced) = (kit.LibraryPrefix + "hash:residue", kit.LibraryPrefix + "hash:raced");
        await kit.RawSrc.HashSetAsync(L(kit, swept), "f", "old");
        await kit.RawSrc.HashSetAsync(L(kit, raced), "f", "old");
        var src = At(kit.RawSrc, SnapshotStep, after: () => kit.RawSrc.HashSetAsync(L(kit, raced), "g", "new"));

        (await Witness(kit).SweepAsync(kit.Group, swept, KeyMoveKind.Hash, done, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.SourceRetired);
        (await Witness(kit, src: src).SweepAsync(kit.Group, raced, KeyMoveKind.Hash, done, Options(kit), Ct)).Should().Be(InstancePromotionOutcome.SourceChanged);

        (await kit.RawSrc.KeyExistsAsync(L(kit, swept))).Should().BeFalse();
        (await kit.RawSrc.HashLengthAsync(L(kit, raced))).Should().Be(2);
    }

    [Theory]
    [InlineData("orders:{orders}:c1:hash:k", "")]
    [InlineData("orders:{orders}:c1:hash:k", "app:")]
    [InlineData("orders:c1:hash:k", "")]
    [InlineData("orders:c1:hash:k", "app:")]
    public void The_staging_hash_of_either_side_shares_the_data_key_slot_on_a_cluster(string dataKey, string connectorPrefix)
    {
        var names = new MoveKeyNames(connectorPrefix, "orders:", cluster: true);
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var staging = (string)names.InstanceStaging(side, dataKey, MoveScripts.NewNonce())!;
            HashSlot.Of(connectorPrefix + staging).Should().Be(HashSlot.Of(connectorPrefix + dataKey), "the publish renames the staging hash over the data key, which a cluster allows only within one slot");
        }
    }

    // The staging hashes of one data key on one side, found by the name the staging builder gives any nonce.
    private static async Task<RedisKey[]> StagingKeysAsync(TwoServerKit kit, RecordSide side, string logical)
    {
        var sample = (string)kit.Placement.Names(side).InstanceStaging(side, logical, new string('0', 32))!;
        var pattern = sample[..^32] + "*";
        var multiplexer = Raw(kit, side).Multiplexer;
        var server = multiplexer.GetServer(multiplexer.GetEndPoints()[0]);
        var keys = new List<RedisKey>();
        await foreach (var key in server.KeysAsync(pattern: pattern))
        {
            keys.Add(key);
        }

        return [.. keys];
    }
}
