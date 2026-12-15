using AwesomeAssertions.Execution;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Compaction of a key's tokens and peer witnesses by the writer, so a hot key keeps taking writes during a move.
public sealed partial class InstancePromotionTests
{
    // More writes than the token cap, so a key whose evidence is never compacted ends Busy before the last one.
    private const int HotKeyWrites = MoveScripts.WitnessTokenLimit + 100;
    private const string DigestCount = "n";

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_hot_key_takes_more_writes_than_the_token_cap_and_its_evidence_stays_small(bool scripts, bool noOrigin)
    {
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "hot-key";
        var writer = Writer(kit);

        for (var write = 0; write < HotKeyWrites; write++)
        {
            var result = await writer.WriteAsync(kit.Group, logical, noOrigin ? NoOriginCache : OriginBacked, state, $"v{write}", MoveScripts.NoExpiry, Ct);
            result.Should().Be(InstanceWriteResult.Applied, "write {0} of a hot key", write);
        }

        using var scope = new AssertionScope();
        foreach (var side in new[] { RecordSide.Src, RecordSide.Dst })
        {
            var records = Records(kit, side, logical);
            (await Raw(kit, side).SetLengthAsync(records.Effect.Tokens)).Should().BeLessThan(2 * MoveScripts.CompactAt);
            (await Raw(kit, side).SetLengthAsync(records.PeerWitnesses)).Should().BeLessThan(2 * MoveScripts.CompactAt);
        }

        await ShouldMirrorAsync(kit, logical);
        (await Witness(kit).ReadAsync(kit.Group, logical, state, Ct)).Should().Be((RedisValue)$"v{HotKeyWrites - 1}");
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_failover_that_undoes_a_compacting_write_reads_a_miss_and_never_the_older_copy(bool scripts, bool sourceFails)
    {
        var failed = sourceFails ? RecordSide.Src : RecordSide.Dst;
        await using var kit = await OpenAsync(scripts);
        var state = (await kit.ReadStateAsync())!;
        var logical = kit.LibraryPrefix + "compacted-then-failover";
        var writer = Writer(kit);
        var older = (RedisValue)$"v{MoveScripts.CompactAt - 1}";

        // Each write proves one token per side, so the next write finds the proven set due and compacts it.
        for (var write = 0; write < MoveScripts.CompactAt; write++)
        {
            (await writer.WriteAsync(kit.Group, logical, OriginBacked, state, $"v{write}", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        }

        var beforeCompaction = await ImageAsync(kit, failed, logical);
        (await writer.WriteAsync(kit.Group, logical, OriginBacked, state, "compacting", MoveScripts.NoExpiry, Ct)).Should().Be(InstanceWriteResult.Applied);
        (await Raw(kit, failed).SetLengthAsync(Records(kit, failed, logical).Effect.Tokens)).Should().BeLessThan(MoveScripts.CompactAt);
        await beforeCompaction();

        var read = await Witness(kit).ReadAsync(kit.Group, logical, state, Ct);
        read.Should().Match<RedisValue>(value => value.IsNull || value == "compacting");
        read.Should().NotBe(older);
    }

    // After compaction each side's tokens are exactly the peer's witnesses of them, and the digests still describe the sets.
    private static async Task ShouldMirrorAsync(TwoServerKit kit, string logical)
    {
        var (src, dst) = (Records(kit, RecordSide.Src, logical), Records(kit, RecordSide.Dst, logical));
        (await kit.RawSrc.SetMembersAsync(src.Effect.Tokens)).Should().BeEquivalentTo(await kit.RawDst.SetMembersAsync(dst.PeerWitnesses));
        (await kit.RawDst.SetMembersAsync(dst.Effect.Tokens)).Should().BeEquivalentTo(await kit.RawSrc.SetMembersAsync(src.PeerWitnesses));
        foreach (var (db, set, digest) in new[] { (kit.RawSrc, src.Effect.Tokens, src.TokenDigest), (kit.RawDst, dst.PeerWitnesses, dst.PeerDigest), (kit.RawDst, dst.Effect.Tokens, dst.TokenDigest), (kit.RawSrc, src.PeerWitnesses, src.PeerDigest) })
        {
            var count = await db.HashGetAsync(digest, DigestCount);
            if (!count.IsNull)
            {
                ((long)count).Should().Be(await db.SetLengthAsync(set), "the digest of {0} counts its members", set);
            }
        }
    }
}
