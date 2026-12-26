using System.Text;
using StackExchange.Redis;
using UiPath.Caching.Migration.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests;

// A framed value moves as a plain value with its logical life: never the key's TTL, which holds the stale window too.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyPromotionFrameTests(RedisFixture fixture)
{
    private static readonly TimeSpan Slack = TimeSpan.FromSeconds(5);
    private static readonly bool[] FrameOptions = [false, true];

    public enum FramePath
    {
        Direct,
        Batch,
        Forward,
        Reverse,
    }

    public static TheoryData<bool, FramePath> EachPath => [.. from flag in FrameOptions from path in Enum.GetValues<FramePath>() select (flag, path)];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_forward_promotion_publishes_the_logical_life_not_the_key_ttl()
    {
        await using var kit = await CreateAsync();
        var now = kit.Clock.GetUtcNow();

        var (read, target) = await ReadAsync(kit, FramePath.Forward, FramedItemCache.Windowed("v1", now.AddMinutes(1), TimeSpan.FromHours(1)), TimeSpan.FromMinutes(61));

        read.Value.Should().Be(new Item("v1"));
        await ShouldHoldPlainAsync(kit, target, "v1", TimeSpan.FromMinutes(1));
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_reverse_promotion_does_the_same()
    {
        await using var kit = await CreateAsync();
        var now = kit.Clock.GetUtcNow();

        var (read, target) = await ReadAsync(kit, FramePath.Reverse, FramedItemCache.Windowed("v1", now.AddMinutes(1), TimeSpan.FromHours(1)), TimeSpan.FromMinutes(61));

        read.Value.Should().Be(new Item("v1"));
        await ShouldHoldPlainAsync(kit, target, "v1", TimeSpan.FromMinutes(1));
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(FramePath.Forward)]
    [InlineData(FramePath.Reverse)]
    public async Task An_expired_frame_is_not_promoted(FramePath path)
    {
        await using var kit = await CreateAsync();
        var now = kit.Clock.GetUtcNow();

        var (read, target) = await ReadAsync(kit, path, FramedItemCache.Windowed("v1", now.AddSeconds(-1), TimeSpan.FromMinutes(10)), TimeSpan.FromMinutes(50));

        read.Kind.Should().Be(ReadOutcome.Absent, "an expired source is a miss");
        read.Value.Should().BeNull();
        (await kit.ExistsAsync(target)).Should().BeFalse();
    }

    [Theory]
    [InlineData(FramePath.Forward)]
    [InlineData(FramePath.Reverse)]
    public async Task A_stamped_frame_moves_without_its_stamp(FramePath path)
    {
        await using var kit = await CreateAsync();
        var now = kit.Clock.GetUtcNow();
        var stamped = EntryFrame.Write(Encoding.UTF8.GetBytes("v1"), now.AddMinutes(1), TimeSpan.FromHours(1), null, 0, 1_800_000_000_123);
        EntryFrame.TryReadWriteStamp(stamped, out _).Should().BeTrue("the source copy carries a stamp");

        var (read, target) = await ReadAsync(kit, path, stamped, TimeSpan.FromMinutes(61));

        read.Value.Should().Be(new Item("v1"));
        var moved = (byte[]?)await kit.Db.StringGetAsync(target);
        EntryFrame.TryReadWriteStamp(moved!, out _).Should().BeFalse("a moved copy is written without a stamp");
        await ShouldHoldPlainAsync(kit, target, "v1", TimeSpan.FromMinutes(1));
    }

    [Fact]
    public async Task A_promoted_value_is_served_until_its_logical_deadline()
    {
        Assert.SkipWhen(fixture.Enabled && !fixture.SupportsAbsoluteExpiry, "PEXPIRETIME needs Redis 7.");
        await using var kit = await CreateAsync();
        var now = kit.Clock.GetUtcNow();

        var (read, target) = await ReadAsync(kit, FramePath.Forward, FramedItemCache.Windowed("v1", now.AddMinutes(1), TimeSpan.FromHours(1)), TimeSpan.FromMinutes(61));

        read.Expiration!.Value.Should().BeCloseTo(now.AddMinutes(1), Slack);
        read.Expiration.Value.Should().BeOnOrBefore(now.AddMinutes(1));
        read.Uncached.Should().BeTrue("a value out of a windowed frame is served for the router to keep no copy of");
        await ShouldHoldPlainAsync(kit, target, "v1", TimeSpan.FromMinutes(1));

        // The target key ends at the moved deadline, so a read after it is a miss.
        var ends = await RedisFixture.ReadExpiryAsync(kit.Db, target, Ct);
        ends!.Value.Earliest.Should().BeCloseTo(read.Expiration.Value.UtcDateTime, Slack);
    }

    [Theory]
    [InlineData(FramePath.Forward)]
    [InlineData(FramePath.Reverse)]
    public async Task A_framed_null_promotes_as_a_cached_null(FramePath path)
    {
        await using var kit = await CreateAsync();
        var now = kit.Clock.GetUtcNow();

        var (read, target) = await ReadAsync(kit, path, EntryFrame.Write([], now.AddMinutes(1), TimeSpan.FromHours(1), null), TimeSpan.FromMinutes(61));

        read.Kind.Should().Be(ReadOutcome.Absent);
        if (path == FramePath.Reverse)
        {
            (await kit.ExistsAsync(target)).Should().BeFalse("a reverse read promotes no cached null, framed or plain");
            return;
        }

        ((byte[]?)await kit.Db.StringGetAsync(target)).Should().BeEmpty("the target caches nulls as the empty value");
        (await kit.Db.KeyTimeToLiveAsync(target))!.Value.Should().BeCloseTo(TimeSpan.FromMinutes(1), Slack);
    }

    // The standard format stores no nulls, so reads go past the framed one. After its fresh life it ends with its key, as every expired frame does.
    [Theory]
    [InlineData(60, false)]
    [InlineData(-1, true)]
    public async Task A_framed_null_that_reads_go_past_never_replaces_the_in_place_value(int freshSeconds, bool expired)
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, noOrigin: true, inPlace: FramedItemCache.Codec(), standard: new LibraryKeyMoveCodec<Item>(new FramedItemCache { CachesNulls = false }, 1024 * 1024));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: "rev");
        await kit.Db.StringSetAsync(kit.L("k"), "beside");
        await kit.Db.StringSetAsync(kit.N("k"), EntryFrame.Write([], kit.Clock.GetUtcNow().AddSeconds(freshSeconds), TimeSpan.FromHours(1), null), TimeSpan.FromHours(1) + TimeSpan.FromSeconds(freshSeconds));

        var moved = await new KeyMover<Item>(kit.Client.Parts).MoveBackAsync("k", kit.Id, AlwaysOwned.Instance, Ct);

        moved.Should().Be(expired ? MoveResult.Skip("expired") : MoveResult.Drain);
        (await kit.GetAsync(kit.L("k"))).Should().Be("beside");
        (await kit.ExistsAsync(kit.N("k"))).Should().Be(expired);
        (await kit.Client.ReadAsync("k", Ct)).Value.Should().Be(new Item("beside"));
    }

    [Fact]
    public async Task A_batch_read_takes_the_logical_life()
    {
        await using var kit = await CreateAsync();
        var now = kit.Clock.GetUtcNow();

        var (read, _) = await ReadAsync(kit, FramePath.Batch, FramedItemCache.Windowed("v1", now.AddMinutes(1), TimeSpan.FromHours(1)), TimeSpan.FromMinutes(61));

        read.Value.Should().Be(new Item("v1"));
        read.Expiration!.Value.Should().BeCloseTo(now.AddMinutes(1), Slack);
    }

    [Theory]
    [InlineData(FramePath.Forward)]
    [InlineData(FramePath.Reverse)]
    public async Task A_plain_value_promotes_with_the_key_ttl_as_before(FramePath path)
    {
        await using var kit = await CreateAsync();

        var (read, target) = await ReadAsync(kit, path, "v1"u8.ToArray(), TimeSpan.FromMinutes(10));

        read.Value.Should().Be(new Item("v1"));
        await ShouldHoldPlainAsync(kit, target, "v1", TimeSpan.FromMinutes(10));
    }

    [Theory]
    [MemberData(nameof(EachPath))]
    public async Task A_persistent_value_promotes_with_no_expiry(bool framed, FramePath path)
    {
        await using var kit = await CreateAsync();
        var stored = framed ? FramedItemCache.Validated("v1") : "v1"u8.ToArray();

        var (read, target) = await ReadAsync(kit, path, stored, null);

        read.Value.Should().Be(new Item("v1"));
        read.Expiration.Should().BeNull();
        (await kit.Db.KeyTimeToLiveAsync(target)).Should().BeNull();
        if (path is FramePath.Forward or FramePath.Reverse)
        {
            ((byte[]?)await kit.Db.StringGetAsync(target)).Should().Equal("v1"u8.ToArray());
        }
    }

    [Theory]
    [MemberData(nameof(EachPath))]
    public async Task A_windowed_frame_on_a_key_without_ttl_is_not_promoted(bool neverExpires, FramePath path)
    {
        await using var kit = await CreateAsync();
        var expiration = neverExpires ? DateTimeOffset.MaxValue : kit.Clock.GetUtcNow().AddHours(1);

        var (read, target) = await ReadAsync(kit, path, FramedItemCache.Windowed("v1", expiration, TimeSpan.FromMinutes(1)), null);

        read.Kind.Should().Be(ReadOutcome.Absent, "a windowed frame on a key with no TTL is never fresh (FR4, P1)");
        if (path is FramePath.Forward or FramePath.Reverse)
        {
            (await kit.ExistsAsync(target)).Should().BeFalse();
        }
    }

    [Theory]
    [InlineData(FramePath.Direct)]
    [InlineData(FramePath.Batch)]
    [InlineData(FramePath.Forward)]
    [InlineData(FramePath.Reverse)]
    public async Task A_frame_that_never_expires_on_a_key_with_a_ttl_moves_with_the_ttl_less_the_window(FramePath path)
    {
        await using var kit = await CreateAsync();
        var now = kit.Clock.GetUtcNow();

        var (read, target) = await ReadAsync(kit, path, FramedItemCache.Windowed("v1", DateTimeOffset.MaxValue, TimeSpan.FromSeconds(60)), TimeSpan.FromSeconds(70));

        read.Value.Should().Be(new Item("v1"));
        read.Expiration!.Value.Should().BeCloseTo(now.AddSeconds(10), Slack);
        read.Expiration.Value.Should().BeOnOrBefore(now.AddSeconds(10));
        if (path is FramePath.Forward or FramePath.Reverse)
        {
            await ShouldHoldPlainAsync(kit, target, "v1", TimeSpan.FromSeconds(10));
        }
    }

    [Fact]
    public async Task An_oversized_expired_frame_with_unreadable_bytes_is_expired_and_its_source_kept()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, options: new KeyMoveOptions { MaxValueBytes = 64 }, inPlace: FramedItemCache.Codec(), standard: FramedItemCache.Codec());
        var now = kit.Clock.GetUtcNow();
        byte[] inner = [FramedItemCache.Junk, .. new byte[100]];

        var (read, target) = await ReadAsync(kit, FramePath.Forward, EntryFrame.Write(inner, now.AddSeconds(-1), TimeSpan.FromMinutes(10), null), TimeSpan.FromMinutes(9));

        read.Kind.Should().Be(ReadOutcome.Absent, "the frame is past its logical expiration");
        (await kit.ExistsAsync(kit.L("k"))).Should().BeTrue("the stale window still holds the source copy, and a read-through never drops an expired frame");
        (await kit.ExistsAsync(target)).Should().BeFalse();
    }

    [Fact]
    public async Task A_dry_run_judges_a_windowed_frame_short_by_its_moved_life()
    {
        await using var kit = await CreateAsync();
        var now = kit.Clock.GetUtcNow();
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        await kit.Db.StringSetAsync(kit.L("k"), FramedItemCache.Windowed("v1", now.AddHours(2), TimeSpan.FromSeconds(3_598)), TimeSpan.FromHours(1));
        var promotion = new KeyPromotion<Item>(kit.Client.Parts, new InPlaceMoveSide<Item>(kit.Plane, kit.Group, kit.L, FramedItemCache.Codec(), null, kit.Clock));

        var probe = await promotion.ProbeAsync("k", new MoverFlavor(TimeSpan.FromSeconds(5), SkipSupersession.Instance), decode: true, Ct);

        probe.Class.Should().Be(DryRunClasses.ShortTtl, "an hour of key TTL less a window of 3,598 s moves 2 s, under the 5 s minimum");
    }

    internal static async Task<(PathRead<Item> Read, string Target)> ReadAsync(KeyMoveKit kit, FramePath path, byte[] stored, TimeSpan? ttl)
    {
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3", direction: path == FramePath.Reverse ? "rev" : "fwd");
        var holder = path == FramePath.Forward ? kit.L("k") : kit.N("k");
        await (ttl is { } life ? kit.Db.StringSetAsync(holder, stored, life) : kit.Db.StringSetAsync(holder, stored));
        var read = path == FramePath.Batch ? (await kit.Client.ReadManyAsync(["k"], Ct))["k"] : await kit.Client.ReadAsync("k", Ct);
        var target = path switch
        {
            FramePath.Forward => kit.N("k"),
            FramePath.Reverse => kit.L("k"),
            _ => holder,
        };
        return (read, target);
    }

    private static async Task ShouldHoldPlainAsync(KeyMoveKit kit, string target, string name, TimeSpan life)
    {
        ((byte[]?)await kit.Db.StringGetAsync(target)).Should().Equal(Encoding.UTF8.GetBytes(name), "the target value is encoded plain");
        var left = await kit.Db.KeyTimeToLiveAsync(target);
        left!.Value.Should().BeCloseTo(life, Slack);
        left.Value.Should().BeLessThanOrEqualTo(life);
    }

    private Task<KeyMoveKit> CreateAsync(Func<IDatabase, IDatabase>? interceptDb = null) =>
        KeyMoveKit.CreateAsync(fixture, inPlace: FramedItemCache.Codec(), standard: FramedItemCache.Codec(), interceptDb: interceptDb);
}
