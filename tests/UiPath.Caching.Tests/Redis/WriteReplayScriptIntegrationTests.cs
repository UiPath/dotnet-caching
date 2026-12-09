using StackExchange.Redis;
using UiPath.Caching.Redis;
using UiPath.Caching.Serialization;

namespace UiPath.Caching.Tests.Redis;

/// <summary>The replay script on a real server: a set wins only over an older stamp by more than the guard, a removal over an equal or older one, and what it cannot read loses.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class WriteReplayScriptIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    public static readonly TheoryData<byte> Flags = [0, 1, 2, 3, 4, 5, 6, 7, 0x10, 0x12, 0x14, 0x16];

    private const long Written = 1;
    private const long Lost = 2;
    private const long Same = 3;
    private const long Guard = 2_000;
    private const long Stored = 1_800_000_000_014;
    private const long TwoPow53 = 9_007_199_254_740_992;
    private static readonly byte[] Inner = "\"value\""u8.ToArray();
    private static readonly byte[] Other = "\"other\""u8.ToArray();
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(60);

    private readonly DateTimeOffset _origin = fixture.TimeOrigin;
    private ConnectionMultiplexer? _mux;

    private IDatabase Db => (_mux ??= ConnectionMultiplexer.Connect(fixture.ConnectionString)).GetDatabase();

    [Theory]
    [MemberData(nameof(Flags))]
    public async Task A_set_wins_over_a_stored_frame_only_by_more_than_the_guard_whatever_the_head(byte flags)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var key = await StoreAsync(Frame(flags, Stored));

        (await SetAsync(key, Stored + Guard)).Should().Be(Lost, $"flags {flags:X2}: exactly the guard above is not enough");
        (await SetAsync(key, Stored - 5_000)).Should().Be(Lost);
        (await SetAsync(key, Stored + Guard + 1)).Should().Be(Written);
    }

    [Fact]
    public async Task A_set_over_nothing_writes_with_the_life_it_was_given()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        RedisKey key = $"it-wr-{Guid.NewGuid():N}";

        (await SetAsync(key, Stored)).Should().Be(Written);

        ((byte[])(await Db.StringGetAsync(key))!).Should().Equal(Frame(0, Stored + 1));
        (await Db.KeyTimeToLiveAsync(key)).Should().BeGreaterThan(TimeSpan.FromMinutes(4)).And.BeLessThanOrEqualTo(TimeSpan.FromMinutes(5));
    }

    [Fact]
    public async Task A_set_is_the_same_when_the_stamp_and_inner_bytes_match_or_the_bytes_are_identical()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var key = await StoreAsync(Frame(1, Stored));

        (await SetAsync(key, Stored, bytes: Frame(0, Stored))).Should().Be(Same, "an earlier try landed with a different head and the same stamp and value");
        (await SetAsync(key, Stored, inner: Other, bytes: Frame(0, Stored, Other))).Should().Be(Lost, "the same stamp with another value is not this write");
        (await SetAsync(key, Stored + 10, bytes: Frame(1, Stored))).Should().Be(Same, "identical bytes");
    }

    [Fact]
    public async Task What_the_script_cannot_read_a_stamp_from_loses_to_a_set()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var far = Stored + 3_600_000;
        var unstamped = await StoreAsync(WithoutStamp());
        (await SetAsync(unstamped, far)).Should().Be(Lost, "a frame with no stamp");

        var plain = await StoreAsync(Inner);
        (await SetAsync(plain, far)).Should().Be(Lost, "a value that is no frame");

        RedisKey list = $"it-wr-{Guid.NewGuid():N}";
        await Db.ListRightPushAsync(list, "x");
        (await SetAsync(list, far)).Should().Be(Lost, "a key of another type");
        (await Db.KeyTypeAsync(list)).Should().Be(RedisType.List);

        var random = await StoreAsync(TombstoneValue.Create(30_000, 0x1234_5678));
        (await SetAsync(random, far)).Should().Be(Lost, "a tombstone with a random nonce has no stamp");
    }

    [Fact]
    public async Task A_removal_writes_its_tombstone_over_an_equal_or_older_stamp_and_loses_to_a_newer_one()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var tombstone = TombstoneValue.Create(30_000, Stored + 100, 7);
        var frame = await StoreAsync(Frame(1, Stored));
        var stampedTombstone = await StoreAsync(TombstoneValue.Create(30_000, Stored, 3));

        (await RemoveAsync(frame, Stored - 1, tombstone)).Should().Be(Lost, "the stored write is newer");
        (await RemoveAsync(frame, Stored, tombstone)).Should().Be(Written, "an equal stamp writes");
        TombstoneValue.Is((byte[])(await Db.StringGetAsync(frame))!).Should().BeTrue();
        (await RemoveAsync(stampedTombstone, Stored - 1, tombstone)).Should().Be(Lost, "a newer stamped removal stands");
        (await RemoveAsync(stampedTombstone, Stored + 1, tombstone)).Should().Be(Written);
        (await RemoveAsync(frame, Stored + 100, tombstone)).Should().Be(Same, "the removal of an earlier try is already there");
    }

    [Fact]
    public async Task A_removal_over_nothing_writes_and_over_what_has_no_stamp_loses()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var tombstone = TombstoneValue.Create(30_000, Stored, 7);
        RedisKey none = $"it-wr-{Guid.NewGuid():N}";

        (await RemoveAsync(none, Stored, tombstone)).Should().Be(Written);

        var plain = await StoreAsync(Inner);
        (await RemoveAsync(plain, Stored + 5_000, tombstone)).Should().Be(Lost);
        var random = await StoreAsync(TombstoneValue.Create(30_000, 0x1234_5678));
        (await RemoveAsync(random, Stored + 5_000, tombstone)).Should().Be(Lost);
    }

    [Fact]
    public async Task A_stamp_of_each_leading_byte_is_read_whole()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        foreach (var stamp in new[] { Stored, 1_800_000_000_123, 0x0E0E0E0E0E0EL, 0x7B7B7B7B7B7BL, TwoPow53 - 1 })
        {
            var key = await StoreAsync(Frame(0, stamp));

            (await SetAsync(key, stamp, bytes: Frame(0, stamp))).Should().Be(Same, $"stamp {stamp:X}");
            (await SetAsync(key, stamp, inner: Other, bytes: Frame(0, stamp, Other))).Should().Be(Lost, $"stamp {stamp:X}");
            if (stamp + Guard + 1 < TwoPow53)
            {
                (await SetAsync(key, stamp + Guard + 1)).Should().Be(Written, $"stamp {stamp:X}");
            }
        }
    }

    public void Dispose() => _mux?.Dispose();

    private byte[] Frame(byte flags, long stamp, byte[]? inner = null)
    {
        var deadline = (flags & 0x10) != 0;
        var window = (flags & 1) == 0 ? TimeSpan.Zero : Window;
        var validators = EntryValidators.From((flags & 4) == 0 ? null : "\"etag\"", (flags & 2) == 0 ? null : _origin.AddDays(-1));
        var etagLength = EntryFrame.MeasureETag(validators?.ETag, out _);
        var expiration = _origin.AddMinutes(5);
        if (flags == 0)
        {
            return EntryFrame.Write(inner ?? Inner, expiration, TimeSpan.Zero, null, 0, stamp);
        }

        return deadline
            ? EntryFrame.WriteDeadline(inner ?? Inner, expiration, validators, etagLength, stamp)
            : EntryFrame.Write(inner ?? Inner, expiration, window, validators, etagLength, stamp);
    }

    private byte[] WithoutStamp() => EntryFrame.Write(Inner, _origin.AddMinutes(5), Window, null);

    private async Task<RedisKey> StoreAsync(byte[] bytes)
    {
        RedisKey key = $"it-wr-{Guid.NewGuid():N}";
        await Db.StringSetAsync(key, bytes, TimeSpan.FromMinutes(10));
        return key;
    }

    private async Task<long> SetAsync(RedisKey key, long stamp, byte[]? bytes = null, byte[]? inner = null) =>
        (long)await Db.ScriptEvaluateAsync(RedisCache.ReplayScript, [key], ["S", stamp, Guard, 300_000, bytes ?? Frame(0, stamp + 1), inner ?? Inner]);

    private async Task<long> RemoveAsync(RedisKey key, long stamp, byte[] tombstone) =>
        (long)await Db.ScriptEvaluateAsync(RedisCache.ReplayScript, [key], ["R", stamp, Guard, 30_000, tombstone, RedisValue.EmptyString]);
}
