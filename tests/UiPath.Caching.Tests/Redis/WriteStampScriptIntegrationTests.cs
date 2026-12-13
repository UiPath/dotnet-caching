using StackExchange.Redis;

namespace UiPath.Caching.Tests.Redis;

/// <summary>The refresh and key-read scripts parse the frame by hand: a stamped frame must answer as the same frame without the stamp does.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class WriteStampScriptIntegrationTests(RedisContainerFixture fixture) : IDisposable
{
    public static readonly TheoryData<byte> Flags = [0, 1, 2, 3, 4, 5, 6, 7, 0x10, 0x12, 0x14, 0x16];

    private const long Stamp = 1_800_000_000_123;
    private static readonly byte[] Inner = "\"value\""u8.ToArray();
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(60);
    private static readonly TimeSpan Life = TimeSpan.FromMinutes(10);

    // The fixture's origin moves with the real clock, so the two frames of a pair take one reading.
    private readonly DateTimeOffset _origin = fixture.TimeOrigin;
    private ConnectionMultiplexer? _mux;

    private IDatabase Db => (_mux ??= ConnectionMultiplexer.Connect(fixture.ConnectionString)).GetDatabase();

    [Theory]
    [MemberData(nameof(Flags))]
    public async Task The_refresh_script_treats_a_stamped_frame_as_it_treats_the_frame_without_the_stamp(byte flags)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var at = _origin.AddMinutes(20).ToUnixTimeMilliseconds();
        var left = (long)TimeSpan.FromMinutes(20).TotalMilliseconds;
        foreach (var gate in new[] { "1", "0" })
        {
            var plain = await StoreAsync(flags, stamped: false);
            var stamped = await StoreAsync(flags, stamped: true);

            var plainReply = (long)await Db.ScriptEvaluateAsync(FrameScripts.Refresh, [plain], [at, gate, left]);
            var stampedReply = (long)await Db.ScriptEvaluateAsync(FrameScripts.Refresh, [stamped], [at, gate, left]);

            stampedReply.Should().Be(plainReply, $"flags {flags:X2}, gate {gate}");
            var after = await Db.StringGetAsync(stamped);
            var expected = await Db.StringGetAsync(plain);
            if (EntryFrame.TryRead((byte[])after!, out var frame))
            {
                EntryFrame.TryReadWriteStamp((byte[])after!, out var kept).Should().BeTrue();
                kept.Should().Be(Stamp, "a frame the script leaves keeps its stamp");
                if (EntryFrame.TryRead((byte[])expected!, out var plainFrame))
                {
                    frame.Inner.ToArray().Should().Equal(plainFrame.Inner.ToArray());
                    frame.Expiration.Should().Be(plainFrame.Expiration, "a deadline the script rewrites is rewritten in both");
                    frame.Window.Should().Be(plainFrame.Window);
                }
                else
                {
                    frame.Inner.ToArray().Should().Equal((byte[])expected!, "the plain value has no frame to compare");
                }
            }
            else
            {
                ((byte[])after!).Should().Equal((byte[])expected!, "a frame the script unwraps leaves the same inner bytes");
            }
        }
    }

    [Theory]
    [MemberData(nameof(Flags))]
    public async Task The_key_read_script_classifies_a_stamped_frame_as_it_classifies_the_frame_without_the_stamp(byte flags)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var plain = await StoreAsync(flags, stamped: false);
        var stamped = await StoreAsync(flags, stamped: true);

        var plainReply = (RedisResult[])(await Db.ScriptEvaluateAsync(FrameScripts.KeyRead, [plain]))!;
        var stampedReply = (RedisResult[])(await Db.ScriptEvaluateAsync(FrameScripts.KeyRead, [stamped]))!;

        ((long)stampedReply[0]).Should().Be((long)plainReply[0], $"the class of flags {flags:X2}");
        if ((long)plainReply[0] == 2)
        {
            var plainHead = (byte[])plainReply[1]!;
            var stampedHead = (byte[])stampedReply[1]!;
            stampedHead[0].Should().Be(plainHead[0]);
            stampedHead[1].Should().Be(plainHead[1]);
            stampedHead[2].Should().Be((byte)(plainHead[2] | 0x20));
            stampedHead[3..].Should().Equal(plainHead[3..], "the expiration and the window are where they were");
        }
    }

    [Theory]
    [MemberData(nameof(Flags))]
    public async Task A_stamp_whose_first_byte_is_a_frame_header_does_not_change_what_the_scripts_say(byte flags)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var at = _origin.AddMinutes(20).ToUnixTimeMilliseconds();
        var left = (long)TimeSpan.FromMinutes(20).TotalMilliseconds;
        foreach (var headerByte in new[] { 1_800_000_000_014, 1_800_000_000_015 })
        {
            var plain = await StoreAsync(flags, stamped: false);
            var stamped = await StoreAsync(flags, stamped: true, headerByte);

            var plainRead = (RedisResult[])(await Db.ScriptEvaluateAsync(FrameScripts.KeyRead, [plain]))!;
            var stampedRead = (RedisResult[])(await Db.ScriptEvaluateAsync(FrameScripts.KeyRead, [stamped]))!;
            var plainRefresh = (long)await Db.ScriptEvaluateAsync(FrameScripts.Refresh, [plain], [at, "1", left]);
            var stampedRefresh = (long)await Db.ScriptEvaluateAsync(FrameScripts.Refresh, [stamped], [at, "1", left]);

            ((long)stampedRead[0]).Should().Be((long)plainRead[0], $"flags {flags:X2}, stamp {headerByte:X}: the stamp bytes are not the start of a frame");
            stampedRefresh.Should().Be(plainRefresh, $"flags {flags:X2}, stamp {headerByte:X}");
        }
    }

    [Fact]
    public async Task A_stamped_frame_with_a_window_is_a_windowed_frame_to_the_key_read_script()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var key = await StoreAsync(1, stamped: true);

        var reply = (RedisResult[])(await Db.ScriptEvaluateAsync(FrameScripts.KeyRead, [key]))!;

        ((long)reply[0]).Should().Be(2);
    }

    public void Dispose() => _mux?.Dispose();

    private async Task<RedisKey> StoreAsync(byte flags, bool stamped, long stampValue = Stamp)
    {
        var deadline = (flags & 0x10) != 0;
        var window = (flags & 1) == 0 ? TimeSpan.Zero : Window;
        var validators = EntryValidators.From((flags & 4) == 0 ? null : "\"etag\"", (flags & 2) == 0 ? null : _origin.AddDays(-1));
        var etagLength = EntryFrame.MeasureETag(validators?.ETag, out _);
        var expiration = _origin.AddMinutes(5);
        var stamp = stamped ? stampValue : 0;
        byte[] bytes;
        if (flags == 0)
        {
            bytes = stamped ? EntryFrame.Write(Inner, expiration, TimeSpan.Zero, null, 0, stampValue) : Inner;
        }
        else
        {
            bytes = deadline
                ? EntryFrame.WriteDeadline(Inner, expiration, validators, etagLength, stamp)
                : EntryFrame.Write(Inner, expiration, window, validators, etagLength, stamp);
        }

        RedisKey key = $"it-ws-{Guid.NewGuid():N}";
        await Db.StringSetAsync(key, bytes, Life + window);
        return key;
    }
}
