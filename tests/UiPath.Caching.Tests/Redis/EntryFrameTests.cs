using System.Buffers.Binary;
using System.Text;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Redis;

public class EntryFrameTests
{
    private static readonly DateTimeOffset Expiration = DateTimeOffset.FromUnixTimeMilliseconds(1_725_001_002_003);
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(60);
    private static ReadOnlySpan<byte> Inner => """{"value":123}"""u8;

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    [InlineData(6)]
    [InlineData(7)]
    public void Each_flag_combination_round_trips(byte flags)
    {
        var window = (flags & 1) == 0 ? TimeSpan.Zero : Window;
        var lastModified = (flags & 2) == 0 ? (DateTimeOffset?)null : Expiration.AddDays(-1);
        var etag = (flags & 4) == 0 ? null : "\"café\"";
        var bytes = EntryFrame.Write(Inner, Expiration, window, EntryValidators.From(etag, lastModified));

        bytes.AsSpan(0, 3).ToArray().Should().Equal(0x0E, 1, flags);
        var frame = Read(bytes);
        frame.HasWindow.Should().Be(window > TimeSpan.Zero);
        frame.Window.Should().Be(window);
        if (frame.HasWindow)
        {
            frame.Expiration.Should().Be(Expiration);
        }

        frame.LastModified.Should().Be(lastModified);
        frame.ETag.Should().Be(etag);
        frame.Inner.ToArray().Should().Equal(Inner.ToArray());
    }

    [Fact]
    public void An_empty_inner_value_round_trips()
    {
        var bytes = EntryFrame.Write(
            [],
            DateTimeOffset.UnixEpoch,
            TimeSpan.FromSeconds(1),
            EntryValidators.From("ok", DateTimeOffset.UnixEpoch.AddMilliseconds(1)));

        bytes.Should().Equal(EntryFrameVectors.FullFrame);
        Read(bytes).Inner.IsEmpty.Should().BeTrue();
    }

    [Fact]
    public void The_frame_expiration_sits_at_offset_3()
    {
        var bytes = EntryFrame.Write(Inner, Expiration, Window, null);

        EntryFrame.ExpirationOffset.Should().Be(3);
        EntryFrame.HeadLength.Should().Be(15);
        BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(3, 8)).Should().Be(Expiration.ToUnixTimeMilliseconds());
        BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(11, 4)).Should().Be(60);
    }

    [Fact]
    public void Never_is_long_MaxValue()
    {
        var bytes = EntryFrame.Write(Inner, DateTimeOffset.MaxValue, Window, null);

        BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(3, 8)).Should().Be(long.MaxValue);
        Read(bytes).Expiration.Should().Be(DateTimeOffset.MaxValue);
    }

    [Fact]
    public void A_deadline_frame_round_trips_its_expiration_and_inner_bytes()
    {
        var bytes = EntryFrame.WriteDeadline([1, 2, 3], Expiration, null, 0);

        bytes.Should().HaveCount(14);
        bytes.AsSpan(0, 3).ToArray().Should().Equal(0x0E, 0x01, 0x10);
        EntryFrame.DeadlineHeadLength.Should().Be(11);
        BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(3, 8)).Should().Be(Expiration.ToUnixTimeMilliseconds());
        var frame = Read(bytes);
        frame.HasDeadline.Should().BeTrue();
        frame.HasWindow.Should().BeFalse();
        frame.Window.Should().Be(TimeSpan.Zero);
        frame.Expiration.Should().Be(Expiration);
        frame.Inner.ToArray().Should().Equal(1, 2, 3);
    }

    [Fact]
    public void A_deadline_frame_with_no_ttl_holds_the_never_sentinel()
    {
        var bytes = EntryFrame.WriteDeadline(Inner, DateTimeOffset.MaxValue, null, 0);

        BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(3, 8)).Should().Be(long.MaxValue);
        Read(bytes).Expiration.Should().Be(DateTimeOffset.MaxValue);
    }

    [Fact]
    public void A_deadline_frame_carries_validators()
    {
        var at = DateTimeOffset.UnixEpoch.AddMilliseconds(1);
        var bytes = EntryFrame.WriteDeadline([], at, EntryValidators.From("ok", at), 2);

        bytes.Should().Equal(EntryFrameVectors.DeadlineFrame);
        var frame = Read(bytes);
        frame.HasDeadline.Should().BeTrue();
        frame.Expiration.Should().Be(at);
        frame.LastModified.Should().Be(at);
        frame.ETag.Should().Be("ok");
        frame.Inner.IsEmpty.Should().BeTrue();
    }

    [Theory]
    [InlineData(0x11)]
    [InlineData(0x18)]
    [InlineData(0x19)]
    public void The_deadline_flag_with_a_window_or_precise_flag_is_no_frame(byte flags)
    {
        byte[] bytes = [0x0E, 1, flags, .. new byte[16], 1, 2, 3];
        bytes[11] = 1;

        EntryFrame.TryRead(bytes, out _).Should().BeFalse();
    }

    [Fact]
    public void A_truncated_deadline_frame_is_no_frame() =>
        EntryFrame.TryRead(new byte[] { 0x0E, 1, 0x10, 0, 0, 0, 0, 0, 0, 0 }, out _).Should().BeFalse();

    [Theory]
    [InlineData("0E0110", true)]
    [InlineData("0E0120", false)]
    public void LooksFramed_accepts_the_deadline_flag(string hex, bool expected) =>
        EntryFrame.LooksFramed(Convert.FromHexString(hex)).Should().Be(expected);

    [Theory]
    [InlineData("0E01", false)]
    [InlineData("0E0210", false)]
    [InlineData("0E0101", false)]
    [InlineData("0E0110", true)]
    [InlineData("0E0116", true)]
    public void LooksDeadline_checks_only_the_prefix_and_deadline_bit(string hex, bool expected) =>
        EntryFrame.LooksDeadline(Convert.FromHexString(hex)).Should().Be(expected);

    [Fact]
    public void A_deadline_frame_cannot_wrap_a_reserved_header()
    {
        var act = () => EntryFrame.WriteDeadline([0x0E], Expiration, null, 0);

        act.Should().Throw<ArgumentException>();
    }

    [Theory]
    [MemberData(nameof(EntryFrameVectors.GrammarCases), MemberType = typeof(EntryFrameVectors))]
    public void The_frame_grammar_matches_the_shared_vectors(string name, byte[] bytes, bool expected) =>
        EntryFrame.TryRead(bytes, out _).Should().Be(expected, name);

    [Fact]
    public void An_unknown_version_is_not_a_frame() =>
        EntryFrame.TryRead(EntryFrameVectors.WithByte(1, 2), out _).Should().BeFalse();

    [Fact]
    public void A_reserved_flag_bit_is_not_a_frame() =>
        EntryFrame.TryRead(EntryFrameVectors.WithByte(2, 0x87), out _).Should().BeFalse();

    [Fact]
    public void No_flag_is_not_a_frame() =>
        EntryFrame.TryRead(EntryFrameVectors.WithByte(2, 0), out _).Should().BeFalse();

    [Theory]
    [MemberData(nameof(EntryFrameVectors.TruncatedLengths), MemberType = typeof(EntryFrameVectors))]
    public void A_truncated_frame_is_not_a_frame(int length) =>
        EntryFrame.TryRead(EntryFrameVectors.FullFrame.AsMemory(0, length), out _).Should().BeFalse();

    [Fact]
    public void A_zero_window_is_not_a_frame() =>
        EntryFrame.TryRead(EntryFrameVectors.WithByte(11, 0), out _).Should().BeFalse();

    [Fact]
    public void An_ETag_length_past_the_end_is_not_a_frame() =>
        EntryFrame.TryRead(EntryFrameVectors.WithByte(23, 3), out _).Should().BeFalse();

    [Fact]
    public void A_zero_ETag_length_is_not_a_frame() =>
        EntryFrame.TryRead(EntryFrameVectors.WithByte(23, 0), out _).Should().BeFalse();

    [Theory]
    [InlineData(0x0E)]
    [InlineData(0x0F)]
    public void A_nested_frame_or_tombstone_is_not_a_frame(byte header) =>
        EntryFrame.TryRead(EntryFrameVectors.WithInner(header), out _).Should().BeFalse();

    [Fact]
    public void An_ETag_that_is_not_UTF8_reads_as_null_and_the_frame_still_reads() =>
        Read(EntryFrameVectors.InvalidUtf8).ETag.Should().BeNull();

    [Theory]
    [MemberData(nameof(EntryFrameVectors.JsonText), MemberType = typeof(EntryFrameVectors))]
    public void Json_text_is_never_a_frame(string json) =>
        EntryFrame.TryRead(Encoding.UTF8.GetBytes(json), out _).Should().BeFalse();

    [Theory]
    [InlineData("0E01", false)]
    [InlineData("0E0201", false)]
    [InlineData("0F0101", false)]
    [InlineData("0E0106", false)]
    [InlineData("0E0101", true)]
    [InlineData("0E0181", true)]
    public void LooksWindowed_checks_only_the_prefix_and_window_bit(string hex, bool expected)
    {
        var bytes = Convert.FromHexString(hex);

        EntryFrame.LooksWindowed(bytes).Should().Be(expected);
        EntryFrame.TryRead(bytes, out _).Should().BeFalse();
    }

    [Theory]
    [InlineData(1, 1u)]
    [InlineData(19_000_000, 1u)]
    [InlineData(long.MaxValue, uint.MaxValue)]
    public void The_window_is_stored_as_bounded_whole_seconds(long ticks, uint expectedSeconds)
    {
        var bytes = EntryFrame.Write(Inner, Expiration, TimeSpan.FromTicks(ticks), null);

        BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(11, 4)).Should().Be(expectedSeconds);
        Read(bytes).Window.Should().Be(TimeSpan.FromSeconds(expectedSeconds));
    }

    [Fact]
    public void Needed_is_false_for_a_stored_lifetime_alone() =>
        EntryFrame.Needed(TimeSpan.Zero, EntryValidators.From(null, null, Window)).Should().BeFalse();

    [Theory]
    [InlineData(0)]
    [InlineData(513)]
    public void Needed_is_false_when_the_only_validator_is_an_oversized_or_empty_ETag(int length) =>
        EntryFrame.Needed(TimeSpan.Zero, EntryValidators.From(new string('é', length), null)).Should().BeFalse();

    [Fact]
    public void Needed_is_true_for_a_window_alone() =>
        EntryFrame.Needed(Window, null).Should().BeTrue();

    [Fact]
    public void An_ETag_at_the_UTF8_byte_limit_round_trips()
    {
        var etag = new string('é', 512);
        var validators = EntryValidators.From(etag, null);

        EntryFrame.Needed(TimeSpan.Zero, validators).Should().BeTrue();
        Read(EntryFrame.Write(Inner, Expiration, TimeSpan.Zero, validators)).ETag.Should().Be(etag);
    }

    [Fact]
    public void Write_leaves_out_an_oversized_ETag_and_keeps_the_rest()
    {
        var frame = Read(EntryFrame.Write(Inner, Expiration, Window, EntryValidators.From(new string('é', 513), Expiration)));

        frame.ETag.Should().BeNull();
        frame.LastModified.Should().Be(Expiration);
        frame.Window.Should().Be(Window);
        frame.Inner.ToArray().Should().Equal(Inner.ToArray());
    }

    [Theory]
    [InlineData(0, 65, 5)]
    [InlineData(-10, 55, -5)]
    [InlineData(10, 65, -5)]
    [InlineData(0, 15, -45)]
    public void LogicalExpiration_is_the_earlier_of_the_frame_expiration_and_the_key_deadline_less_the_window(
        int readerSkewSeconds, int ttlSeconds, int expiresInSeconds)
    {
        var writerNow = Expiration.AddSeconds(-5);
        var reader = new ManualTimeProvider(writerNow.AddSeconds(readerSkewSeconds));
        var frame = Read(EntryFrame.Write(Inner, Expiration, Window, null));
        var now = reader.GetUtcNow();

        frame.LogicalExpiration(now.AddSeconds(ttlSeconds)).Should().Be(now.AddSeconds(expiresInSeconds));
    }

    [Fact]
    public void A_finite_frame_on_a_key_with_no_ttl_is_long_expired()
    {
        var frame = Read(EntryFrame.Write(Inner, Expiration, Window, null));

        frame.LogicalExpiration(null).Should().Be(DateTimeOffset.MinValue);
        frame.StaleUntil(null).Should().Be(DateTimeOffset.MinValue);
    }

    [Fact]
    public void A_never_frame_on_a_key_with_no_ttl_is_never_fresh()
    {
        var clock = new ManualTimeProvider(Expiration);
        var frame = Read(EntryFrame.Write(Inner, DateTimeOffset.MaxValue, Window, null));
        frame.LogicalExpiration(clock.GetUtcNow() + Window + Window).Should().BeAfter(clock.GetUtcNow());

        clock.Advance(TimeSpan.FromSeconds(1));

        frame.LogicalExpiration(null).Should().Be(DateTimeOffset.MinValue);
        frame.StaleUntil(null).Should().Be(DateTimeOffset.MinValue);
    }

    [Fact]
    public void A_never_frame_on_a_key_with_a_ttl_expires_with_the_key_less_the_window()
    {
        var frame = Read(EntryFrame.Write(Inner, DateTimeOffset.MaxValue, Window, null));

        frame.LogicalExpiration(Expiration).Should().Be(Expiration - Window);
    }

    [Theory]
    [InlineData(30, 30)]
    [InlineData(90, 60)]
    public void StaleUntil_never_passes_the_key_deadline(int keyLifeSeconds, int staleForSeconds)
    {
        var frame = Read(EntryFrame.Write(Inner, Expiration, Window, null));

        frame.StaleUntil(Expiration.AddSeconds(keyLifeSeconds)).Should().Be(Expiration.AddSeconds(staleForSeconds));
    }

    [Fact]
    public void StaleUntil_does_not_overflow_for_a_never_frame()
    {
        var frame = Read(EntryFrame.Write(Inner, DateTimeOffset.MaxValue, Window, null));

        frame.StaleUntil(DateTimeOffset.MaxValue).Should().Be(DateTimeOffset.MaxValue);
        frame.LogicalExpiration(DateTimeOffset.MinValue).Should().Be(DateTimeOffset.MinValue);
        frame.StaleUntil(DateTimeOffset.MinValue).Should().Be(DateTimeOffset.MinValue);
    }

    private static EntryFrame Read(byte[] bytes)
    {
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue();
        return frame;
    }
}
