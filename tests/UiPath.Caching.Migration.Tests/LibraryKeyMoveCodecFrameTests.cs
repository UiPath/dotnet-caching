using UiPath.Caching.Migration.Tests.KeyMove;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

// The library codec of a key move unframes first, then decodes the inner value as it decodes a plain one.
public sealed class LibraryKeyMoveCodecFrameTests
{
    private static readonly DateTimeOffset Expiration = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);

    [Fact]
    public void A_framed_value_decodes_with_its_expiration_and_window()
    {
        var decoded = FramedItemCache.Codec().Decode(FramedItemCache.Windowed("v1", Expiration, TimeSpan.FromHours(1)));

        decoded.Class.Should().Be(DecodeClass.Ok);
        decoded.Value.Should().Be(new Item("v1"));
        decoded.ExpiresAt.Should().Be(Expiration);
        decoded.StaleWindow.Should().Be(TimeSpan.FromHours(1));
    }

    [Fact]
    public void A_frame_that_never_expires_decodes_with_the_largest_expiration()
    {
        var decoded = FramedItemCache.Codec().Decode(FramedItemCache.Windowed("v1", DateTimeOffset.MaxValue, TimeSpan.FromMinutes(1)));

        decoded.ExpiresAt.Should().Be(DateTimeOffset.MaxValue);
        decoded.StaleWindow.Should().Be(TimeSpan.FromMinutes(1));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_framed_cached_null_decodes_as_Null(bool windowed)
    {
        var bytes = windowed
            ? Redis.EntryFrame.Write([], Expiration, TimeSpan.FromMinutes(1), null)
            : Redis.EntryFrame.Write([], DateTimeOffset.MaxValue, TimeSpan.Zero, EntryValidators.From("v1", null));

        var decoded = FramedItemCache.Codec().Decode(bytes);

        decoded.Class.Should().Be(DecodeClass.Null);
        decoded.Value.Should().BeNull();
        decoded.StaleWindow.Should().Be(windowed ? TimeSpan.FromMinutes(1) : null);
    }

    [Fact]
    public void A_frame_without_a_window_decodes_without_an_expiration()
    {
        var decoded = FramedItemCache.Codec().Decode(FramedItemCache.Validated("v1"));

        decoded.Class.Should().Be(DecodeClass.Ok);
        decoded.Value.Should().Be(new Item("v1"));
        decoded.ExpiresAt.Should().BeNull();
        decoded.StaleWindow.Should().BeNull();
    }

    [Fact]
    public void A_plain_value_decodes_as_before()
    {
        var decoded = FramedItemCache.Codec().Decode("v1"u8.ToArray());

        decoded.Should().Be(Decoded<Item>.Of(new Item("v1")));
    }
}
