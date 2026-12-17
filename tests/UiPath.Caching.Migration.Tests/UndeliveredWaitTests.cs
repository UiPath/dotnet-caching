using StackExchange.Redis;

namespace UiPath.Caching.Migration.Tests;

public sealed class UndeliveredWaitTests
{
    private static readonly TimeSpan Window = TimeSpan.FromSeconds(120);

    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);

    [Fact]
    public void A_group_with_nothing_left_to_read_may_read_however_long_it_has_been_idle()
    {
        var wait = new UndeliveredWait(_clock, Window);

        wait.MayRead("s", "urn:quiet", "1700000000000-3", "1700000000000-3").Should().BeTrue();
        _clock.Advance(TimeSpan.FromHours(6));

        wait.MayRead("s", "urn:quiet", "1700000000000-3", "1700000000000-3").Should().BeTrue("before Redis 7.2 a node that reads a quiet stream looks as idle as one that is gone");
    }

    [Fact]
    public void A_group_that_leaves_an_entry_unread_for_the_window_no_longer_reads()
    {
        var wait = new UndeliveredWait(_clock, Window);

        wait.MayRead("s", "urn:gone", "1700000000000-3", "1700000000500-0").Should().BeTrue("the entry may have been added a moment ago");
        _clock.Advance(Window - TimeSpan.FromSeconds(1));
        wait.MayRead("s", "urn:gone", "1700000000000-3", "1700000000900-0").Should().BeTrue();
        _clock.Advance(TimeSpan.FromSeconds(1));

        wait.MayRead("s", "urn:gone", "1700000000000-3", "1700000000900-0").Should().BeFalse("a node that reads would have been given the entry long ago");
    }

    [Fact]
    public void Streams_whose_keys_are_not_text_are_told_apart_by_their_bytes()
    {
        // Read as text, both keys are the same replacement character.
        RedisKey one = new byte[] { 0xFF };
        RedisKey other = new byte[] { 0xFE };
        var wait = new UndeliveredWait(_clock, Window);
        wait.MayRead(one, "urn:gone", "5-0", "9-0");
        _clock.Advance(Window);

        wait.Keep(other, []);

        wait.MayRead(one, "urn:gone", "5-0", "9-0").Should().BeFalse("the other stream losing its groups says nothing of this one");
    }

    [Fact]
    public void A_delivery_or_catching_up_starts_the_wait_again()
    {
        var wait = new UndeliveredWait(_clock, Window);
        wait.MayRead("s", "urn:slow", "5-0", "9-0");
        _clock.Advance(Window);

        wait.MayRead("s", "urn:slow", "7-0", "9-0").Should().BeTrue("the group was given an entry since");
        _clock.Advance(Window - TimeSpan.FromSeconds(1));
        wait.MayRead("s", "urn:slow", "7-0", "9-0").Should().BeTrue();

        wait.MayRead("s", "urn:slow", "9-0", "9-0").Should().BeTrue();
        _clock.Advance(Window);
        wait.MayRead("s", "urn:slow", "9-0", "12-0").Should().BeTrue("the wait began when the group fell behind again");
    }

    [Theory]
    [InlineData(null, "9-0")]
    [InlineData("5-0", null)]
    [InlineData("not-an-id", "9-0")]
    [InlineData("5-0", "")]
    public void A_group_whose_position_cannot_be_compared_may_read(string? delivered, string? generated)
    {
        var wait = new UndeliveredWait(_clock, Window);
        wait.MayRead("s", "urn:odd", delivered, generated);
        _clock.Advance(Window);

        wait.MayRead("s", "urn:odd", delivered, generated).Should().BeTrue();
    }

    [Fact]
    public void The_wait_is_kept_per_stream_and_group_and_forgotten_with_the_group()
    {
        var wait = new UndeliveredWait(_clock, Window);
        wait.MayRead("s1", "urn:a", "5-0", "9-0");
        wait.MayRead("s2", "urn:a", "5-0", "9-0");
        _clock.Advance(Window);
        wait.MayRead("s1", "urn:b", "5-0", "9-0").Should().BeTrue("another group's wait is not this one's");

        wait.Keep("s1", ["urn:b"]);

        wait.MayRead("s1", "urn:a", "5-0", "9-0").Should().BeTrue("a group that was deleted and made again starts over");
        wait.MayRead("s2", "urn:a", "5-0", "9-0").Should().BeFalse();
    }
}
