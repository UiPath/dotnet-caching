using StackExchange.Redis;

namespace UiPath.Caching.Tests.Broadcast;

public class StreamIdsTests
{
    [Fact]
    public void Entries_reads_the_ids_and_fields_of_an_XREADGROUP_reply()
    {
        var reply = RedisResult.Create(
        [
            RedisResult.Create(
            [
                RedisResult.Create((RedisValue)"stream"),
                RedisResult.Create(
                [
                    RedisResult.Create([RedisResult.Create((RedisValue)"1-0"), RedisResult.Create(["f", "a"])]),
                    RedisResult.Create([RedisResult.Create((RedisValue)"2-0"), RedisResult.Create(["f", "b", "g", "c"])]),
                ]),
            ]),
        ]);

        var entries = StreamIds.Entries(reply);

        entries.Select(e => (string?)e.Id).Should().Equal("1-0", "2-0");
        entries[0]["f"].Should().Be((RedisValue)"a");
        entries[1]["g"].Should().Be((RedisValue)"c");
    }

    [Fact]
    public void Entries_of_a_nil_reply_are_none() =>
        StreamIds.Entries(RedisResult.Create(RedisValue.Null)).Should().BeEmpty();

    [Theory]
    [InlineData("3-0", "0-0", 6L, 3L, true)]
    [InlineData("3-0", "0-0", 4L, 2L, false)]
    [InlineData("1-0", "0-0", 6L, 3L, false)]
    [InlineData("3-0", "0-0", 2L, null, true)]
    [InlineData("1-0", "0-0", 6L, null, false)]
    [InlineData("3-0", "2-5", 4L, null, true)]
    [InlineData("3-0", null, 4L, 2L, true)]
    [InlineData("1-0", null, 4L, 2L, false)]
    public void Gap_reads_the_XINFO_replies(string firstEntry, string? maxDeleted, long entriesAdded, long? entriesRead, bool removed)
    {
        ReadCount? known = null;

        (Gap(Stream(2, "9-0", entriesAdded, firstEntry, maxDeleted), Groups("2-0", entriesRead), ref known) is not null)
            .Should().Be(removed);
    }

    /// <summary>The group at 5-0 with 5 entries read, on a stream whose newest entry is 7-0: with the oldest entry past the group, exactly those 5 must be gone.</summary>
    [Theory]
    [InlineData("every entry read trimmed", 2, "6-0", "0-0", 7, false)]
    [InlineData("an approximate trim that left two entries read", 4, "4-0", "0-0", 7, false)]
    [InlineData("an entry before the position deleted, the others read trimmed", 2, "6-0", "3-0", 7, false)]
    [InlineData("an entry before the position deleted, nothing trimmed", 6, "1-0", "3-0", 7, false)]
    [InlineData("the entry at the position deleted, the others read trimmed", 2, "6-0", "5-0", 7, false)]
    [InlineData("every entry read deleted", 2, "6-0", "5-0", 7, false)]
    [InlineData("an unread entry trimmed", 1, "7-0", "0-0", 7, true)]
    [InlineData("an unread entry deleted, every entry read trimmed", 1, "7-0", "6-0", 7, true)]
    [InlineData("an unread entry deleted, nothing trimmed", 6, "1-0", "6-0", 7, true)]
    [InlineData("a new stream, nothing removed", 2, "6-0", "0-0", 2, true)]
    [InlineData("a new stream, fewer removed than were read", 2, "6-0", "0-0", 6, true)]
    [InlineData("a new stream, more removed than were read", 2, "6-0", "0-0", 8, true)]
    [InlineData("accepted: a new stream, as many removed as were read", 2, "6-0", "0-0", 7, false)]
    [InlineData("accepted: a new stream, its ids not past the last one read", 3, "5-0", "0-0", 3, false)]
    public void Gap_past_the_oldest_entry_is_any_number_removed_other_than_the_number_read(string change, long length, string firstEntry, string maxDeleted, long entriesAdded, bool lost)
    {
        var stream = StreamIds.Parse(Stream(length, "7-0", entriesAdded, firstEntry, maxDeleted));
        ReadCount? none = null;
        ReadCount? kept = new ReadCount("5-0", 5);

        (StreamIds.Gap(stream, "5-0", 5, ref none) is not null).Should().Be(lost, "{0}, the count from the server", change);
        (StreamIds.Gap(stream, "5-0", null, ref kept) is not null).Should().Be(lost, "{0}, the count of a group made at the head or of the last read", change);
    }

    [Fact]
    public void Gap_with_a_group_position_asked_after_the_stream_and_a_read_between_them_is_none()
    {
        ReadCount? known = new ReadCount("5-0", 5);

        // Sent apart: the stream as it was with 6-0 its oldest entry, the group as it is once 6-0 was read.
        Gap(Stream(2, "7-0", 7, "6-0", "0-0"), Groups("6-0", 6), ref known).Should().BeNull();
        // The reverse: 8-0 was added after the stream was asked.
        Gap(Stream(2, "7-0", 7, "6-0", "0-0"), Groups("8-0", 8), ref known).Should().BeNull();
    }

    [Theory]
    [InlineData(null, "0-0", 1L, 100L, false)]
    [InlineData(null, "0-0", 1L, null, false)]
    [InlineData(null, "0-0", 99L, 100L, false)]
    [InlineData(null, "0-0", 100L, 100L, true)]
    [InlineData(null, "0-0", 101L, 100L, true)]
    [InlineData(null, "3-0", 1L, 100L, true)]
    [InlineData("0-0", "0-0", 1L, 100L, true)]
    [InlineData("4-0", "0-0", 1L, 100L, true)]
    public void Gap_of_a_group_that_never_delivered_is_only_a_trim_when_the_stream_can_have_trimmed(string? maxDeleted, string lastDelivered, long length, long? maxLength, bool removed)
    {
        ReadCount? known = null;

        // Redis 6: no max-deleted-entry-id, and the first entry is past a group that never read.
        var stream = StreamIds.Parse(Stream(length, "9-0", 0, "5-0", maxDeleted));

        (StreamIds.Gap(stream, lastDelivered, null, ref known, maxLength) is not null).Should().Be(removed);
    }

    [Fact]
    public void Gap_of_a_group_that_never_delivered_is_a_loss_when_the_first_entry_is_not_the_first_of_its_millisecond()
    {
        ReadCount? known = null;

        StreamIds.Gap(StreamIds.Parse(Stream(2, "9-0", 0, "5-0", null)), "0-0", null, ref known, 100).Should().BeNull();
        StreamIds.Gap(StreamIds.Parse(Stream(2, "9-0", 0, "5-1", null)), "0-0", null, ref known, 100).Should().NotBeNull("5-0 was removed");
    }

    [Fact]
    public void A_count_Redis_cannot_tell_is_every_entry_added_at_the_newest_entry_and_kept_until_the_group_reads_on()
    {
        ReadCount? known = null;

        // A group created at $ on a stream whose history was trimmed away.
        Gap(Stream(0, "9-0", 6, null, "0-0"), Groups("9-0", null), ref known).Should().BeNull();
        known.Should().Be(new ReadCount("9-0", 6));
        Gap(Stream(1, "10-0", 7, "10-0", "0-0"), Groups("9-0", null), ref known).Should().BeNull("the one entry added since is still there");
        Gap(Stream(2, "14-0", 12, "13-0", "0-0"), Groups("9-0", null), ref known).Should().NotBeNull("three of the five added since were trimmed");
    }

    [Fact]
    public void A_count_Redis_cannot_tell_after_the_group_read_on_is_taken_as_a_trim()
    {
        ReadCount? known = new ReadCount("2-0", 1);

        Gap(Stream(2, "9-0", 10, "7-0", "0-0"), Groups("5-0", null), ref known).Should().NotBeNull();
        known.Should().BeNull();
    }

    [Fact]
    public void Group_is_null_when_the_group_is_not_in_the_reply() =>
        StreamIds.Group(Groups("2-0", 1), "missing").Should().BeNull();

    /// <summary>The gap between the two raw replies, the way the writer's check with XINFO GROUPS reads them.</summary>
    private static StreamGap? Gap(RedisResult stream, RedisResult groups, ref ReadCount? known)
    {
        var group = StreamIds.Group(groups, "node");
        group.Should().NotBeNull();
        return StreamIds.Gap(StreamIds.Parse(stream), group!.Value.LastDelivered, group.Value.EntriesRead, ref known);
    }

    private static RedisResult Stream(long length, string lastGenerated, long entriesAdded, string? firstEntry, string? maxDeleted)
    {
        var fields = new List<RedisResult>
        {
            RedisResult.Create((RedisValue)"length"), RedisResult.Create((RedisValue)length),
            RedisResult.Create((RedisValue)"last-generated-id"), RedisResult.Create((RedisValue)lastGenerated),
            RedisResult.Create((RedisValue)"entries-added"), RedisResult.Create((RedisValue)entriesAdded),
        };
        if (firstEntry is not null)
        {
            fields.Add(RedisResult.Create((RedisValue)"first-entry"));
            fields.Add(RedisResult.Create([RedisResult.Create((RedisValue)firstEntry)]));
        }

        if (maxDeleted is not null)
        {
            fields.Add(RedisResult.Create((RedisValue)"max-deleted-entry-id"));
            fields.Add(RedisResult.Create((RedisValue)maxDeleted));
        }

        return RedisResult.Create([.. fields]);
    }

    private static RedisResult Groups(string lastDelivered, long? entriesRead) => RedisResult.Create(
    [
        RedisResult.Create(["name", "other", "last-delivered-id", "0-0"]),
        RedisResult.Create(["name", "node", "last-delivered-id", lastDelivered, "entries-read", entriesRead is { } read ? read : RedisValue.Null]),
    ]);
}
