using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class StandardTallyTests
{
    [Fact]
    public void A_key_that_the_scan_returns_twice_counts_once()
    {
        var tally = new StandardTally();

        tally.Add("a").Should().BeTrue();
        tally.Add("b").Should().BeTrue();
        tally.Add("a").Should().BeTrue();

        tally.Result(false, false).Owned.Should().Be(2);
    }

    [Theory]
    [InlineData(true, true, true)]
    [InlineData(true, false, true)]
    [InlineData(false, true, true)]
    [InlineData(false, false, false)]
    public void One_observation_without_a_TTL_is_enough_to_count_the_key_as_having_none(bool first, bool second, bool expected)
    {
        var tally = new StandardTally();
        tally.Add("a");
        tally.Observe("a", first);
        tally.Add("a");
        tally.Observe("a", second);

        tally.Result(false, false).NoTtl.Should().Be(expected ? 1 : 0);
    }

    [Fact]
    public void A_full_tally_reads_no_more_TTLs_and_reports_that_its_counts_are_lower_bounds()
    {
        var tally = new StandardTally(2);

        tally.Add("a").Should().BeTrue();
        tally.Add("b").Should().BeTrue();
        tally.Add("c").Should().BeFalse("the tally is full");
        tally.Add("a").Should().BeTrue("a held key is still observed");
        tally.Observe("c", true);

        var result = tally.Result(false, false);
        result.Owned.Should().Be(2, "the keys held, not those past the limit, which a repeated key would inflate");
        result.NoTtl.Should().Be(0);
        result.TrackingExceeded.Should().BeTrue();
    }

    [Fact]
    public void A_tally_filled_to_its_limit_without_a_further_key_is_exact()
    {
        var tally = new StandardTally(2);
        tally.Add("a");
        tally.Add("b");
        tally.Add("b");

        var result = tally.Result(false, false);
        result.Owned.Should().Be(2);
        result.TrackingExceeded.Should().BeFalse();
    }

    [Fact]
    public void A_key_past_the_limit_that_the_scan_returns_twice_does_not_add_to_the_count()
    {
        var tally = new StandardTally(1);
        tally.Add("a");
        tally.Add("b");
        tally.Add("b");
        tally.Add("b");

        tally.Result(false, false).Owned.Should().Be(1);
    }

    [Fact]
    public void The_result_names_the_first_twenty_keys_in_sorted_order_and_carries_the_flags()
    {
        var tally = new StandardTally();
        foreach (var n in Enumerable.Range(0, 30).Reverse())
        {
            tally.Add($"key-{n:D2}");
        }

        var result = tally.Result(blocked: true, stopped: true);

        result.Names.Should().Equal(Enumerable.Range(0, 20).Select(n => $"key-{n:D2}"));
        result.Blocked.Should().BeTrue();
        result.Stopped.Should().BeTrue();
    }
}
