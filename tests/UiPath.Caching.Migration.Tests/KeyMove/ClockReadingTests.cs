using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class ClockReadingTests
{
    private static readonly DateTimeOffset Sent = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(2);

    [Fact]
    public void The_offset_is_the_server_time_minus_the_middle_of_the_round_trip()
    {
        var reading = ClockReading.Of(Sent, TimeSpan.FromMilliseconds(200), Sent + TimeSpan.FromMilliseconds(100) + TimeSpan.FromSeconds(3));

        reading.Offset.Should().Be(TimeSpan.FromSeconds(3));
        reading.Uncertainty.Should().Be(TimeSpan.FromMilliseconds(100));
        reading.Skew.Should().Be(TimeSpan.FromMilliseconds(3100));
    }

    [Fact]
    public void A_server_behind_the_node_has_a_negative_offset_and_the_same_skew()
    {
        var reading = ClockReading.Of(Sent, TimeSpan.FromMilliseconds(200), Sent + TimeSpan.FromMilliseconds(100) - TimeSpan.FromSeconds(3));

        reading.Offset.Should().Be(TimeSpan.FromSeconds(-3));
        reading.Skew.Should().Be(TimeSpan.FromMilliseconds(3100));
    }

    [Theory]
    [InlineData(1900, 200, false)]
    [InlineData(1900, 202, true)]
    [InlineData(-1900, 200, false)]
    [InlineData(-1900, 202, true)]
    [InlineData(2000, 0, false)]
    [InlineData(-2000, 0, false)]
    [InlineData(2001, 0, true)]
    [InlineData(-2001, 0, true)]
    public void The_skew_exceeds_the_bound_only_when_the_offset_and_its_uncertainty_pass_it(int offsetMilliseconds, int roundTripMilliseconds, bool exceeds)
    {
        var roundTrip = TimeSpan.FromMilliseconds(roundTripMilliseconds);
        var reading = ClockReading.Of(Sent, roundTrip, Sent + (roundTrip / 2) + TimeSpan.FromMilliseconds(offsetMilliseconds));

        reading.Exceeds(Bound).Should().Be(exceeds);
    }

    [Fact]
    public void A_read_over_which_the_local_clock_moved_as_the_round_trip_did_gives_a_reading()
    {
        var roundTrip = TimeSpan.FromMilliseconds(200);

        var reading = ClockReading.Measure(Sent, Sent + roundTrip, roundTrip, Sent + TimeSpan.FromMilliseconds(100));

        reading.Should().Be(new ClockReading(TimeSpan.Zero, TimeSpan.FromMilliseconds(100)));
    }

    [Theory]
    [InlineData(3_600_000)]
    [InlineData(-3_600_000)]
    [InlineData(500)]
    [InlineData(-500)]
    public void A_read_over_which_the_local_clock_stepped_gives_no_reading(int stepMilliseconds)
    {
        var roundTrip = TimeSpan.FromMilliseconds(200);

        var reading = ClockReading.Measure(Sent, Sent + roundTrip + TimeSpan.FromMilliseconds(stepMilliseconds), roundTrip, Sent);

        reading.Should().BeNull();
    }

    [Fact]
    public void A_step_within_the_uncertainty_widens_it_so_a_skew_hidden_by_the_step_still_exceeds_the_bound()
    {
        var roundTrip = TimeSpan.FromMilliseconds(400);
        var server = Sent + TimeSpan.FromMilliseconds(200) + TimeSpan.FromMilliseconds(1700);

        var reading = ClockReading.Measure(Sent, Sent + TimeSpan.FromMilliseconds(600), roundTrip, server);

        reading!.Value.Uncertainty.Should().Be(TimeSpan.FromMilliseconds(400));
        reading.Value.Exceeds(Bound).Should().BeTrue();
    }

    [Fact]
    public void A_step_within_the_uncertainty_still_gives_a_reading()
    {
        var roundTrip = TimeSpan.FromMilliseconds(200);

        ClockReading.Measure(Sent, Sent + roundTrip + TimeSpan.FromMilliseconds(100), roundTrip, Sent).Should().NotBeNull();
        ClockReading.Measure(Sent, Sent + roundTrip - TimeSpan.FromMilliseconds(100), roundTrip, Sent).Should().NotBeNull();
    }
}
