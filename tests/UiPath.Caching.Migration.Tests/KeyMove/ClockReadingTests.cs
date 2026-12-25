using AwesomeAssertions.Execution;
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

        var reading = ClockReading.Measure(Sent, Sent + roundTrip, roundTrip, roundTrip, Sent + TimeSpan.FromMilliseconds(100));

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

        var reading = ClockReading.Measure(Sent, Sent + roundTrip + TimeSpan.FromMilliseconds(stepMilliseconds), roundTrip, roundTrip, Sent);

        reading.Should().BeNull();
    }

    [Fact]
    public void A_local_clock_that_moved_between_the_inner_and_outer_spans_gives_a_reading()
    {
        var (inner, outer) = (TimeSpan.FromMilliseconds(200), TimeSpan.FromMilliseconds(300));

        var reading = ClockReading.Measure(Sent, Sent + TimeSpan.FromMilliseconds(250), inner, outer, Sent + (outer / 2));

        reading.Should().Be(new ClockReading(TimeSpan.FromMilliseconds(50), outer / 2));
    }

    [Theory]
    [InlineData(3_600_000)]
    [InlineData(-3_600_000)]
    public void A_local_clock_that_moved_far_outside_both_spans_gives_no_reading(int stepMilliseconds)
    {
        var (inner, outer) = (TimeSpan.FromMilliseconds(200), TimeSpan.FromMilliseconds(300));

        var reading = ClockReading.Measure(Sent, Sent + inner + TimeSpan.FromMilliseconds(stepMilliseconds), inner, outer, Sent);

        reading.Should().BeNull();
    }

    [Theory]
    [InlineData(460, true)]
    [InlineData(461, false)]
    [InlineData(40, true)]
    [InlineData(39, false)]
    public void A_local_clock_is_refused_only_past_half_the_outer_span_and_the_resolution_outside_both_spans(int wallMilliseconds, bool reads)
    {
        var (inner, outer) = (TimeSpan.FromMilliseconds(200), TimeSpan.FromMilliseconds(300));

        var reading = ClockReading.Measure(Sent, Sent + TimeSpan.FromMilliseconds(wallMilliseconds), inner, outer, Sent);

        reading.HasValue.Should().Be(reads);
    }

    [Fact]
    public void A_backward_step_hidden_by_a_pause_after_the_reply_stays_inside_the_interval()
    {
        // The server is 1900 ms ahead; the thread pauses 400 ms after the reply and the node clock steps back 200 ms in that pause.
        var (inner, outer) = (TimeSpan.FromMilliseconds(2), TimeSpan.FromMilliseconds(402));
        var server = Sent + TimeSpan.FromMilliseconds(1 + 1900);
        var offsetAfterStep = TimeSpan.FromMilliseconds(2100);

        var reading = ClockReading.Measure(Sent, Sent + TimeSpan.FromMilliseconds(202), inner, outer, server)!.Value;

        using (new AssertionScope())
        {
            (reading.Offset - reading.Uncertainty).Should().BeLessThanOrEqualTo(offsetAfterStep);
            (reading.Offset + reading.Uncertainty).Should().BeGreaterThanOrEqualTo(offsetAfterStep);
            reading.Exceeds(Bound).Should().BeTrue();
        }
    }

    [Fact]
    public void A_step_within_the_uncertainty_widens_it_so_a_skew_hidden_by_the_step_still_exceeds_the_bound()
    {
        var roundTrip = TimeSpan.FromMilliseconds(400);
        var server = Sent + TimeSpan.FromMilliseconds(200) + TimeSpan.FromMilliseconds(1700);

        var reading = ClockReading.Measure(Sent, Sent + TimeSpan.FromMilliseconds(200), roundTrip, roundTrip, server);

        reading!.Value.Uncertainty.Should().Be(TimeSpan.FromMilliseconds(400));
        reading.Value.Exceeds(Bound).Should().BeTrue();
    }

    [Fact]
    public void A_step_within_the_uncertainty_still_gives_a_reading()
    {
        var roundTrip = TimeSpan.FromMilliseconds(200);

        ClockReading.Measure(Sent, Sent + roundTrip + TimeSpan.FromMilliseconds(100), roundTrip, roundTrip, Sent).Should().NotBeNull();
        ClockReading.Measure(Sent, Sent + roundTrip - TimeSpan.FromMilliseconds(100), roundTrip, roundTrip, Sent).Should().NotBeNull();
    }
}
