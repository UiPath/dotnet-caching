using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public class InstanceStreamsTests
{
    private const string First = "first";
    private const string Second = "second";

    private static readonly string[] FirstKeys = ["p:st:a"];
    private static readonly string[] SecondKeys = ["p:st:b"];

    [Fact]
    public void A_failed_start_with_no_read_keeps_every_hold()
    {
        var streams = Streams(out var reads);
        reads[First] = 4;
        reads[Second] = 4;

        streams.Rearm();
        streams.Disarm();

        Held(streams, First).Should().BeTrue();
        Held(streams, Second).Should().BeTrue();
    }

    [Fact]
    public void A_state_read_no_newer_than_the_baseline_of_the_start_confirms_nothing_even_after_the_start_is_given_up()
    {
        var streams = Streams(out var reads);
        reads[First] = 4;

        streams.Rearm();

        // The node's reads have not moved past the baseline: what it knows may be an earlier attempt's, or only part of the evidence.
        streams.Acknowledge(First, InstanceStates.Acted(KeyMoveStates.Done, 9) with { Reads = 4 }).Should().BeFalse();
        streams.Disarm();

        Held(streams, First).Should().BeTrue();
    }

    [Fact]
    public void A_group_a_fresh_read_confirmed_absent_stays_released_when_the_start_is_given_up()
    {
        var streams = Streams(out var reads);
        reads[First] = 4;
        reads[Second] = 4;

        streams.Rearm();
        streams.Release(First, 5);
        streams.Disarm();

        Held(streams, First).Should().BeFalse();
        Held(streams, Second).Should().BeTrue("no read of its state came in");
    }

    [Fact]
    public void A_shutdown_releases_the_groups_a_fresh_read_confirmed_and_keeps_the_rest()
    {
        var streams = Streams(out var reads);
        reads[First] = 4;
        reads[Second] = 4;

        streams.Rearm();
        streams.Acknowledge(First, InstanceStates.Acted(KeyMoveStates.Done, 9) with { Reads = 5 }).Should().BeTrue();
        streams.Acknowledge(Second, InstanceStates.Acted(KeyMoveStates.Preparing, 3) with { Reads = 5 }).Should().BeTrue();
        streams.Disarm();

        Held(streams, First).Should().BeFalse();
        Held(streams, Second).Should().BeTrue("its move is active");
    }

    [Fact]
    public void An_update_after_the_node_is_stopped_is_refused_until_the_next_start()
    {
        var streams = Streams(out var reads);
        reads[First] = 4;

        streams.Rearm();
        streams.Disarm();

        streams.Acknowledge(First, InstanceStates.Acted(KeyMoveStates.Done, 9) with { Reads = 9 }).Should().BeFalse();
        streams.Release(First, 9);
        Held(streams, First).Should().BeTrue("a late update changes nothing");

        streams.Rearm();
        streams.Acknowledge(First, InstanceStates.Acted(KeyMoveStates.Done, 9) with { Reads = 9 }).Should().BeTrue();
        Held(streams, First).Should().BeFalse();
    }

    private static bool Held(InstanceStreams streams, string group) => streams.KeysOf(group).All(streams.Hold.HoldsStream);

    private static InstanceStreams Streams(out Dictionary<string, long> reads)
    {
        var counts = new Dictionary<string, long>(StringComparer.Ordinal);
        reads = counts;
        return new InstanceStreams(
            new Dictionary<string, InstanceStreams.Streams>(StringComparer.Ordinal)
            {
                [First] = new(FirstKeys, [], ["a"]),
                [Second] = new(SecondKeys, [], ["b"]),
            },
            "p:st:")
        {
            ReadsOf = group => counts.GetValueOrDefault(group),
        };
    }
}
