using UiPath.Caching.Broadcast;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public sealed class InstanceListeningTests
{
    private readonly InstanceListening _listening = new();
    private readonly List<string> _evicted = [];
    private int _cleared;

    [Fact]
    public void Before_its_first_acknowledgement_a_node_takes_both_sides()
    {
        _listening.Takes(RecordSide.Src).Should().BeTrue();
        _listening.Takes(RecordSide.Dst).Should().BeTrue();
    }

    [Fact]
    public void The_first_acknowledgement_takes_the_side_of_the_state_and_clears_the_tier()
    {
        _listening.Register(() => _cleared++);

        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Preparing, 3)).Should().BeTrue();

        _listening.Takes(RecordSide.Src).Should().BeTrue();
        _listening.Takes(RecordSide.Dst).Should().BeFalse();
        _cleared.Should().Be(1);
    }

    [Fact]
    public void A_switch_clears_every_registered_cache_once_and_a_repeat_clears_nothing()
    {
        var other = 0;
        _listening.Register(() => _cleared++);
        _listening.Register(() => other++);
        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Preparing, 3));

        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Copying, 4));
        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Copied, 5));

        _listening.Takes(RecordSide.Dst).Should().BeTrue();
        _listening.Takes(RecordSide.Src).Should().BeFalse();
        (_cleared, other).Should().Be((2, 2));
    }

    [Fact]
    public void A_reverse_takes_the_source_again_with_a_clear()
    {
        _listening.Register(() => _cleared++);
        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Copying, 3));

        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Preparing, 4, direction: MoverPasses.Reverse));

        _listening.Takes(RecordSide.Src).Should().BeTrue();
        _cleared.Should().Be(2);
    }

    [Fact]
    public void The_side_moves_before_the_tier_is_cleared()
    {
        var seen = new List<(bool Src, bool Dst)>();
        _listening.Register(() => seen.Add((_listening.Takes(RecordSide.Src), _listening.Takes(RecordSide.Dst))));
        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Preparing, 3));

        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Copying, 4));

        seen.Should().Equal((true, false), (false, true));
    }

    [Fact]
    public void A_removed_cache_is_not_cleared()
    {
        _listening.Register(() => _cleared++).Dispose();

        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Copying, 3));

        _cleared.Should().Be(0);
    }

    [Fact]
    public void An_event_counts_only_from_the_side_the_node_listens_on_and_a_gap_always_clears()
    {
        var peers = new PeerObserver(new Uri("urn:self"), _evicted.Add, () => _cleared++);
        var source = new ListeningObserver(RecordSide.Src, _listening, peers);
        var destination = new ListeningObserver(RecordSide.Dst, _listening, peers);

        source.OnNext(Removed("a"));
        destination.OnNext(Removed("b"));
        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Copying, 3));
        source.OnNext(Removed("c"));
        destination.OnNext(Removed("d"));
        source.OnEventsMissed(MissedEventsReason.Lost);
        destination.OnError(new InvalidOperationException("gone"));
        source.OnCompleted();

        _evicted.Should().Equal("a", "b", "d");
        _cleared.Should().Be(3);
    }

    private static CacheEvent Removed(string key) => new()
    {
        Id = Guid.NewGuid().ToString("N"),
        Source = new Uri("urn:peer"),
        Type = KnownEventTypes.CacheRemoved,
        Data = new CacheEventData(CacheKey.Verbatim(key)),
    };
}
