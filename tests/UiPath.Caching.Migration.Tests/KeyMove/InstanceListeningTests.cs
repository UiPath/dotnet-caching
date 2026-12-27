using UiPath.Caching.Migration.KeyMove;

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
    public void Leaving_a_side_clears_every_registered_cache_once_and_taking_one_more_or_a_repeat_clears_nothing()
    {
        var other = 0;
        _listening.Register(() => _cleared++);
        _listening.Register(() => other++);
        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Preparing, 3));

        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Copying, 4));
        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Copied, 5));
        (_cleared, other).Should().Be((1, 1));

        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Done, 6));

        _listening.Takes(RecordSide.Dst).Should().BeTrue();
        _listening.Takes(RecordSide.Src).Should().BeFalse();
        (_cleared, other).Should().Be((2, 2));
    }

    // A node in forward copying or copied takes both instances, so one that falls behind there and misses a turn back still hears the way back at
    // copied, which publishes on the source alone.
    [Theory]
    [InlineData(KeyMoveStates.Copying)]
    [InlineData(KeyMoveStates.Copied)]
    public void A_node_in_forward_copying_or_copied_takes_both_instances(string state)
    {
        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Preparing, 3));

        _listening.BeforeAck(InstanceStates.Acted(state, 4));

        _listening.Takes(RecordSide.Src).Should().BeTrue();
        _listening.Takes(RecordSide.Dst).Should().BeTrue();
    }

    [Fact]
    public void A_reverse_takes_the_source_again_with_a_clear()
    {
        _listening.Register(() => _cleared++);
        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Copying, 3));

        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Preparing, 4, direction: MoverPasses.Reverse));

        _listening.Takes(RecordSide.Src).Should().BeTrue();
        _listening.Takes(RecordSide.Dst).Should().BeFalse();
        _cleared.Should().Be(1);
    }

    [Fact]
    public void The_side_moves_before_the_tier_is_cleared()
    {
        var seen = new List<(bool Src, bool Dst)>();
        _listening.Register(() => seen.Add((_listening.Takes(RecordSide.Src), _listening.Takes(RecordSide.Dst))));
        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Preparing, 3));
        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Copied, 4));

        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Done, 5));

        seen.Should().Equal((true, false), (false, true));
    }

    [Fact]
    public void A_removed_cache_is_not_cleared()
    {
        _listening.Register(() => _cleared++).Dispose();

        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Preparing, 3));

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
        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Done, 3));
        source.OnNext(Removed("c"));
        destination.OnNext(Removed("d"));
        source.OnEventsMissed(MissedEventsReason.Lost);
        destination.OnError(new InvalidOperationException("gone"));
        source.OnCompleted();

        _evicted.Should().Equal("a", "b", "d");
        _cleared.Should().Be(3);
    }

    [Fact]
    public async Task A_clear_or_a_merged_removal_arrives_as_the_event_it_is_from_a_side_the_node_listens_on()
    {
        var (bus, self, peer) = (new FakeBus(), new Uri("urn:self"), new Uri("urn:peer"));
        var changed = new List<(string Key, PeerChangeKinds Change)>();
        var allChanged = new List<PeerChangeKinds>();
        var peers = new PeerObserver(self, _evicted.Add, () => _cleared++, changed: (key, change) => changed.Add((key, change)), allChanged: allChanged.Add);
        using var source = bus.For(self).Create("src").Subscribe(new ListeningObserver(RecordSide.Src, _listening, peers));
        using var destination = bus.For(self).Create("dst").Subscribe(new ListeningObserver(RecordSide.Dst, _listening, peers));

        await bus.For(peer).Create("src").PublishAsync(Invalidated(), TestContext.Current.CancellationToken);
        await bus.For(peer).Create("dst").PublishAsync(Invalidated("a", "b"), TestContext.Current.CancellationToken);

        (_cleared, allChanged.Count).Should().Be((1, 1));
        changed.Should().Equal(("a", PeerChangeKinds.Removal), ("b", PeerChangeKinds.Removal));

        // A side the node has left says nothing of the values, but its clear still empties the local tier.
        _listening.BeforeAck(InstanceStates.Acted(KeyMoveStates.Done, 3));
        await bus.For(peer).Create("src").PublishAsync(Invalidated(), TestContext.Current.CancellationToken);
        await bus.For(peer).Create("src").PublishAsync(Invalidated("a"), TestContext.Current.CancellationToken);

        (_cleared, allChanged.Count, changed.Count).Should().Be((3, 1, 2));
    }

    private static CacheEvent Invalidated(params string[] keys) => new()
    {
        Id = Guid.NewGuid().ToString("N"),
        Source = new Uri("urn:peer"),
        Type = KnownEventTypes.TopicInvalidated,
        Data = new CacheEventData(KnownFieldNames.AllKeys, keys.Length == 0 ? null : new Dictionary<string, object?> { [RemovalMerger.KeysProperty] = keys }),
    };

    private static CacheEvent Removed(string key) => new()
    {
        Id = Guid.NewGuid().ToString("N"),
        Source = new Uri("urn:peer"),
        Type = KnownEventTypes.CacheRemoved,
        Data = new CacheEventData(CacheKey.Verbatim(key)),
    };
}
