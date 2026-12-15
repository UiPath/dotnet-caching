using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using ClusterLayout = UiPath.Caching.Migration.KeyMove.ClusterLayout;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class ClusterLayoutTests
{
    private static readonly EndPoint A = new DnsEndPoint("a.invalid", 1);
    private static readonly EndPoint B = new DnsEndPoint("b.invalid", 2);
    private static readonly EndPoint C = new DnsEndPoint("c.invalid", 3);

    [Fact]
    public void A_layout_that_covers_every_slot_once_is_settled_and_complete()
    {
        Layout((A, new SlotRange(0, 5460)), (B, new SlotRange(5461, 10922)), (C, new SlotRange(10923, HashSlot.Count - 1)))
            .IsSettledAndComplete().Should().BeTrue();
    }

    [Fact]
    public void A_slotless_master_does_not_make_a_covered_layout_incomplete()
    {
        var layout = new ClusterLayout([
            new MasterLayout(A, [new SlotRange(0, HashSlot.Count - 1)], 0),
            new MasterLayout(B, [], 0),
        ]);

        layout.IsSettledAndComplete().Should().BeTrue();
    }

    [Fact]
    public void A_gap_between_masters_is_incomplete() => Layout((A, new SlotRange(0, 100)), (B, new SlotRange(102, HashSlot.Count - 1))).IsSettledAndComplete().Should().BeFalse();

    [Fact]
    public void Slots_missing_at_either_end_are_incomplete()
    {
        Layout((A, new SlotRange(1, HashSlot.Count - 1))).IsSettledAndComplete().Should().BeFalse();
        Layout((A, new SlotRange(0, HashSlot.Count - 2))).IsSettledAndComplete().Should().BeFalse();
    }

    [Fact]
    public void A_slot_owned_by_two_masters_is_not_complete()
    {
        Layout((A, new SlotRange(0, 100)), (B, new SlotRange(100, HashSlot.Count - 1))).IsSettledAndComplete().Should().BeFalse();
        Layout((A, new SlotRange(0, HashSlot.Count - 1)), (B, new SlotRange(5, 5))).IsSettledAndComplete().Should().BeFalse();
    }

    [Fact]
    public void A_migrating_or_importing_slot_is_not_settled()
    {
        var layout = Layout((A, new SlotRange(0, HashSlot.Count - 1)));

        layout.WithUnsettled([93]).IsSettledAndComplete().Should().BeFalse();
        layout.WithUnsettled([]).IsSettledAndComplete().Should().BeTrue();
    }

    [Fact]
    public void Transitions_are_read_from_migrating_and_importing_markers()
    {
        ClusterLayout.ParseTransitions("id1 10.0.0.1:6379@16379 myself,master - 0 0 1 connected 0-100 [93->-id2] [77-<-id3]")
            .Should().BeEquivalentTo([93, 77]);
        ClusterLayout.ParseTransitions("id2 10.0.0.2:6379@16379 master - 0 0 2 connected 101-200").Should().BeEmpty();
    }

    private static ClusterLayout Layout(params (EndPoint Endpoint, SlotRange Range)[] masters) =>
        new([.. masters.Select(master => new MasterLayout(master.Endpoint, [master.Range], 0))]);
}
