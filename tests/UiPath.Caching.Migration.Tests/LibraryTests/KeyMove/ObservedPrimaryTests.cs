using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class ObservedPrimaryTests
{
    private static readonly EndPoint Endpoint = new IPEndPoint(IPAddress.Parse("10.0.0.1"), 7000);

    [Fact]
    public void The_epoch_is_the_seventh_field_of_a_node_line() => ObservedPrimary.ReadEpoch(Line(epoch: "12")).Should().Be(12);

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("id 10.0.0.1:7000@17000 master - 0 0 1")]
    [InlineData("id 10.0.0.1:7000@17000 master - 0 0 many connected 0-100")]
    [InlineData("id 10.0.0.1:7000@17000 master - 0 0 -1 connected 0-100")]
    public void A_line_without_a_readable_epoch_is_refused(string? raw)
    {
        var read = () => ObservedPrimary.ReadEpoch(raw);

        read.Should().Throw<RedisException>().WithMessage("*configuration epoch*");
    }

    [Fact]
    public void A_view_with_the_same_primaries_agrees_whatever_the_order_of_slot_ranges()
    {
        var expected = Expected(slots: [new SlotRange(0, 10), new SlotRange(20, 30)]);
        var observed = Observed(slots: [new SlotRange(20, 30), new SlotRange(0, 10)]);

        ObservedPrimary.Agrees([expected], [observed]).Should().BeTrue();
    }

    [Theory]
    [InlineData("node_id")]
    [InlineData("epoch")]
    [InlineData("slots")]
    [InlineData("endpoint")]
    [InlineData("no_endpoint")]
    public void A_view_that_differs_in_one_field_disagrees(string field)
    {
        var observed = field switch
        {
            "node_id" => Observed(nodeId: "other"),
            "epoch" => Observed(epoch: "6"),
            "slots" => Observed(slots: [new SlotRange(0, 11)]),
            "endpoint" => Observed(endpoint: new IPEndPoint(IPAddress.Parse("10.0.0.2"), 7000)),
            _ => Observed() with { EndPoint = null },
        };

        ObservedPrimary.Agrees([Expected()], [observed]).Should().BeFalse();
    }

    [Fact]
    public void A_view_with_a_different_number_of_primaries_disagrees()
    {
        var expected = Expected();

        ObservedPrimary.Agrees([expected], [Observed(), Observed(nodeId: "other")]).Should().BeFalse();
        ObservedPrimary.Agrees([expected, expected with { NodeId = "other" }], [Observed()]).Should().BeFalse();
    }

    [Fact]
    public void A_matching_primary_with_an_unreadable_epoch_is_refused_not_ignored()
    {
        var observed = Observed() with { Raw = "id 10.0.0.1:7000@17000 master - 0 0" };

        var agree = () => ObservedPrimary.Agrees([Expected()], [observed]);

        agree.Should().Throw<RedisException>();
    }

    private static string Line(string epoch = "5") => $"node-1 10.0.0.1:7000@17000 master - 0 0 {epoch} connected 0-10";

    private static MasterLayout Expected(IReadOnlyList<SlotRange>? slots = null) =>
        new(Endpoint, slots ?? [new SlotRange(0, 10)], 0) { NodeId = "node-1", ConfigEpoch = 5 };

    private static ObservedPrimary Observed(string nodeId = "node-1", string epoch = "5", IReadOnlyList<SlotRange>? slots = null, EndPoint? endpoint = null) =>
        new(nodeId, endpoint ?? Endpoint, Line(epoch), slots ?? [new SlotRange(0, 10)]);
}
