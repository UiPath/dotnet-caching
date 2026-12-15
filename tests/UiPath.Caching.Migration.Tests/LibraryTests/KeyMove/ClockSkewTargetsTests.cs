using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class ClockSkewTargetsTests
{
    [Fact]
    public void Every_connected_server_is_a_target_primaries_and_replicas_alike()
    {
        var primary = Server("primary", replica: false, connected: true);
        var replica = Server("replica", replica: true, connected: true);

        ClockSkewCheck.Connected([primary, replica]).Should().Equal(primary.EndPoint, replica.EndPoint);
    }

    [Fact]
    public void A_connection_that_shows_no_replica_has_only_its_primary_as_a_target()
    {
        var primary = Server("primary", replica: false, connected: true);

        ClockSkewCheck.Connected([primary]).Should().Equal(primary.EndPoint);
    }

    [Fact]
    public void A_disconnected_server_is_not_a_target_and_does_not_hold_the_others_back()
    {
        var up = Server("up", replica: false, connected: true);
        var down = Server("down", replica: true, connected: false);

        ClockSkewCheck.Connected([down, up]).Should().Equal(up.EndPoint);
        ClockSkewCheck.Connected([down]).Should().BeEmpty();
    }

    private static IServer Server(string host, bool replica, bool connected)
    {
        var server = Substitute.For<IServer>();
        server.EndPoint.Returns(new DnsEndPoint(host, 6379));
        server.IsReplica.Returns(replica);
        server.IsConnected.Returns(connected);
        return server;
    }
}
