using System.Net;
using StackExchange.Redis;

namespace UiPath.Caching.Tests.Redis;

public class ClusterServersTests
{
    private static readonly IPEndPoint ShardA = new(IPAddress.Parse("20.8.21.125"), 8502);
    private static readonly IPEndPoint ShardB = new(IPAddress.Parse("20.8.21.125"), 8503);
    private static readonly DnsEndPoint Entry = new("host.redis.azure.net", 10000);

    [Fact]
    public void The_entry_endpoint_is_dropped_and_the_nodes_stay()
    {
        var entry = Server(Entry);
        var a = Server(ShardA);
        var b = Server(ShardB);
        var reader = new Reader(new() { [entry] = [ShardA, ShardB], [a] = [ShardA, ShardB], [b] = [ShardA, ShardB] });

        ClusterServers.Nodes([entry, a, b], reader).Should().Equal(a, b);
    }

    [Fact]
    public void A_standalone_server_passes_through()
    {
        var one = Server(new DnsEndPoint("localhost", 6379), ServerType.Standalone);
        var two = Server(new DnsEndPoint("other", 6379), ServerType.Standalone);

        ClusterServers.Nodes([one, two], new Reader([])).Should().Equal(one, two);
    }

    [Fact]
    public void Cluster_servers_without_a_configuration_are_all_kept()
    {
        var entry = Server(Entry);
        var a = Server(ShardA);

        ClusterServers.Nodes([entry, a], new Reader(new() { [entry] = null, [a] = null })).Should().Equal(entry, a);
    }

    [Fact]
    public void One_configuration_is_enough_to_judge_the_servers_that_have_none()
    {
        var entry = Server(Entry);
        var a = Server(ShardA);
        var b = Server(ShardB);

        ClusterServers.Nodes([entry, a, b], new Reader(new() { [a] = [ShardA, ShardB] })).Should().Equal(a, b);
    }

    [Fact]
    public void A_configuration_without_nodes_leaves_the_servers_as_they_are()
    {
        var entry = Server(Entry);
        var a = Server(ShardA);

        ClusterServers.Nodes([entry, a], new Reader(new() { [entry] = [], [a] = [] })).Should().Equal(entry, a);
    }

    [Fact]
    public void A_filter_that_would_leave_nothing_returns_the_input()
    {
        var entry = Server(Entry);
        var other = Server(new DnsEndPoint("other.example", 7000));

        ClusterServers.Nodes([entry, other], new Reader(new() { [entry] = [ShardA, ShardB] })).Should().Equal(entry, other);
    }

    [Fact]
    public void A_server_that_is_not_connected_does_not_vote_its_configuration()
    {
        var entry = Server(Entry);
        var a = Server(ShardA, connected: false);

        ClusterServers.Nodes([entry, a], new Reader(new() { [a] = [ShardA] })).Should().Equal(entry, a);
    }

    [Fact]
    public void Only_a_connected_server_lists_the_nodes()
    {
        var entry = Server(Entry);
        var a = Server(ShardA, connected: false);

        ClusterServers.Lists([entry, a], ShardA, new Reader(new() { [entry] = [ShardA] })).Should().BeTrue();
        ClusterServers.Lists([entry, a], Entry, new Reader(new() { [entry] = [ShardA] })).Should().BeFalse();
        ClusterServers.Lists([entry, a], ShardA, new Reader(new() { [entry] = [ShardB], [a] = [ShardA] })).Should().BeFalse("the configuration of a lost connection is old");
        ClusterServers.Lists([entry, a], ShardA, new Reader(new() { [entry] = null })).Should().BeFalse();
    }

    [Fact]
    public void A_non_cluster_server_beside_a_cluster_is_kept()
    {
        var entry = Server(Entry);
        var a = Server(ShardA);
        var plain = Server(new DnsEndPoint("plain", 6379), ServerType.Standalone);

        ClusterServers.Nodes([entry, a, plain], new Reader(new() { [a] = [ShardA] })).Should().Equal(a, plain);
    }

    [Fact]
    public void Replicas_stay_in_the_list_for_the_callers_to_filter()
    {
        var a = Server(ShardA);
        var replica = Server(ShardB, replica: true);

        var nodes = ClusterServers.Nodes([a, replica], new Reader(new() { [a] = [ShardA, ShardB] }));

        nodes.Should().Equal(a, replica);
        nodes.Where(static s => !s.IsReplica && s.IsConnected).Should().Equal(a);
    }

    [Fact]
    public void A_substituted_server_with_no_cluster_configuration_passes_with_the_real_reader()
    {
        var a = Server(ShardA);

        ClusterServers.Nodes([a]).Should().Equal(a);
    }

    [Fact]
    public void Primaries_that_hold_every_slot_pass()
    {
        SlotRangeOwner[] map = [new(ShardB, 8192, 16383), new(ShardA, 0, 8191)];

        ClusterServers.HoldEverySlot([Server(ShardA), Server(ShardB)], [map]).Should().BeTrue();
    }

    [Theory]
    [InlineData(1, 8191, 8192, 16383)]
    [InlineData(0, 8190, 8192, 16383)]
    [InlineData(0, 8191, 8192, 16382)]
    public void One_slot_that_no_primary_holds_refuses(int fromA, int toA, int fromB, int toB)
    {
        SlotRangeOwner[] map = [new(ShardA, fromA, toA), new(ShardB, fromB, toB)];

        ClusterServers.HoldEverySlot([Server(ShardA), Server(ShardB)], [map]).Should().BeFalse();
    }

    [Fact]
    public void Slots_of_an_owner_that_is_not_connected_are_not_held()
    {
        SlotRangeOwner[] map = [new(ShardA, 0, 8191), new(ShardB, 8192, 16383)];

        ClusterServers.HoldEverySlot([Server(ShardA)], [map]).Should().BeFalse();
    }

    [Fact]
    public void A_map_with_a_gap_refuses_although_another_map_has_none()
    {
        SlotRangeOwner[] whole = [new(ShardA, 0, 16383)];
        SlotRangeOwner[] partial = [new(ShardA, 0, 8191)];

        ClusterServers.HoldEverySlot([Server(ShardA)], [whole, partial]).Should().BeFalse();
    }

    [Fact]
    public void A_standalone_server_and_a_disconnected_server_with_no_configuration_give_no_slot_map()
    {
        var standalone = Server(new DnsEndPoint("localhost", 6379), ServerType.Standalone);
        var unread = Server(ShardB, connected: false);
        var read = Server(ShardA);
        var reader = new Reader(new() { [standalone] = [ShardA], [read] = [ShardA] });

        var maps = ClusterServers.SlotMaps([standalone, unread, read], reader);

        maps.Should().ContainSingle().Which.Should().Equal(new SlotRangeOwner(ShardA, 0, 16383));
        ClusterServers.HoldEverySlot([standalone], ClusterServers.SlotMaps([standalone], reader)!).Should().BeTrue();
    }

    [Fact]
    public void A_connected_cluster_primary_with_no_configuration_gives_no_answer()
    {
        var unread = Server(ShardA);

        ClusterServers.SlotMaps([unread], new Reader([])).Should().BeNull();
    }

    [Fact]
    public void One_cluster_primary_with_no_configuration_among_read_ones_gives_no_answer()
    {
        var read = Server(ShardA);
        var unread = Server(ShardB);

        ClusterServers.SlotMaps([read, unread], new Reader(new() { [read] = [ShardA] })).Should().BeNull();
    }

    [Fact]
    public void A_non_cluster_primary_with_no_configuration_gives_no_slot_map()
    {
        var standalone = Server(new DnsEndPoint("localhost", 6379), ServerType.Standalone);

        ClusterServers.SlotMaps([standalone], new Reader([])).Should().BeEmpty();
    }

    [Fact]
    public void A_refreshed_map_that_holds_every_slot_counts_although_a_cached_one_does_not()
    {
        var stale = Server(ShardA);
        var reader = new Reader(new() { [stale] = [ShardB] });
        object fresh = new[] { ShardA };

        ClusterServers.HoldEverySlot([stale], ClusterServers.SlotMaps([stale], reader)!).Should().BeFalse();
        ClusterServers.RefreshedMapsHoldEverySlot([stale], [fresh], reader).Should().BeTrue();
    }

    [Fact]
    public void No_refreshed_map_holds_nothing() =>
        ClusterServers.RefreshedMapsHoldEverySlot([Server(ShardA)], [], new Reader([])).Should().BeFalse();

    [Fact]
    public void Every_refreshed_map_has_to_hold_every_slot()
    {
        object held = new[] { ShardA };
        object notHeld = new[] { ShardB };

        ClusterServers.RefreshedMapsHoldEverySlot([Server(ShardA)], [held, notHeld], new Reader([])).Should().BeFalse();
    }

    [Fact]
    public void A_read_configuration_counts_only_while_a_connected_server_holds_that_instance()
    {
        var connected = Server(ShardA);
        var disconnected = Server(ShardB, connected: false);
        EndPoint[] read = [ShardA];
        EndPoint[] readWhileDown = [ShardB];
        var reader = new Reader(new() { [connected] = read, [disconnected] = readWhileDown });
        Dictionary<EndPoint, object> held = [];

        ClusterServers.StillAsRefreshed([connected, disconnected], new([read], held), reader).Should().BeTrue();
        ClusterServers.StillAsRefreshed([connected, disconnected], new([read, readWhileDown], held), reader).Should().BeFalse();
        ClusterServers.StillAsRefreshed([connected, disconnected], new([read, new[] { ShardA }], held), reader).Should().BeFalse();
    }

    [Fact]
    public void A_cluster_server_may_hold_only_what_was_read_or_what_it_held_before()
    {
        var server = Server(ShardA);
        var standalone = Server(ShardB, ServerType.Standalone);
        EndPoint[] installed = [ShardA];
        var reader = new Reader(new() { [server] = installed, [standalone] = [ShardB] });
        object other = new[] { ShardA };

        ClusterServers.StillAsRefreshed([server, standalone], new([], new Dictionary<EndPoint, object> { [ShardA] = installed }), reader).Should().BeTrue();
        ClusterServers.StillAsRefreshed([server], new([], new Dictionary<EndPoint, object> { [ShardA] = other, [ShardB] = installed }), reader).Should().BeFalse();
        ClusterServers.StillAsRefreshed([server], new([], new Dictionary<EndPoint, object>()), reader).Should().BeFalse();
    }

    private static IServer Server(EndPoint endpoint, ServerType type = ServerType.Cluster, bool connected = true, bool replica = false)
    {
        var server = Substitute.For<IServer>();
        server.EndPoint.Returns(endpoint);
        server.ServerType.Returns(type);
        server.IsConnected.Returns(connected);
        server.IsReplica.Returns(replica);
        return server;
    }

    /// <summary>ClusterConfiguration has no public constructor, so a server "has one" when the reader hands back a token for it.</summary>
    private sealed class Reader(Dictionary<IServer, EndPoint[]?> members) : IClusterTopologyReader
    {
        public IReadOnlyList<SlotRangeOwner> GetSlotRanges(object configuration) => [new(((EndPoint[])configuration)[0], 0, 16383)];

        public object? GetConfiguration(IServer server) => members.TryGetValue(server, out var found) && found is not null ? found : null;

        public HashSet<EndPoint> GetMembers(object configuration) => [.. (EndPoint[])configuration];
    }
}
