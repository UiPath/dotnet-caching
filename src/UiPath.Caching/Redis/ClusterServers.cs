using System.Net;

namespace UiPath.Caching.Redis;

/// <summary>Narrows the servers of a multiplexer to the nodes of a cluster: a cluster reached through an entry endpoint (a DNS name or configuration endpoint of a managed service) lists that endpoint beside the node it resolves to, so a walk over every server would visit that node twice.</summary>
internal static class ClusterServers
{
    private const int SlotCount = 16384;

    /// <summary>The servers that are nodes of the cluster they say they belong to; an entry endpoint, which the connected servers' own cluster configuration does not list, is dropped. Servers pass through unchanged when none carries a cluster configuration, and the input is returned when the filter would leave nothing.</summary>
    public static IReadOnlyList<IServer> Nodes(IEnumerable<IServer> servers, IClusterTopologyReader? reader = null)
    {
        var all = servers as IReadOnlyList<IServer> ?? [.. servers];
        var members = Members(all, reader);
        if (members.Count == 0)
        {
            return all;
        }

        // EndPoint equality is the client's own: the nodes come from the cluster's answer, as IP endpoints, and the entry endpoint is a DNS one, so it never matches.
        var nodes = all.Where(server => server.ServerType != ServerType.Cluster || members.Contains(server.EndPoint)).ToList();
        return nodes.Count == 0 ? all : nodes;
    }

    /// <summary>Whether a connected server lists <paramref name="endpoint"/> as a node of its cluster; false while none carries a cluster configuration.</summary>
    public static bool Lists(IEnumerable<IServer> servers, EndPoint endpoint, IClusterTopologyReader? reader = null) => Members(servers, reader).Contains(endpoint);

    /// <summary>The connected primaries the connector lists; a connector that lists none, as one written outside this library does by default, is answered from its multiplexer.</summary>
    public static List<IServer> Primaries(IRedisConnector redis, IConnectionMultiplexer multiplexer)
    {
        var primaries = redis.GetPrimaries().ToList();
        return primaries.Count > 0 ? primaries : [.. Nodes(multiplexer.GetServers()).Where(static server => !server.IsReplica && server.IsConnected)];
    }

    /// <summary>The slot ranges each cached cluster configuration of <paramref name="primaries"/> gives, one map per configuration; null when a connected cluster primary has no configuration.</summary>
    public static List<IReadOnlyList<SlotRangeOwner>>? SlotMaps(IReadOnlyList<IServer> primaries, IClusterTopologyReader? reader = null)
    {
        reader ??= ClusterConfigurationReader.Instance;
        List<IReadOnlyList<SlotRangeOwner>> maps = [];
        foreach (var server in primaries)
        {
            if (server.ServerType != ServerType.Cluster)
            {
                continue;
            }

            if (reader.GetConfiguration(server) is { } configuration)
            {
                maps.Add(reader.GetSlotRanges(configuration));
            }
            else if (server.IsConnected)
            {
                return null;
            }
        }

        return maps;
    }

    /// <summary>Whether every map gives every slot to one of <paramref name="primaries"/>.</summary>
    public static bool HoldEverySlot(IReadOnlyList<IServer> primaries, IReadOnlyList<IReadOnlyList<SlotRangeOwner>> maps)
    {
        var connected = Endpoints(primaries);
        return maps.All(map => CoversEverySlot(map.Where(range => connected.Contains(range.Owner))));
    }

    /// <summary>Whether there is a refreshed configuration and every one gives every slot to one of <paramref name="primaries"/>.</summary>
    public static bool RefreshedMapsHoldEverySlot(IReadOnlyList<IServer> primaries, IReadOnlyList<object> configurations, IClusterTopologyReader? reader = null)
    {
        reader ??= ClusterConfigurationReader.Instance;
        return configurations.Count > 0 && HoldEverySlot(primaries, [.. configurations.Select(reader.GetSlotRanges)]);
    }

    /// <summary>Whether connected servers still hold everything <paramref name="refresh"/> read, and no connected cluster server holds a configuration installed since.</summary>
    public static bool StillAsRefreshed(IEnumerable<IServer> servers, ClusterRefresh refresh, IClusterTopologyReader? reader = null)
    {
        reader ??= ClusterConfigurationReader.Instance;
        var installed = servers.Where(static server => server.IsConnected)
            .Select(server => (Server: server, Configuration: reader.GetConfiguration(server)))
            .ToList();
        var current = installed.Select(static held => held.Configuration).ToHashSet(ReferenceEqualityComparer.Instance);
        var read = refresh.Read.ToHashSet(ReferenceEqualityComparer.Instance);
        return read.All(current.Contains)
            && installed.TrueForAll(now => now.Server.ServerType != ServerType.Cluster
                || now.Configuration is null
                || read.Contains(now.Configuration)
                || (refresh.Held.TryGetValue(now.Server.EndPoint, out var before) && ReferenceEquals(before, now.Configuration)));
    }

    /// <summary>Whether two reads found the same primaries, owning the same slot ranges.</summary>
    public static bool SameLayout(IReadOnlyList<IServer> before, IReadOnlyList<IReadOnlyList<SlotRangeOwner>> mapsBefore, IReadOnlyList<IServer> after, IReadOnlyList<IReadOnlyList<SlotRangeOwner>> mapsAfter) =>
        Endpoints(before).SetEquals(Endpoints(after))
        && mapsBefore.SelectMany(static map => map).ToHashSet().SetEquals(mapsAfter.SelectMany(static map => map));

    private static HashSet<EndPoint> Members(IEnumerable<IServer> servers, IClusterTopologyReader? reader)
    {
        reader ??= ClusterConfigurationReader.Instance;
        HashSet<EndPoint> members = [];
        foreach (var server in servers)
        {
            if (server.ServerType == ServerType.Cluster && server.IsConnected && reader.GetConfiguration(server) is { } configuration)
            {
                members.UnionWith(reader.GetMembers(configuration));
            }
        }

        return members;
    }

    private static HashSet<EndPoint> Endpoints(IReadOnlyList<IServer> servers) => [.. servers.Select(static server => server.EndPoint)];

    private static bool CoversEverySlot(IEnumerable<SlotRangeOwner> ranges)
    {
        var next = 0;
        foreach (var range in ranges.OrderBy(static range => range.From))
        {
            if (range.From > next)
            {
                return false;
            }

            next = Math.Max(next, range.To + 1);
        }

        return next >= SlotCount;
    }
}
