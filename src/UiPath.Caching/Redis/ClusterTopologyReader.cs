using System.Net;

namespace UiPath.Caching.Redis;

/// <summary>Cluster membership as the client's own topology handshake last recorded it on a node.</summary>
internal interface IClusterTopologyReader
{
    object? GetConfiguration(IServer server);

    HashSet<EndPoint> GetMembers(object configuration);
}
