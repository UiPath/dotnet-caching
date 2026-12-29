using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

internal static class EndPointMatch
{
    /// <summary>Two endpoints name the same server: equal, or a host name that resolves to the other's address with the same port.</summary>
    public static bool Same(EndPoint? a, EndPoint? b)
    {
        if (a is null || b is null)
        {
            return false;
        }

        if (a.Equals(b))
        {
            return true;
        }

        return Port(a) == Port(b) && Addresses(a).Intersect(Addresses(b)).Any();
    }

    /// <summary>The server at an endpoint. The endpoint itself comes first, since a host name can stand for several nodes.</summary>
    public static IServer? Find(IReadOnlyList<IServer> servers, EndPoint? endpoint) =>
        servers.FirstOrDefault(server => server.EndPoint.Equals(endpoint)) ?? servers.FirstOrDefault(server => Same(server.EndPoint, endpoint));

    private static int Port(EndPoint endpoint) => endpoint switch
    {
        IPEndPoint ip => ip.Port,
        DnsEndPoint dns => dns.Port,
        _ => -1,
    };

    private static IPAddress[] Addresses(EndPoint endpoint)
    {
        switch (endpoint)
        {
            case IPEndPoint ip:
                return [ip.Address];
            case DnsEndPoint dns:
                try
                {
                    return IPAddress.TryParse(dns.Host, out var parsed) ? [parsed] : Dns.GetHostAddresses(dns.Host);
                }
                catch (System.Net.Sockets.SocketException)
                {
                    return [];
                }

            default:
                return [];
        }
    }
}
