using System.Net;

namespace UiPath.Caching.Migration;

/// <summary>
/// The one check on the operator's assertion that the destination is isolated from the application: it refuses when the two connectors are configured with an identical endpoint, whatever the database index (some servers accept SELECT and ignore it).
/// It makes no connection and reads nothing from a server, so it catches only an identical configured endpoint; aliases, proxies, replicas and DNS names are the operator's to guarantee. A connector whose endpoints cannot be listed, or that lists none, gives no evidence.
/// </summary>
internal static class ConfiguredEndPoints
{
    /// <summary>Whether the two connectors are the same one, or list an endpoint in common, by host and port. A port of 0 is one the client has not resolved (the default depends on TLS), so it matches only another unresolved port: against a resolved port it is no evidence.</summary>
    internal static bool Share(IRedisConnector first, IRedisConnector second) =>
        ReferenceEquals(first, second) || Reported(first).Overlaps(Reported(second));

    private static HashSet<string> Reported(IRedisConnector connector)
    {
        try
        {
            // The configured endpoints only: those discovered from the topology, a replica two configurations share, say, are no evidence.
            return [.. connector.GetEndPoints(configuredOnly: true).Select(Normalized)];
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return [];
        }
    }

    private static string Normalized(EndPoint endpoint) => endpoint switch
    {
        DnsEndPoint dns => Key(dns.Host, dns.Port),
        IPEndPoint ip => Key(ip.Address.ToString(), ip.Port),
        _ => endpoint.ToString() ?? string.Empty,
    };

    private static string Key(string host, int port) => $"{host.ToLowerInvariant()}:{port}";
}
