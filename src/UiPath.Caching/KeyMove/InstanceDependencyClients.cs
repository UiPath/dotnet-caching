using System.Net;
using System.Net.Sockets;
using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

internal static class InstanceDependencyClients
{
    public static async Task<IReadOnlyList<InstanceDependencyClient>> ReadAsync(
        IReadOnlyList<IServer> primaries, ClusterLayout layout, IEnumerable<IServer> knownServers, CancellationToken cancellationToken)
    {
        var nodeList = layout.ReplicaEndpoints ?? throw new InstanceEvidenceException("replica_node_list_unavailable");
        var matcher = new ReplicaEndpointMatcher(cancellationToken);
        var candidates = knownServers.ToArray();
        foreach (var endpoint in candidates.Where(server => server.IsReplica).Select(server => server.EndPoint))
        {
            if (!await matcher.ContainsAsync(endpoint, nodeList).ConfigureAwait(false))
            {
                throw new InstanceEvidenceException($"replica_not_in_node_list:{endpoint}");
            }
        }

        var replicas = new List<IServer>(nodeList.Count);
        foreach (var endpoint in nodeList)
        {
            var server = await matcher.FindAsync(endpoint, candidates).ConfigureAwait(false);
            replicas.Add(server ?? throw new InstanceEvidenceException($"replica_uninspectable:{endpoint}"));
        }

        var distinctReplicas = replicas.DistinctBy(server => server.EndPoint).ToArray();
        if (distinctReplicas.Length < layout.Masters.Sum(master => Math.Max(0, master.ConfiguredReplicas)))
        {
            throw new InstanceEvidenceException("replica_node_list_incomplete");
        }

        var inspected = new Dictionary<EndPoint, (long Id, EndPoint? Local, ServerGeneration Generation)>();
        var processes = new HashSet<string>(StringComparer.Ordinal);
        foreach (var replica in distinctReplicas)
        {
            var generation = await ReadReplicaGenerationAsync(replica, cancellationToken).ConfigureAwait(false);
            if (!processes.Add(generation.RunId))
            {
                throw new InstanceEvidenceException("replica_process_identity_unverified");
            }

            var (id, local) = await ReadInspectorAsync(replica, cancellationToken).ConfigureAwait(false);
            inspected.Add(replica.EndPoint, (id, local, generation));
        }

        // A service address can resolve to several processes. Use the connected process's address when Redis supplies it.
        var inspectedEndpoints = inspected.Select(entry => entry.Value.Local ?? entry.Key).ToArray();
        if (inspectedEndpoints.Distinct().Count() != distinctReplicas.Length)
        {
            throw new InstanceEvidenceException("replica_node_list_incomplete");
        }

        await CheckConnectedReplicasAsync(primaries, inspectedEndpoints, matcher, cancellationToken).ConfigureAwait(false);
        var clients = new List<InstanceDependencyClient>();
        var servers = primaries.Concat(distinctReplicas).DistinctBy(server => server.EndPoint).ToArray();
        var ownSubscriptions = await OwnSubscriptionsAsync(servers, cancellationToken).ConfigureAwait(false);
        foreach (var server in servers)
        {
            var replica = inspected.TryGetValue(server.EndPoint, out var identity);
            clients.AddRange(await ReadClientsAsync(server, replica ? identity.Id : null, ownSubscriptions, cancellationToken).ConfigureAwait(false));
            if (replica && await ReadReplicaGenerationAsync(server, cancellationToken).ConfigureAwait(false) != identity.Generation)
            {
                throw new InstanceEvidenceException("dependency_inventory_generation_changed");
            }
        }

        await CheckConnectedReplicasAsync(primaries, inspectedEndpoints, matcher, cancellationToken).ConfigureAwait(false);
        return clients;
    }

    private static async Task CheckConnectedReplicasAsync(IReadOnlyList<IServer> primaries, IReadOnlyList<EndPoint> nodeList, ReplicaEndpointMatcher matcher, CancellationToken cancellationToken)
    {
        var matched = new HashSet<EndPoint>();
        foreach (var primary in primaries)
        {
            var role = (RedisResult[]?)await primary.ExecuteAsync("ROLE").WaitAsync(cancellationToken).ConfigureAwait(false);
            if (role is not [var kind, _, var peers] || (string?)kind != "master" || (RedisResult[]?)peers is not { } replicas)
            {
                throw new InstanceEvidenceException($"replica_node_list_unavailable:{primary.EndPoint}");
            }

            foreach (var replica in replicas)
            {
                var endpoint = ReplicaEndpoint(replica, primary.EndPoint);
                if (await matcher.MatchOneAsync(endpoint, nodeList).ConfigureAwait(false) is not { } inspected || !matched.Add(inspected))
                {
                    throw new InstanceEvidenceException($"replica_uninspectable:{endpoint}");
                }
            }
        }
    }

    private static DnsEndPoint ReplicaEndpoint(RedisResult replica, EndPoint primary)
    {
        if ((RedisResult[]?)replica is not [var host, var port, _] || (string?)host is not { Length: > 0 } address || (int)port is not (> 0 and <= 65535))
        {
            throw new InstanceEvidenceException($"replica_node_list_malformed:{primary}");
        }

        return new DnsEndPoint(address, (int)port);
    }

    private static async Task<(long Id, EndPoint? Local)> ReadInspectorAsync(IServer server, CancellationToken cancellationToken)
    {
        try
        {
            var reply = (string?)await server.ExecuteAsync("CLIENT", ["INFO"], CommandFlags.None).WaitAsync(cancellationToken).ConfigureAwait(false);
            var fields = reply?.Split(' ');
            var id = fields?.FirstOrDefault(field => field.StartsWith("id=", StringComparison.Ordinal));
            var local = fields?.FirstOrDefault(field => field.StartsWith("laddr=", StringComparison.Ordinal));
            if (id is not null && long.TryParse(id.AsSpan(3), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var client))
            {
                return (client, local is not null && IPEndPoint.TryParse(local.AsSpan(6), out var endpoint) ? endpoint : null);
            }
        }
        catch (Exception ex) when (ex is RedisCommandException or RedisServerException)
        {
            // Direct node list addresses still work when CLIENT INFO is unavailable.
        }

        return ((long)await server.ExecuteAsync("CLIENT", ["ID"], CommandFlags.None).WaitAsync(cancellationToken).ConfigureAwait(false), null);
    }

    // INFO and CLIENT LIST are admin commands. Without an admin connection to the node there is no inventory of its clients.
    private static async Task<ServerGeneration> ReadReplicaGenerationAsync(IServer replica, CancellationToken cancellationToken)
    {
        try
        {
            var server = await replica.InfoRawAsync("server", CommandFlags.None).WaitAsync(cancellationToken).ConfigureAwait(false);
            var replication = await replica.InfoRawAsync("replication", CommandFlags.None).WaitAsync(cancellationToken).ConfigureAwait(false);
            return RedisGenerationInfo.Parse(server + "\n" + replication) ?? throw new InstanceEvidenceException("replica_process_identity_unverified");
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
        {
            throw new InstanceEvidenceException($"client_inventory_unavailable:{replica.EndPoint}");
        }
    }

    // The subscription connection of a multiplexer is the one client of its server that gains a subscription to a unique channel. Any other outcome leaves the clients dependent.
    private static async Task<HashSet<(EndPoint Endpoint, long Id)>> OwnSubscriptionsAsync(IEnumerable<IServer> servers, CancellationToken cancellationToken)
    {
        var owned = new HashSet<(EndPoint, long)>();
        foreach (var group in servers.GroupBy(server => server.Multiplexer))
        {
            var members = group.ToArray();
            var subscriber = group.Key.GetSubscriber();
            var channel = RedisChannel.Literal($"keymove-inventory:{Guid.NewGuid():N}");
            try
            {
                var before = await SubscriptionCountsAsync(members, cancellationToken).ConfigureAwait(false);
                await subscriber.SubscribeAsync(channel, static (_, _) => { }).WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    var after = await SubscriptionCountsAsync(members, cancellationToken).ConfigureAwait(false);
                    var at = subscriber.SubscribedEndpoint(channel);
                    var gained = after.Where(entry => entry.Value == before.GetValueOrDefault(entry.Key) + 1 && EndPointMatch.Same(entry.Key.Endpoint, at)).ToArray();
                    if (gained.Length == 1)
                    {
                        owned.Add(gained[0].Key);
                    }
                }
                finally
                {
                    await subscriber.UnsubscribeAsync(channel).ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
            {
                // The subscription connection could not be told apart, so its clients stay dependents.
            }
        }

        return owned;
    }

    private static async Task<Dictionary<(EndPoint Endpoint, long Id), long>> SubscriptionCountsAsync(IServer[] servers, CancellationToken cancellationToken)
    {
        var counts = new Dictionary<(EndPoint, long), long>();
        foreach (var server in servers)
        {
            foreach (var client in await server.ClientListAsync().WaitAsync(cancellationToken).ConfigureAwait(false))
            {
                counts[(server.EndPoint, client.Id)] = client.SubscriptionCount;
            }
        }

        return counts;
    }

    private static async Task<IEnumerable<InstanceDependencyClient>> ReadClientsAsync(IServer server, long? inspector, HashSet<(EndPoint Endpoint, long Id)> ownSubscriptions, CancellationToken cancellationToken)
    {
        try
        {
            var self = inspector ?? (long)await server.ExecuteAsync("CLIENT", ["ID"], CommandFlags.None).WaitAsync(cancellationToken).ConfigureAwait(false);
            var active = await server.ClientListAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
            if (active.Any(client => client.Id == self))
            {
                return active.Select(client => new InstanceDependencyClient(server.EndPoint, client, client.Id == self || ownSubscriptions.Contains((server.EndPoint, client.Id))));
            }
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
        {
            throw new InstanceEvidenceException($"client_inventory_unavailable:{server.EndPoint}");
        }

        throw new InstanceEvidenceException($"client_inventory_missing_inspector:{server.EndPoint}");
    }

    private sealed class ReplicaEndpointMatcher(CancellationToken cancellationToken)
    {
        private readonly Dictionary<string, Task<IPAddress[]>> _addresses = new(StringComparer.OrdinalIgnoreCase);

        public async Task<IServer?> FindAsync(EndPoint endpoint, IServer[] candidates)
        {
            var exact = Array.Find(candidates, server => endpoint.Equals(server.EndPoint));
            if (exact is not null)
            {
                return exact;
            }

            IServer? match = null;
            foreach (var server in candidates)
            {
                if (await SameAsync(endpoint, server.EndPoint).ConfigureAwait(false))
                {
                    if (match is not null)
                    {
                        return null;
                    }

                    match = server;
                }
            }

            return match;
        }

        public async Task<EndPoint?> MatchOneAsync(EndPoint endpoint, IReadOnlyList<EndPoint> candidates)
        {
            EndPoint? match = null;
            foreach (var candidate in candidates)
            {
                if (await SameAsync(endpoint, candidate).ConfigureAwait(false))
                {
                    if (match is not null)
                    {
                        return null;
                    }

                    match = candidate;
                }
            }

            return match;
        }

        public async Task<bool> ContainsAsync(EndPoint endpoint, IReadOnlyList<EndPoint> candidates)
        {
            foreach (var candidate in candidates)
            {
                if (await SameAsync(endpoint, candidate).ConfigureAwait(false))
                {
                    return true;
                }
            }

            return false;
        }

        private static int Port(EndPoint endpoint) => endpoint switch
        {
            IPEndPoint ip => ip.Port,
            DnsEndPoint dns => dns.Port,
            _ => -1,
        };

        private async Task<bool> SameAsync(EndPoint first, EndPoint second) => first.Equals(second) ||
            Port(first) == Port(second) && (await ResolveAsync(first).ConfigureAwait(false)).Intersect(await ResolveAsync(second).ConfigureAwait(false)).Any();

        private Task<IPAddress[]> ResolveAsync(EndPoint endpoint)
        {
            if (endpoint is IPEndPoint ip)
            {
                return Task.FromResult<IPAddress[]>([ip.Address]);
            }

            if (endpoint is not DnsEndPoint dns)
            {
                return Task.FromResult<IPAddress[]>([]);
            }

            if (!_addresses.TryGetValue(dns.Host, out var query))
            {
                query = QueryAsync(dns.Host);
                _addresses.Add(dns.Host, query);
            }

            return query;
        }

        private async Task<IPAddress[]> QueryAsync(string host)
        {
            try
            {
                return await Dns.GetHostAddressesAsync(host, cancellationToken).ConfigureAwait(false);
            }
            catch (SocketException)
            {
                return [];
            }
        }
    }
}
