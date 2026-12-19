using System.Text;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The keyspace a router's stack keeps for its own keys, shared by the registrations of one builder: once a prefix is reserved, a key of a routed cache that starts with it is refused.</summary>
internal sealed class StackReservedKeyspace
{
    private readonly ConditionalWeakTable<IRedisConnector, ServerMatch> _matches = [];
    private volatile string? _prefix;
    private volatile string _destinationPrefix = string.Empty;
    private volatile IRedisConnector? _destination;

    /// <summary>How a server's identity is read; a test replaces it.</summary>
    internal Func<IServer, CancellationToken, Task<ServerGeneration?>> ReadIdentity { get; set; } = ServerMatch.ReadIdentityAsync;

    /// <summary>The key map <paramref name="map"/> that also refuses a key of <paramref name="reserved"/>; the map itself when nothing is reserved for the registration.</summary>
    public static Func<string, string> Guard(StackReservedKeyspace? reserved, string cache, Func<string, string> map) =>
        reserved is null ? map : key => reserved.Check(cache, map(key));

    /// <summary>Reserves <paramref name="prefix"/> on the connection of <paramref name="destination"/>, whose verified key prefix is <paramref name="destinationPrefix"/>, the one the stack's maintainer writes to; a set cache served on any other connection is not bound by it.</summary>
    public void Reserve(string prefix, IRedisConnector? destination = null, string destinationPrefix = "")
    {
        _matches.Clear();
        _destinationPrefix = destinationPrefix;
        _destination = destination;
        _prefix = prefix;
    }

    /// <summary>Whether <paramref name="cache"/> may be served on the keyspace the reservation protects: on its connection, or on one that has not been proved to reach other servers, since two connectors can reach one Redis. It says no only once a probe has proved the servers apart, so a set is guarded whenever there is doubt.</summary>
    public bool Serves(ISetCache cache) =>
        _destination is { } destination && cache is RedisSetCache redis && (ReferenceEquals(redis.BackingConnector, destination) || MatchOf(redis.BackingConnector, destination).Serves);

    /// <summary>Returns <paramref name="key"/>, or throws when the key <paramref name="cache"/> stores under on its own connector is physically in the reserved keyspace: two connectors on one database with other prefixes name one Redis key by different text, so the keys are compared as the server sees them.</summary>
    /// <exception cref="InvalidOperationException">The key, with the connector's prefix, starts with the destination's prefix and the reserved prefix.</exception>
    public string CheckPhysical(string cache, string key, ISetCache served)
    {
        if (_prefix is not { } prefix || _destination is not { } destination || served is not RedisSetCache redis)
        {
            return key;
        }

        var own = ReferenceEquals(redis.BackingConnector, destination) ? _destinationPrefix : PrefixOf(redis.BackingConnector);
        return (own + key).StartsWith(_destinationPrefix + prefix, StringComparison.Ordinal)
            ? throw new InvalidOperationException($"A key of cache '{cache}', '{key}', is in '{prefix}', the keyspace the stack's stream maintainer keeps its lock and quarantine hashes in, once the prefixes of the connections are applied. Change the key map so no key falls under it.")
            : key;
    }


    public bool Holds(string key) => _prefix is { } prefix && key.StartsWith(prefix, StringComparison.Ordinal);

    /// <summary>Returns <paramref name="key"/>, or throws when it is in the reserved keyspace.</summary>
    /// <exception cref="InvalidOperationException">The key starts with the reserved prefix.</exception>
    public string Check(string cache, string key) =>
        Holds(key)
            ? throw new InvalidOperationException($"A key of cache '{cache}', '{key}', is in '{_prefix}', the keyspace the stack's stream maintainer keeps its lock and quarantine hashes in. Change the key map so no key falls under it.")
            : key;

    /// <summary>Completes once the answer of <see cref="Serves"/> for <paramref name="cache"/> rests on a fresh probe of the servers; for a test.</summary>
    internal Task SettleAsync(ISetCache cache) =>
        _destination is { } destination && cache is RedisSetCache redis && !ReferenceEquals(redis.BackingConnector, destination) ? MatchOf(redis.BackingConnector, destination).RefreshAsync() : Task.CompletedTask;

    /// <summary>The prefix a connector's database prepends, or none when it cannot be read: the key is then taken as it is written.</summary>
    private static string PrefixOf(IRedisConnector connector) =>
        ConnectorKeyPrefix.TryRead(connector.Database, out var bytes) ? Encoding.UTF8.GetString(bytes) : string.Empty;
    private ServerMatch MatchOf(IRedisConnector other, IRedisConnector destination) =>
        _matches.GetValue(other, connector => new ServerMatch(
            async cancellationToken =>
            {
                // Each connection is acquired under the probe's token before its database is read, which would otherwise block on a connection that is not up.
                await connector.ConnectAsync(cancellationToken).AsTask().WaitAsync(cancellationToken).ConfigureAwait(false);
                await destination.ConnectAsync(cancellationToken).AsTask().WaitAsync(cancellationToken).ConfigureAwait(false);
                return await ServerMatch.SharesKeyspaceAsync((connector.Database.Multiplexer, connector.Database.Database), [(destination.Database.Multiplexer, destination.Database.Database)], ReadIdentity, cancellationToken).ConfigureAwait(false);
            },
            TimeProvider.System,
            ServerMatch.DefaultApartFor,
            ServerMatch.DefaultRetryEvery,
            ServerMatch.DefaultProbeBound));

}
