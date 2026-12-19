using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The keyspace a router's stack keeps for its own keys, shared by the registrations of one builder: once a prefix is reserved, a key of a routed cache that starts with it is refused.</summary>
internal sealed class StackReservedKeyspace
{
    private readonly ConditionalWeakTable<IRedisConnector, ServerMatch> _matches = [];
    private volatile string? _prefix;
    private volatile IRedisConnector? _destination;

    /// <summary>How a server's identity is read; a test replaces it.</summary>
    internal Func<IServer, CancellationToken, Task<ServerGeneration?>> ReadIdentity { get; set; } = ServerMatch.ReadIdentityAsync;

    /// <summary>The key map <paramref name="map"/> that also refuses a key of <paramref name="reserved"/>; the map itself when nothing is reserved for the registration.</summary>
    public static Func<string, string> Guard(StackReservedKeyspace? reserved, string cache, Func<string, string> map) =>
        reserved is null ? map : key => reserved.Check(cache, map(key));

    /// <summary>Reserves <paramref name="prefix"/> on the connection of <paramref name="destination"/>, the one the stack's maintainer writes to; a set cache served on any other connection is not bound by it.</summary>
    public void Reserve(string prefix, IRedisConnector? destination = null)
    {
        _matches.Clear();
        _destination = destination;
        _prefix = prefix;
    }

    /// <summary>Whether <paramref name="cache"/> may be served on the keyspace the reservation protects: on its connection, or on one that has not been proved to reach other servers, since two connectors can reach one Redis. It says no only once a probe has proved the servers apart, so a set is guarded whenever there is doubt.</summary>
    public bool Serves(ISetCache cache) =>
        _destination is { } destination && cache is RedisSetCache redis && (ReferenceEquals(redis.BackingConnector, destination) || MatchOf(redis.BackingConnector, destination).Serves);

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

    private ServerMatch MatchOf(IRedisConnector other, IRedisConnector destination) =>
        _matches.GetValue(other, connector => new ServerMatch(
            cancellationToken => ServerMatch.SharesKeyspaceAsync((connector.Database.Multiplexer, connector.Database.Database), [(destination.Database.Multiplexer, destination.Database.Database)], ReadIdentity, cancellationToken),
            TimeProvider.System,
            ServerMatch.DefaultApartFor,
            ServerMatch.DefaultRetryEvery,
            ServerMatch.DefaultProbeBound));
}
