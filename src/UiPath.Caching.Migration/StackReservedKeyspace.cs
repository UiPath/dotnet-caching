namespace UiPath.Caching.Migration;

/// <summary>The keyspace a router's stack keeps for its own keys, shared by the registrations of one builder: once a prefix is reserved, a key a moving cache's key map gives that starts with it is refused. A set cache that is not moving is never asked: <see cref="SetKeyspaceCheck"/> refuses to start one that can reach the keyspace.</summary>
internal sealed class StackReservedKeyspace
{
    private volatile string? _prefix;

    /// <summary>The key map <paramref name="map"/> that also refuses a key of <paramref name="reserved"/>; the map itself when nothing is reserved for the registration.</summary>
    public static Func<string, string> Guard(StackReservedKeyspace? reserved, string cache, Func<string, string> map) =>
        reserved is null ? map : key => reserved.Check(cache, map(key));

    /// <summary>Reserves <paramref name="prefix"/>: from now on a key of it is refused; null lets the keyspace go, as a start attempt that runs no maintainer does.</summary>
    public void Reserve(string? prefix) => _prefix = prefix;

    public bool Holds(string key) => _prefix is { } prefix && key.StartsWith(prefix, StringComparison.Ordinal);

    /// <summary>Returns <paramref name="key"/>, or throws when it is in the reserved keyspace.</summary>
    /// <exception cref="InvalidOperationException">The key starts with the reserved prefix.</exception>
    public string Check(string cache, string key) =>
        Holds(key)
            ? throw new InvalidOperationException($"A key of cache '{cache}', '{key}', is in '{_prefix}', the keyspace the stack's stream maintainer keeps its lock and quarantine hashes in. Change the key map so no key falls under it.")
            : key;
}
