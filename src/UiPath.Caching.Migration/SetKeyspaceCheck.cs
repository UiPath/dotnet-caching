using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>
/// The start check for the set caches no move touches. The router never maps their keys, so a call cannot be told apart from another by its key; instead the start refuses a set cache that can reach the keyspace the stack's stream maintainer keeps its lock and quarantine hashes in, once, and no call checks anything.
/// A set can reach it unless its server is proved apart from the destination's, or both key prefixes are verified and the keys the set's key map gives cannot fall under the reserved prefix after them. A prefix that cannot be read, such as one a wrapping connector adds in a way the router cannot see, counts as overlapping.
/// </summary>
internal static class SetKeyspaceCheck
{
    // Keys of different first characters: what they have in common after the key map is the part of its output that does not depend on the key.
    private static readonly string[] SampleKeys = ["", "a", "Z", "0", "~", "_"];

    /// <summary>The Redis connectors <paramref name="cache"/> stores through: its own, or the one beneath a memory tier. None for a cache with no Redis behind it.</summary>
    internal static IRedisConnector? BackingConnectorOf(ISetCache cache)
    {
        while (cache is MultilayerSetCache layered)
        {
            cache = layered.Inner;
        }

        return cache is RedisSetCache redis ? redis.BackingConnector : null;
    }

    /// <summary>Throws when a set of <paramref name="sets"/> can reach <paramref name="reservedPrefix"/> on <paramref name="destination"/>, whose verified key prefix is <paramref name="destinationPrefix"/>.</summary>
    /// <exception cref="InvalidOperationException">A set can reach the reserved keyspace.</exception>
    internal static async Task RequireApartAsync(
        IEnumerable<(string Name, ISetCache Cache, Func<string, string> RedisKey)> sets,
        IRedisConnector destination,
        string destinationPrefix,
        string reservedPrefix,
        TimeProvider time,
        Func<IServer, CancellationToken, Task<ServerGeneration?>> readIdentity,
        ILogger logger,
        CancellationToken cancellationToken,
        Func<IRedisConnector, CancellationToken, Task<string>>? readPrefix = null)
    {
        readPrefix ??= (connector, token) => MoveViews.VerifiedPrefixAsync(connector, string.Empty, "set cache", logger, token);
        var reserved = destinationPrefix + reservedPrefix;
        foreach (var (name, cache, redisKey) in sets)
        {
            if (BackingConnectorOf(cache) is not { } connector)
            {
                continue;
            }

            var same = ReferenceEquals(connector, destination);
            if (!same && !await ServerMatch.SharesBoundedAsync(connector, destination, time, readIdentity, cancellationToken).ConfigureAwait(false))
            {
                continue;
            }

            var prefix = (same ? destinationPrefix : await VerifiedPrefixOrNullAsync(connector, time, readPrefix, cancellationToken).ConfigureAwait(false))
                ?? throw Refusal(name, reservedPrefix, "its connection's key prefix cannot be read, and its server is not proved apart from the destination's");

            var known = prefix + FixedPrefix(redisKey);
            if (known.StartsWith(reserved, StringComparison.Ordinal) || reserved.StartsWith(known, StringComparison.Ordinal))
            {
                throw Refusal(name, reservedPrefix, "its keys can fall in it and its server is not proved apart from the destination's");
            }
        }
    }

    // What every key of the map starts with; nothing, when the map says nothing a key does not decide.
    private static string FixedPrefix(Func<string, string> redisKey)
    {
        string? common = null;
        foreach (var sample in SampleKeys)
        {
            string mapped;
            try
            {
                mapped = redisKey(sample);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // A map that refuses a key, or cannot take this one, tells nothing about the others.
                return string.Empty;
            }

            common = common is null ? mapped : common[..CommonLength(common, mapped)];
        }

        return common ?? string.Empty;
    }

    private static int CommonLength(string first, string second)
    {
        var length = 0;
        while (length < first.Length && length < second.Length && first[length] == second[length])
        {
            length++;
        }

        return length;
    }

    private static async Task<string?> VerifiedPrefixOrNullAsync(IRedisConnector connector, TimeProvider time, Func<IRedisConnector, CancellationToken, Task<string>> readPrefix, CancellationToken cancellationToken)
    {
        try
        {
            using var bound = new CancellationTokenSource(ServerMatch.DefaultProbeBound, time);
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, bound.Token);
            var token = linked.Token;
            return await Task.Run(
                async () =>
                {
                    await connector.ConnectAsync(token).AsTask().WaitAsync(token).ConfigureAwait(false);
                    return await readPrefix(connector, token).ConfigureAwait(false);
                },
                token).WaitAsync(token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }

    private static InvalidOperationException Refusal(string name, string reservedPrefix, string why) =>
        new($"Set cache '{name}' can reach '{reservedPrefix}', the keyspace the stack's stream maintainer on the destination keeps its lock and quarantine hashes in: {why}. Serve the set on a Redis server of its own, or on a database of another index, or give its connector a key prefix the router can read and a key map whose keys do not start with the destination's prefix and '{reservedPrefix}'.");
}
