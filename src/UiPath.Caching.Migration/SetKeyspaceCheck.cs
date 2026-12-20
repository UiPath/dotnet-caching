namespace UiPath.Caching.Migration;

/// <summary>
/// The start check for the Redis set caches no move touches. The router never maps their keys and a set call cannot be told apart from another by its key, so the start refuses them unless the operator asserts that the destination is isolated from the application.
/// The assertion is never proved: a configuration check (see <see cref="ConfiguredEndPoints"/>) can only refuse it, when the set's connector is configured with an endpoint of the destination's. Nothing is inferred from key prefixes or key maps.
/// </summary>
internal static class SetKeyspaceCheck
{
    /// <summary>The Redis connector <paramref name="cache"/> stores through: its own, or the one beneath a memory tier. Null for a cache with no Redis behind it.</summary>
    internal static IRedisConnector? BackingConnectorOf(ISetCache cache)
    {
        while (cache is MultilayerSetCache layered)
        {
            cache = layered.Inner;
        }

        return cache is RedisSetCache redis ? redis.BackingConnector : null;
    }

    /// <summary>
    /// Throws when a Redis-backed set of <paramref name="sets"/> may reach the destination: without the operator's assertion that the destination is isolated from the application, with it, only when the set's connector lists an endpoint of the destination's. Sets with no Redis behind them are never checked.
    /// </summary>
    /// <exception cref="InvalidOperationException">A set can reach the destination.</exception>
    internal static void RequireIsolated(
        IEnumerable<(string Name, ISetCache Cache)> sets,
        bool destinationIsolated,
        IRedisConnector destination,
        IRedisConnector? application = null)
    {
        var redisSets = new List<(string Name, IRedisConnector Connector)>();
        foreach (var (name, cache) in sets)
        {
            if (BackingConnectorOf(cache) is { } connector)
            {
                redisSets.Add((name, connector));
            }
        }

        if (redisSets.Count > 0 && !destinationIsolated)
        {
            throw new InvalidOperationException($"Set cache '{redisSets[0].Name}' is a Redis set cache no move touches, and the instance move's destination holds the stack's stream maintainer's lock and quarantine hashes, where a set call is never checked against them. Serve the set from a Redis server that is not the destination's and set InstanceMove:DestinationIsolated (InstanceMoveOptions.DestinationIsolated) to assert that the destination is isolated from the application, or the router stays on its source.");
        }

        // Any Redis set that needs the assertion needs the application's own connector to differ from the destination as well, maintainer or none.
        if (redisSets.Count > 0 && application is not null && ConfiguredEndPoints.Share(application, destination))
        {
            throw new InvalidOperationException("The destination connector is configured with an endpoint of the application's connector, though DestinationIsolated says the destination is isolated from the application. Point Destination at another Redis server than the application's.");
        }

        foreach (var (name, connector) in redisSets)
        {
            if (ConfiguredEndPoints.Share(connector, destination))
            {
                throw new InvalidOperationException($"Set cache '{name}' reaches the instance move's destination, though DestinationIsolated says the destination is isolated from the application. Serve the set from another Redis server than the destination's.");
            }
        }
    }
}