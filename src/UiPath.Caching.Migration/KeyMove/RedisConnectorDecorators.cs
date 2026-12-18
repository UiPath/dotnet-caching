namespace UiPath.Caching.Migration.KeyMove;

internal static class RedisConnectorDecorators
{
    internal const int MaxDepth = 16;

    /// <summary>A copy of the options the move opens its connections from: those the library connector under any wrappers is configured with, or those the live connection was made with.</summary>
    /// <remarks>A connector given a connection factory and no connection string has configured options with no endpoints, so those of the live connection are added; its credentials and other settings stay.</remarks>
    internal static async Task<ConfigurationOptions> ConfigurationOfAsync(IRedisConnector connector, CancellationToken cancellationToken)
    {
        var live = connector.Database.Multiplexer.Configuration;
        if (Library(connector) is not { } redis)
        {
            return ConfigurationOptions.Parse(live);
        }

        var configuration = (await redis.CreateConfigurationAsync(cancellationToken).ConfigureAwait(false)).Clone();
        if (configuration.EndPoints.Count == 0)
        {
            foreach (var endpoint in ConfigurationOptions.Parse(live).EndPoints)
            {
                configuration.EndPoints.Add(endpoint);
            }
        }

        return configuration;
    }

    /// <summary>The library connector under any wrappers that implement <see cref="IRedisConnectorDecorator"/>, or null when the innermost connector is not a <see cref="RedisConnector"/>.</summary>
    internal static RedisConnector? Library(IRedisConnector connector)
    {
        var current = connector;
        for (var depth = 0; ; depth++)
        {
            if (current is RedisConnector redis)
            {
                return redis;
            }

            if (current is not IRedisConnectorDecorator decorator)
            {
                return null;
            }

            if (depth >= MaxDepth)
            {
                throw new InvalidOperationException($"A connector is wrapped more than {MaxDepth} levels deep; its IRedisConnectorDecorator.Inner chain may loop.");
            }

            current = decorator.Inner ?? throw new InvalidOperationException($"{decorator.GetType().Name}.Inner is null.");
        }
    }
}
