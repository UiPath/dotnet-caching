namespace UiPath.Caching.Migration.KeyMove;

internal static class RedisConnectorDecorators
{
    internal const int MaxDepth = 16;

    /// <summary>A copy of the options the move opens its connections from: those the library connector under any wrappers is configured with, as for the connector unwrapped.</summary>
    /// <remarks>Configured options with no endpoints mean a factory supplied them, and nothing could connect with those, so the options the live connection was made with are used then, as they are for a connector that is not a library connector.</remarks>
    internal static async Task<ConfigurationOptions> ConfigurationOfAsync(IRedisConnector connector, CancellationToken cancellationToken)
    {
        if (Library(connector) is { } redis)
        {
            var configured = (await redis.CreateConfigurationAsync(cancellationToken).ConfigureAwait(false)).Clone();
            if (configured.EndPoints.Count > 0)
            {
                return configured;
            }
        }

        return ConfigurationOptions.Parse(connector.Database.Multiplexer.Configuration);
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
