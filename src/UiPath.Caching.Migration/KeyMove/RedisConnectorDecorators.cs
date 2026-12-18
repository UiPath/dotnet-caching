namespace UiPath.Caching.Migration.KeyMove;

internal static class RedisConnectorDecorators
{
    internal const int MaxDepth = 16;

    /// <summary>A copy of the options the move opens its connections from: those the library connector under any wrappers is configured with, or else those the live connection was made with.</summary>
    internal static async Task<ConfigurationOptions> ConfigurationOfAsync(IRedisConnector connector, CancellationToken cancellationToken) => Configured(connector) is { } redis
        ? (await redis.CreateConfigurationAsync(cancellationToken).ConfigureAwait(false)).Clone()
        : ConfigurationOptions.Parse(connector.Database.Multiplexer.Configuration);

    /// <summary>The library connector under any wrappers whose configured options the connection was made with, or null. A connection factory decides endpoints, TLS and credentials itself, so for it the live configuration is the better source.</summary>
    internal static RedisConnector? Configured(IRedisConnector connector) => Library(connector) is { HasConnectionFactory: false } redis ? redis : null;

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
