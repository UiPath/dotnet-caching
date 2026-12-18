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
        return WithLiveConnection(configuration, live);
    }

    /// <summary>When the configured options have no endpoints, adds those of the live configuration and the connection settings the factory chose that the configured options leave at their default; credentials and any value set on the configured options stay.</summary>
    internal static ConfigurationOptions WithLiveConnection(ConfigurationOptions configuration, string live)
    {
        if (configuration.EndPoints.Count > 0)
        {
            return configuration;
        }

        var parsed = ConfigurationOptions.Parse(live);
        foreach (var endpoint in parsed.EndPoints)
        {
            configuration.EndPoints.Add(endpoint);
        }

        configuration.Ssl |= parsed.Ssl;
        configuration.SslHost ??= parsed.SslHost;
        configuration.SslProtocols ??= parsed.SslProtocols;
        configuration.ServiceName ??= parsed.ServiceName;
        configuration.DefaultDatabase ??= parsed.DefaultDatabase;
        if (configuration.Proxy == Proxy.None)
        {
            configuration.Proxy = parsed.Proxy;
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
