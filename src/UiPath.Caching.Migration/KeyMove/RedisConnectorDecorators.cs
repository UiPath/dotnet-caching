using System.Net;

namespace UiPath.Caching.Migration.KeyMove;

internal static class RedisConnectorDecorators
{
    internal const int MaxDepth = 16;
    private const int DefaultPort = 6379;
    private const int DefaultSslPort = 6380;

    /// <summary>A copy of the options the move opens its connections from: those the library connector under any wrappers is configured with, as for the connector unwrapped.</summary>
    /// <remarks>Configured options with no endpoints mean a factory supplied them, and nothing could connect with those, so the options the live connection was made with are used then, as they are for a connector that is not a library connector.</remarks>
    internal static async Task<ConfigurationOptions> ConfigurationOfAsync(IRedisConnector connector, CancellationToken cancellationToken)
    {
        var configured = Library(connector) is { } redis
            ? (await redis.CreateConfigurationAsync(cancellationToken).ConfigureAwait(false)).Clone()
            : null;
        return Resolve(configured, connector.Database.Multiplexer.Configuration);
    }

    /// <summary>The configured options when they have endpoints, else the options the live configuration string holds.</summary>
    /// <exception cref="InvalidOperationException">The configured endpoints differ from those of the live connection.</exception>
    internal static ConfigurationOptions Resolve(ConfigurationOptions? configured, string live)
    {
        var parsed = ConfigurationOptions.Parse(live);
        if (configured is not { EndPoints.Count: > 0 })
        {
            return parsed;
        }

        if (!Normalized(configured).SetEquals(Normalized(parsed)))
        {
            throw new InvalidOperationException("The connector's connection factory changed the endpoints it was configured with, so the move cannot reuse its configuration, and it refuses to open connections to a different server than the connector uses.");
        }

        return configured;
    }

    // An endpoint written with no port has port 0 in parsed options, and the connection string of a live multiplexer shows the default port StackExchange.Redis gave it.
    internal static HashSet<string> Normalized(ConfigurationOptions options) => options.EndPoints
        .Select(endpoint => endpoint switch
        {
            DnsEndPoint dns => $"{dns.Host.ToUpperInvariant()}:{PortOf(dns.Port, options.Ssl)}",
            IPEndPoint ip => $"{ip.Address.ToString().ToUpperInvariant()}:{PortOf(ip.Port, options.Ssl)}",
            _ => endpoint.ToString()!,
        })
        .ToHashSet(StringComparer.Ordinal);

    internal static int PortOf(int port, bool ssl) => port != 0 ? port : ssl ? DefaultSslPort : DefaultPort;

    /// <summary>The factory a move topology opens its connections' options from, or null when the connector is not a library connector; it resolves as <see cref="ConfigurationOfAsync"/> does.</summary>
    internal static Func<CancellationToken, ValueTask<ConfigurationOptions>>? ConfigurationFactory(IRedisConnector connector) => Library(connector) is null
        ? null
        : cancellationToken => new ValueTask<ConfigurationOptions>(ConfigurationOfAsync(connector, cancellationToken));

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
