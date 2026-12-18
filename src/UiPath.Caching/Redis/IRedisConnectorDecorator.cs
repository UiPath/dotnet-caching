namespace UiPath.Caching.Redis;

/// <summary>A connector that wraps another implements this so the library can reach the configured connector underneath.</summary>
/// <remarks>An instance move opens its own connections from the configuration of the connector underneath, so credentials set by a configurator in code reach them through a wrapping connector, such as one that adds a key prefix. Implement it only when the move may use the configured options of the wrapped connector. If its <c>ConnectionFactory</c> or an injected multiplexer factory changes endpoints, TLS or credentials, do not implement it; the move then uses the connection string of the live connection, as before.</remarks>
public interface IRedisConnectorDecorator
{
    /// <summary>The connector this one wraps.</summary>
    IRedisConnector Inner { get; }
}
