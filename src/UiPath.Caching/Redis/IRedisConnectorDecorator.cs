namespace UiPath.Caching.Redis;

/// <summary>A connector that wraps another implements this so the library can reach the configured connector underneath.</summary>
/// <remarks>An instance move opens its own connections from the configuration of the connector underneath, so credentials set by a configurator in code reach them through a wrapping connector, such as one that adds a key prefix. With a <c>ConnectionFactory</c> the move uses the configuration of the live connection instead, so credentials the factory sets only in code do not reach it.</remarks>
public interface IRedisConnectorDecorator
{
    /// <summary>The connector this one wraps.</summary>
    IRedisConnector Inner { get; }
}
