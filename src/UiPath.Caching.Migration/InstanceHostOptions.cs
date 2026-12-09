using Microsoft.Extensions.Logging;
using UiPath.Caching.Broadcast;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration;

/// <summary>What the router gives its instance move host: the move, its own connector and read mode as the destination, the topics on each instance, and the application name of the claim.</summary>
internal sealed record InstanceHostOptions(InstanceMoveOptions Move, IRedisConnector Destination, RedisReadFrom DestinationReadFrom, string App, ITopicProvider DestinationTopics, ITopicProvider SourceTopics, ILogger Logger)
{
    /// <summary>The router connector's configured key prefix, which the destination's detected prefix must match; empty takes the detected one.</summary>
    public string DestinationPrefix { get; init; } = string.Empty;
}
