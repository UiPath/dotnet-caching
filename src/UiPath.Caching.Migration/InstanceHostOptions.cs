using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>What the router gives its instance move host: the move, its own connector and read mode as the destination, the topics on each instance, and the application name of the claim.</summary>
internal sealed record InstanceHostOptions(InstanceMoveSpec Move, IRedisConnector Destination, RedisReadFrom DestinationReadFrom, string App, ITopicProvider DestinationTopics, ITopicProvider SourceTopics, ILogger Logger)
{
    /// <summary>The router connector's configured key prefix, which the destination's detected prefix must match; empty takes the detected one.</summary>
    public string DestinationPrefix { get; init; } = string.Empty;

    /// <summary>The facts of the move's gates; null leaves the node without gate inputs.</summary>
    public InstanceHostGates? Gates { get; init; }

    /// <summary>The destination stream maintainer's configured search pattern; null derives it from the stream keys.</summary>
    public string? DestinationStreamPattern { get; init; }

    /// <summary>True when <see cref="DestinationStreamPattern"/> was derived from the maintainer's key strategy: it is read before the connection prefix, where a written pattern is read after it.</summary>
    public bool DestinationStreamPatternDerived { get; init; }

    /// <summary>True when the destination's layered caches clear their local entries after a broadcast reconnect.</summary>
    public bool DestinationClearsOnGap { get; init; }
}
