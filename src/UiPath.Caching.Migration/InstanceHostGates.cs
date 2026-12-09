using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>What the router reads for an instance move's gates: the source's node hash, the gate settings and the streams of the moved groups.</summary>
/// <param name="DestinationPubSubOptIn">The application's opt-in to Pub/Sub invalidation on the destination when the source runs Streams.</param>
internal sealed record InstanceHostGates(IAdvertSource SourceAdverts, string NodeListKey, InstanceMoveGateSettings Settings, bool DestinationPubSubOptIn, InstanceStreams Streams)
{
    /// <summary>The router's own cutover records of the moved groups, as the destination's logical keys.</summary>
    public IReadOnlySet<string> RouterRecords { get; init; } = new HashSet<string>(StringComparer.Ordinal);
}
