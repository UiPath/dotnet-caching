using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>What the router reads for an instance move's gates: the source's node hash, the gate settings and the streams of the moved groups.</summary>
internal sealed record InstanceHostGates(IAdvertSource SourceAdverts, string NodeListKey, InstanceMoveGateSettings Settings, bool DestinationPubSubOptIn, InstanceStreams Streams)
{
    /// <inheritdoc cref="InstanceMoveGateInput.OwnNode"/>
    public string? OwnNode { get; init; }

    /// <summary>The keys of the maintainer that runs on the source, which the source may hold beside its data.</summary>
    public MaintainerKeys? SourceMaintainer { get; init; }

    /// <summary>The keys of the maintainer that runs on the destination: the application's own, or the router stack's on a named destination.</summary>
    public MaintainerKeys? DestinationMaintainer { get; init; }

    /// <summary>The keys of the application's own maintainer, from the application's options. A source may hold its lock from the time the application ran there, whichever maintainer sweeps the source now.</summary>
    public MaintainerKeys? ApplicationMaintainer { get; init; }

    /// <summary>The router's own cutover records of the moved groups, as the destination's logical keys.</summary>
    public IReadOnlyDictionary<string, RedisType> RouterRecords { get; init; } = new Dictionary<string, RedisType>(StringComparer.Ordinal);

    /// <summary>Whether a name is the acknowledgements of some group of the router's scope, registered or not.</summary>
    public Func<string, bool>? RouterAckName { get; init; }

    /// <summary>The router's cutover records of its groups outside the move. They go through the library connection too, so they exist only on the destination.</summary>
    public IReadOnlyDictionary<string, RedisType> DestinationOnlyRecords { get; init; } = new Dictionary<string, RedisType>(StringComparer.Ordinal);
}
