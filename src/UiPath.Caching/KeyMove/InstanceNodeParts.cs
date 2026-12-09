namespace UiPath.Caching.KeyMove;

/// <summary>What the instance move host opened for the node: the placement and views over both instances, the host's own connections, their generations and each side's capabilities.</summary>
/// <param name="Rolls">The keys the host's witnesses saw rolled back, which the leader's pause reads each pass.</param>
/// <param name="SourceTopology">The layout of the source instance over the host's barrier connection, for the durability probe.</param>
internal sealed record InstanceNodeParts(
    MovePlacement Placement,
    MoveViews Views,
    SideConnections Connections,
    IGenerationSource Generations,
    SideCapabilities Source,
    SideCapabilities Destination,
    InstanceRollWatch Rolls,
    IStateTopology SourceTopology,
    IStateTopology DestinationTopology)
{
    /// <summary>The parts of the leader's mover; null runs no mover.</summary>
    public InstanceMoverParts? Movers { get; init; }

    /// <summary>The streams of each group; null retires none.</summary>
    public InstanceStreamParts? Streams { get; init; }

    /// <summary>What the host knows of the gates; null leaves the node without gate inputs.</summary>
    public InstanceGateParts? Gates { get; init; }
}
