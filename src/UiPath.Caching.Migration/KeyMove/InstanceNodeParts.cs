namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What the instance move host opened for the node: the placement and views over both instances, the host's own connections, their generations and each side's capabilities.</summary>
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

    /// <summary>For tests: wraps the store of the replica modes; null uses it as it is.</summary>
    public Func<IReplicaModes, IReplicaModes>? Modes { get; init; }

    /// <summary>Takes each durability reading of the leader's probes; null drops them.</summary>
    public Action<InstanceDurabilityReading>? ReadingTaken { get; init; }

    /// <summary>What the host knows of the gates; null leaves the node without gate inputs.</summary>
    public InstanceGateParts? Gates { get; init; }

    /// <summary>What the node's writes to <paramref name="side"/> run on until it restarts.</summary>
    public SideCapabilities CapabilitiesOf(RecordSide side) => side == RecordSide.Src ? Source : Destination;
}
