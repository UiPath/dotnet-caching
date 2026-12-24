namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceMovePassParts(
    MovePlacement Placement,
    MoveScripts Scripts,
    IGenerationSource Generations,
    InstanceRollWatch Rolls,
    IAdmissionBaselines Baselines,
    Func<RecordSide, IStateTopology> Topology,
    Func<string, bool> Durable,
    Func<string, bool> HoldsLease,
    Func<string, InstanceMovePauseSettings> Settings,
    TimeProvider Time)
{
    public Action<KeyMoveAlert>? Alert { get; init; }

    /// <summary>The stored replica modes, which the pass stores again when a moving group finds none; null leaves them alone.</summary>
    public IReplicaModes? Modes { get; init; }

    /// <summary>Takes each durability reading this node's probes make.</summary>
    public Action<InstanceDurabilityReading>? ReadingTaken { get; init; }

    public Func<string, bool> RepairPending { get; init; } = static _ => false;

    public InstanceDurabilityProbeOptions ProbeOptions { get; init; } = new();

    /// <summary>How long a reading taken for a start is reused.</summary>
    public TimeSpan StartReadingLife { get; init; }
}
