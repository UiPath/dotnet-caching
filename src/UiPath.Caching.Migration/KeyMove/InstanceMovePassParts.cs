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

    /// <summary>What the leader does about a side whose writes wait for a replica while none answers; null leaves the side waiting.</summary>
    public Func<RecordSide, ReplicaAbsence>? Absence { get; init; }

    /// <summary>Whether the writes to a side wait for a replica.</summary>
    public Func<RecordSide, CancellationToken, Task<bool>> Waits { get; init; } = static (_, _) => Task.FromResult(false);

    /// <summary>Takes each durability reading this node's probes make.</summary>
    public Action<InstanceDurabilityReading>? ReadingTaken { get; init; }

    public Func<string, bool> RepairPending { get; init; } = static _ => false;

    public InstanceDurabilityProbeOptions ProbeOptions { get; init; } = new();

    /// <summary>How long a reading taken for a start is reused.</summary>
    public TimeSpan StartReadingLife { get; init; }
}
