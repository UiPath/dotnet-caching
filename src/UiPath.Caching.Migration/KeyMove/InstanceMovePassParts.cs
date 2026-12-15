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

    public Func<string, bool> RepairPending { get; init; } = static _ => false;

    public InstanceDurabilityProbeOptions ProbeOptions { get; init; } = new();
}
