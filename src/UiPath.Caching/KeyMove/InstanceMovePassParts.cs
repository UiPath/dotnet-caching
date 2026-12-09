namespace UiPath.Caching.KeyMove;

/// <param name="Scripts">The state scripts on the destination, which hold the group's state.</param>
/// <param name="Topology">The layout of each instance, for the durability probe.</param>
/// <param name="Durable">True for a group with a cache whose writes wait for replicas, the only groups probed.</param>
/// <param name="RepairPending">True while rolled keys of the group wait for their repair; a hold on a roll stays until then.</param>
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
