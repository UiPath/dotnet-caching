namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What the leader read in one pass for <see cref="InstanceMovePause"/>.</summary>
internal sealed record InstancePauseInput(
    StateRecord State,
    ServerGeneration? SrcGeneration,
    ServerGeneration? DstGeneration,
    IReadOnlyCollection<RecordSide> Rolled,
    bool RepairPending,
    InstanceDurabilityReading? Src = null,
    InstanceDurabilityReading? Dst = null);
