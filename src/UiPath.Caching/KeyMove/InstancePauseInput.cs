namespace UiPath.Caching.KeyMove;

/// <summary>What the leader read in one pass for <see cref="InstanceMovePause"/>.</summary>
/// <param name="SrcGeneration">The source's process and replication identity, null when it could not be read.</param>
/// <param name="Rolled">The sides a witness saw rolled since the last pass.</param>
/// <param name="RepairPending">Whether a rolled key still waits for its repair.</param>
/// <param name="Src">The durability probe of the source, null when no durable cache needs it.</param>
internal sealed record InstancePauseInput(
    StateRecord State,
    ServerGeneration? SrcGeneration,
    ServerGeneration? DstGeneration,
    IReadOnlyCollection<RecordSide> Rolled,
    bool RepairPending,
    InstanceDurabilityReading? Src = null,
    InstanceDurabilityReading? Dst = null);
