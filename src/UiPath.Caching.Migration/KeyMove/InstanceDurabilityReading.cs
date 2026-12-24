namespace UiPath.Caching.Migration.KeyMove;

/// <summary>One durability probe of a side: whether a replica acknowledged a probe write on every primary, whether every append-only file is healthy, and the proof when both hold.</summary>
internal sealed record InstanceDurabilityReading(RecordSide Side, DateTimeOffset At, bool WaitConfirmed, bool AppendOnly, string? Reason, InstanceWaitProof? Proof)
{
    /// <summary>The server the probe read; null when it read none.</summary>
    public ServerGeneration? Generation { get; init; }
}
