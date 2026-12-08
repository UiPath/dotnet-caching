namespace UiPath.Caching.KeyMove;

/// <summary>One durability probe of a side: whether a replica acknowledged a probe write on every primary, whether every append-only file is healthy, and the proof when both hold.</summary>
/// <param name="Reason">The first failure, such as <c>wait_unconfirmed:host:port</c>; null when both hold.</param>
internal sealed record InstanceDurabilityReading(RecordSide Side, DateTimeOffset At, bool WaitConfirmed, bool AppendOnly, string? Reason, InstanceWaitProof? Proof);
