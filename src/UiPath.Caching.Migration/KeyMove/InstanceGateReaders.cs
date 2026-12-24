namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceGateReaders(
    ClaimStore SourceClaim,
    ClaimStore DestinationClaim,
    Func<IStateReader> SourceState,
    IStateReader DestinationState,
    IAdvertSource DestinationAdverts,
    IReadOnlyList<KeyMoveCache> Caches,
    Func<string, RecordSide, CancellationToken, Task<InstanceWaitProof?>> WaitProof)
{
    public Func<string, StateRecord, CancellationToken, Task<InstanceCanaryEvidence?>>? ReadCanary { get; init; }

    public Func<string, RecordSide, ServerGeneration?, CancellationToken, Task<InstanceDurabilityReading?>>? StartWait { get; init; }

    public ReplicaRules? ReplicaModes { get; init; }
}
