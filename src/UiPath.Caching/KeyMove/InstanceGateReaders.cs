namespace UiPath.Caching.KeyMove;

/// <param name="SourceState">The states on the source instance, where earlier moves of other groups left theirs, over its current connection.</param>
/// <param name="DestinationAdverts">The node adverts on the destination, the router's own connection.</param>
/// <param name="WaitProof">The replica wait proof of a group's side, from the leader's durability probe.</param>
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
}
