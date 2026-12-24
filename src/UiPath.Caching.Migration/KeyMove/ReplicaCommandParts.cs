namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What the operator command on a side's replica mode reads and writes, on the destination of an instance move.</summary>
internal sealed record ReplicaCommandParts(
    IReplicaModes Modes,
    Func<string, CancellationToken, Task<ClaimValue?>> ReadClaim,
    IReadOnlyList<string> Groups,
    IReadOnlyList<KeyMoveCache> Caches,
    Action<KeyMoveAlert>? Alert);
