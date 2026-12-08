using StackExchange.Redis;

namespace UiPath.Caching.KeyMove;

/// <summary>The timings and hooks of an instance promotion unit.</summary>
/// <param name="FenceTtl">The life of a fence the capture creates or refreshes, and of the fence a publish leaves.</param>
/// <param name="CaptureToSnapshotMax">The longest time from before the capture to the snapshot reply, on the injected clock.</param>
/// <param name="Changes">Connection changes on either instance; a change since the capture abandons the unit before its next effect.</param>
/// <param name="ReplicaWait">The optional replica wait after a publish and after a delete, before the witness. Its answer and its failures never stop the unit.</param>
internal sealed record InstancePromotionOptions(
    TimeSpan FenceTtl,
    TimeSpan CaptureToSnapshotMax,
    ConnectionChanges? Changes = null,
    Func<RecordSide, RedisKey, CancellationToken, Task>? ReplicaWait = null)
{
    internal long FenceTtlMilliseconds { get; } = FenceTtl >= TimeSpan.FromMilliseconds(1)
        ? (long)FenceTtl.TotalMilliseconds
        : throw new ArgumentOutOfRangeException(nameof(FenceTtl), FenceTtl, "A fence lives at least 1 ms.");

    /// <summary><see cref="ReplicaWait"/> as a step's wait that always goes on: a promotion never stops on its answer or its failure.</summary>
    internal IReplicaWait? OptionalWait => ReplicaWait is { } wait ? new OptionalReplicaWait(wait) : null;
}
