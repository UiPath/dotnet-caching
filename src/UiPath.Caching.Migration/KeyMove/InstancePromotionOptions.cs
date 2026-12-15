namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The timings and hooks of an instance promotion unit.</summary>
internal sealed record InstancePromotionOptions(
    TimeSpan FenceTtl,
    TimeSpan CaptureToSnapshotMax,
    ConnectionChanges? Changes = null,
    Func<RecordSide, RedisKey, CancellationToken, Task>? ReplicaWait = null)
{
    /// <summary>The default of <see cref="MaxHashFields"/>, the default most fields of a moving hash cache.</summary>
    internal const int DefaultMaxHashFields = 4096;

    /// <summary>The longest time from before a capture to its snapshot reply that a node allows.</summary>
    internal static readonly TimeSpan DefaultCaptureToSnapshotMax = TimeSpan.FromMilliseconds(500);

    internal long FenceTtlMilliseconds { get; } = FenceTtl >= TimeSpan.FromMilliseconds(1)
        ? (long)FenceTtl.TotalMilliseconds
        : throw new ArgumentOutOfRangeException(nameof(FenceTtl), FenceTtl, "A fence lives at least 1 ms.");

    /// <summary>The most fields a hash may have to be copied; a larger one stays on its side and fails the pass.</summary>
    internal int MaxHashFields { get; init; } = DefaultMaxHashFields;

    /// <summary>Receives the bytes of each value a promotion wrote to its target.</summary>
    internal Action<long>? Published { get; init; }

    /// <summary><see cref="ReplicaWait"/> as a step's wait that always goes on: a promotion never stops on its answer or its failure.</summary>
    internal IReplicaWait? OptionalWait => ReplicaWait is { } wait ? new OptionalReplicaWait(wait) : null;
}
