namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The stored <see cref="ReplicaMode"/> of each side of one application.</summary>
internal interface IReplicaModes
{
    Task<ReplicaMode?> ReadAsync(RecordSide side, CancellationToken cancellationToken);

    /// <summary>Writes the mode only while the stored one is still <paramref name="replaces"/>; null expects no mode.</summary>
    Task<bool> SwapAsync(RecordSide side, ReplicaMode mode, ReplicaMode? replaces, ReplicaModeClaim claim, CancellationToken cancellationToken);

    /// <summary>Removes both modes while the destination's claim shows no open instance move; false when they stay.</summary>
    Task<bool> ClearAsync(CancellationToken cancellationToken);
}
