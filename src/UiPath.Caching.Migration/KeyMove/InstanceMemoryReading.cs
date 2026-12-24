namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceMemoryReading(RecordSide Side, DateTimeOffset At, PrimaryMemory Memory, int? ConnectedReplicas = 0, bool? AppendOnly = null)
{
    /// <summary>The replicas the primary is to have; null when nothing says.</summary>
    public int? ExpectedReplicas { get; init; }

    public bool ExpectedFromSettings { get; init; }

    public long? DatasetBytes { get; init; }

    public long? DatasetKeys { get; init; }
}
