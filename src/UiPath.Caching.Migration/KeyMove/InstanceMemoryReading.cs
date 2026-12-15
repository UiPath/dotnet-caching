namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceMemoryReading(RecordSide Side, DateTimeOffset At, PrimaryMemory Memory, int ConnectedReplicas = 0, bool? AppendOnly = null)
{
    public long? DatasetBytes { get; init; }

    public long? DatasetKeys { get; init; }
}
