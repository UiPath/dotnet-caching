namespace UiPath.Caching.Migration.KeyMove;

/// <summary>How many primaries a durability probe reads at once, the attempts and WAIT timeout of each probe write and the life of the probe key.</summary>
internal sealed record InstanceDurabilityProbeOptions
{
    public int Concurrency { get; init; } = 8;

    public int Attempts { get; init; } = 3;

    public TimeSpan Wait { get; init; } = TimeSpan.FromMilliseconds(300);

    public TimeSpan KeyLife { get; init; } = TimeSpan.FromMinutes(1);
}
