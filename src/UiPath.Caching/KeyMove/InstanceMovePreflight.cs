namespace UiPath.Caching.KeyMove;

internal sealed record InstanceMovePreflight(IReadOnlyList<PreflightFailure> Failures, IReadOnlyList<InstanceMemoryReading> Memory)
{
    public PreflightResult Result => new(Failures, [.. Memory.Select(reading => reading.Memory)]);
}
