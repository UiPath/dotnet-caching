namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceMovePreflight(IReadOnlyList<PreflightFailure> Failures, IReadOnlyList<InstanceMemoryReading> Memory)
{
    public PreflightResult ToResult() => new(Failures, [.. Memory.Select(reading => reading.Memory)]);
}
