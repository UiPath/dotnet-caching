namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceMovePreflight(IReadOnlyList<PreflightFailure> Failures, IReadOnlyList<InstancePrimaryReading> Primaries)
{
    public PreflightResult ToResult() => new(Failures);
}
