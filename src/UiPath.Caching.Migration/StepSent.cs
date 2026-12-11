namespace UiPath.Caching.Migration;

internal readonly record struct StepSent(long Code, WriteOutcome? Failed = null, string? Marker = null)
{
    public static StepSent NotSent => new(0, WriteOutcome.NotSent);

    public static StepSent Unknown => new(0, WriteOutcome.Unknown);
}
