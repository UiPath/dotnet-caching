namespace UiPath.Caching.KeyMove;

/// <summary>The tolerance of an instance move for failures of its servers; live, read with the stage value.</summary>
/// <param name="FailureLimit">The failures within <paramref name="FailureWindow"/> after which the group stays on hold until an operator resumes it.</param>
/// <param name="ResumeSoak">The quiet time after the last failure and repair before a failure hold lifts by itself.</param>
/// <param name="HoldAlertAfter">The time on an automatic hold after which the leader raises an operator alert.</param>
/// <param name="MaxReadingAge">The age after which a durability reading says nothing about its side.</param>
internal sealed record InstanceMovePauseSettings(
    int FailureLimit = 3,
    TimeSpan? FailureWindow = null,
    TimeSpan? ResumeSoak = null,
    TimeSpan? HoldAlertAfter = null,
    TimeSpan? MaxReadingAge = null)
{
    public int FailureLimit { get; } = FailureLimit >= 1 ? FailureLimit : throw new ArgumentOutOfRangeException(nameof(FailureLimit), FailureLimit, null);

    public TimeSpan Window { get; } = Positive(FailureWindow ?? TimeSpan.FromHours(1), nameof(FailureWindow));

    public TimeSpan Soak { get; } = ResumeSoak is not { } soak || soak >= TimeSpan.Zero ? ResumeSoak ?? TimeSpan.FromMinutes(5) : throw new ArgumentOutOfRangeException(nameof(ResumeSoak), soak, null);

    public TimeSpan AlertAfter { get; } = Positive(HoldAlertAfter ?? TimeSpan.FromMinutes(30), nameof(HoldAlertAfter));

    public TimeSpan ReadingAge { get; } = Positive(MaxReadingAge ?? TimeSpan.FromMinutes(2), nameof(MaxReadingAge));

    private static TimeSpan Positive(TimeSpan value, string name) => value > TimeSpan.Zero ? value : throw new ArgumentOutOfRangeException(name, value, null);
}
