namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The tolerance of an instance move for failures of its servers; live, read on each leader pass.</summary>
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
