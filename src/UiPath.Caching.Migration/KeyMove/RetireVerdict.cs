namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What the retire gate saw: no marker of the retiring generation is left, or how many the last complete pass met.</summary>
internal readonly record struct RetireVerdict(bool Clear, int Remaining, bool Complete = true, TimeSpan BlockedFor = default)
{
    public static RetireVerdict Done { get; } = new(true, 0);
}
