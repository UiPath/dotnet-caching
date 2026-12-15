namespace UiPath.Caching.Migration.KeyMove;

internal sealed record FlagVerdict(int Fresh, bool Missing, int? Min, int? Lowered, TimeSpan Confirmed)
{
    public static FlagVerdict None { get; } = new(0, false, null, null, TimeSpan.Zero);

    public bool AllAtLeast(int stage) => Fresh > 0 && !Missing && Min >= stage;
}
