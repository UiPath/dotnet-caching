namespace UiPath.Caching.Migration;

/// <summary>What the mover did with one key.</summary>
internal readonly record struct MoveResult(bool Moved, bool Drained, string? SkipReason, long Bytes = 0)
{
    /// <summary>The skip reason of a key the runner no longer owned: not counted, and the pass stops, since the next owner takes the key.</summary>
    public const string OwnershipLost = "ownership_lost";

    /// <summary>The skip reason of a key that has no way back: it is not accepted, so a pass that finds one is no pass.</summary>
    public const string NoReverse = "no_reverse";

    public static MoveResult Done => new(true, false, null);

    public static MoveResult Drain => new(false, true, null);

    public static MoveResult Skip(string reason) => new(false, false, reason);
}
