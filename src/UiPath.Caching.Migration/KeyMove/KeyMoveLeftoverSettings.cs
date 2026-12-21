namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What the key move start tolerates of standard keys that registered caches left behind, as bound from <c>KeyMove:Leftovers</c>; the default tolerates none.</summary>
internal sealed record KeyMoveLeftoverSettings
{
    /// <summary>The most distinct standard keys an inventory keeps to tell them apart, which is also the most any cap can allow.</summary>
    public const int TrackLimit = 100_000;

    /// <summary>The count cap: this many standard keys are tolerated whatever the size of the cache.</summary>
    public int MaxStandardKeys { get; init; }

    /// <summary>The percent cap, from 0 to 100, of the in-place keys the move will copy.</summary>
    public decimal MaxStandardPercent { get; init; }

    /// <summary>A key is tolerated only when it has a TTL, so it ends on its own.</summary>
    public bool RequireExpiry { get; init; } = true;

    /// <summary>The alert of a tolerated start lists the first 20 key names in sorted order; names may hold personal data.</summary>
    public bool LogKeyNames { get; init; }

    /// <summary>Either cap is above zero.</summary>
    public bool Tolerates => MaxStandardKeys > 0 || MaxStandardPercent > 0;

    public bool IsValid => MaxStandardKeys is >= 0 and <= TrackLimit && MaxStandardPercent is >= 0 and <= 100;

    /// <summary>The larger of the count cap and the percent of <paramref name="baseKeys"/> rounded down, never above <see cref="TrackLimit"/>.</summary>
    public long CapFor(long baseKeys) =>
        Math.Min(TrackLimit, Math.Max(MaxStandardKeys, (long)decimal.Floor(Math.Max(baseKeys, 0) * MaxStandardPercent / 100m)));
}
