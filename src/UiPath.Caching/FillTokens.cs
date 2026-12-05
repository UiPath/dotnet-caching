namespace UiPath.Caching;

/// <summary>
/// The mark a fill token carries for a generation whose inner read failed (<see cref="IUnconfirmedMiss"/>): its value is kept locally only, under the
/// same watch. It rides in the token so that no frame grows.
/// </summary>
/// <remarks>Every token a watch gives, and <see cref="BackgroundWrites.Untracked"/>, lies in [-2^62, 2^62); a marked token is one of them with bit 62 flipped, so it lies outside.</remarks>
internal static class FillTokens
{
    private const long Unconfirmed = 1L << 62;

    /// <summary>The token with the mark; <see cref="BackgroundWrites"/> reads every token it takes through <see cref="WatchOf"/>.</summary>
    public static long MarkUnconfirmed(long token) => IsUnconfirmed(token) ? token : token ^ Unconfirmed;

    /// <summary>Whether the token carries the mark.</summary>
    public static bool IsUnconfirmed(long token) => token is >= Unconfirmed or < -Unconfirmed;

    /// <summary>The watch token itself, without the mark.</summary>
    public static long WatchOf(long token) => IsUnconfirmed(token) ? token ^ Unconfirmed : token;
}
