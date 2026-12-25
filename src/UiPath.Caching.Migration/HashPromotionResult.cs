namespace UiPath.Caching.Migration;

internal readonly record struct HashPromotionResult<T>(HashPromotionStatus Status, HashRead<T> Read)
    where T : class
{
    /// <summary>The source, which no read can serve, was deleted, or its delete got no answer.</summary>
    public bool Cleared { get; init; }

    public static HashPromotionResult<T> Of(HashPromotionStatus status, ReadOutcome kind = ReadOutcome.Absent) => new(status, HashRead<T>.Of(kind));

    public static HashPromotionResult<T> Of(HashPromotionStatus status, HashRead<T> read) => new(status, read);
}
