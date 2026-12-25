namespace UiPath.Caching.Migration;

internal readonly record struct PromotionResult<T>(PromotionKind Kind, PathRead<T> Read = default, bool Readmitted = false, string? Reason = null, long Bytes = 0)
    where T : class
{
    public bool UnconfirmedDelete { get; init; }

    /// <summary>The source, which no read can serve, was deleted, or its delete got no answer.</summary>
    public bool Cleared { get; init; }

    public static PromotionResult<T> Of(PromotionKind kind, PathRead<T> read = default) => new(kind, read);

    public static PromotionResult<T> Of(PromotionKind kind, ReadOutcome outcome) => new(kind, PathRead<T>.Of(outcome));
}
