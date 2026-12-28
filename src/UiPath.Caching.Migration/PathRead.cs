using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal readonly record struct PathRead<T>(ReadOutcome Kind, T? Value, DateTimeOffset? Expiration, bool Uncached = false)
    where T : class
{
    public SourceStaleCandidate<T>? Stale { get; init; }

    /// <summary>What a miss of an instance move saw of the two copies; null for a hit and for a read of one copy.</summary>
    public FillEvidence? Evidence { get; init; }

    /// <summary>A miss that is the answer: the entry holds a cached null, so a union read stops there and never falls back to an older value.</summary>
    public bool Stops { get; init; }

    /// <summary>A miss that a union read may still answer from the next side.</summary>
    public bool FallsThrough => Kind == ReadOutcome.Absent && !Stops;

    public static PathRead<T> Of(ReadOutcome kind) => new(kind, null, null);
}
