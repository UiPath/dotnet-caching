using StackExchange.Redis;
using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>A physically live copy whose logical life has ended. A candidate is never a cache hit.</summary>
internal sealed record SourceStaleCandidate<T>(T? Value, DateTimeOffset FreshUntil, DateTimeOffset PhysicalUntil)
    where T : class
{
    public byte[]? MoveToken { get; init; }

    public MoveSide MoveSide { get; init; }

    // An absent observation is separate from an observed absent Redis key.
    public RedisValue? MoveFence { get; init; }

    public string? MoveIdentity { get; init; }

    public static PathRead<T> Interpret(PathRead<T> read, SourceValidity validity, DateTimeOffset now, bool allowStale)
    {
        var expires = validity.FreshUntil;
        if (validity.PhysicalUntil is { } physical && (expires is null || physical < expires))
        {
            expires = physical;
        }

        if (expires is null || expires > now)
        {
            return read with { Expiration = expires };
        }

        var miss = PathRead<T>.Of(ReadOutcome.Absent);
        return allowStale && validity.FreshUntil is { } fresh && validity.PhysicalUntil is { } until && now < until
            ? miss with { Stale = new SourceStaleCandidate<T>(read.Value, fresh, until) }
            : miss;
    }

    public bool CanServe(CachePolicy policy, DateTimeOffset now) =>
        now < PhysicalUntil && now - FreshUntil < StaleCopy.MaxAge(policy);
}
