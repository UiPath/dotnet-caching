using System.Runtime.CompilerServices;

namespace UiPath.Caching;

/// <summary>Argument validation for the per-call <c>expiration</c> on the write surface.</summary>
/// <remarks>
/// A duration that is not positive, or a deadline that has already passed, cannot be honored and is rejected. <see cref="TimeSpan.MaxValue"/> and <see cref="DateTimeOffset.MaxValue"/> stay valid inputs: the providers read them as no TTL.
/// <see cref="NullCache"/> and its siblings read no argument at all, so they never throw on a value they do not look at.
/// </remarks>
public static class CacheExpiration
{
    /// <summary>Returns <paramref name="expiration"/>, or throws if it is not a positive duration.</summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="expiration"/> is zero or negative.</exception>
    public static TimeSpan ThrowIfNotPositive(TimeSpan expiration, [CallerArgumentExpression(nameof(expiration))] string? paramName = null)
    {
        if (expiration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                paramName,
                expiration,
                "The cache expiration must be a positive duration. To inherit the policy's DistributedExpiration or the cache default, call the overload without an expiration argument.");
        }

        return expiration;
    }

    /// <summary>Returns <paramref name="expiration"/>, or throws if it is not later than <paramref name="now"/>.</summary>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="expiration"/> is at or before <paramref name="now"/>.</exception>
    public static DateTimeOffset ThrowIfNotFuture(DateTimeOffset expiration, DateTimeOffset now, [CallerArgumentExpression(nameof(expiration))] string? paramName = null)
    {
        if (expiration <= now)
        {
            throw new ArgumentOutOfRangeException(
                paramName,
                expiration,
                "The cache expiration must be later than the cache's current time. To inherit the policy's DistributedExpiration or the cache default, call the overload without an expiration argument.");
        }

        return expiration;
    }

    /// <summary>Validates a caller deadline against <paramref name="now"/> and returns it as a duration from <paramref name="now"/>.</summary>
    /// <remarks><see cref="DateTimeOffset.MaxValue"/> maps to <see cref="TimeSpan.MaxValue"/>, so the "no TTL" sentinel survives the round trip.</remarks>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="expiration"/> is at or before <paramref name="now"/>.</exception>
    public static TimeSpan ToDuration(DateTimeOffset expiration, DateTimeOffset now, [CallerArgumentExpression(nameof(expiration))] string? paramName = null) =>
        ThrowIfNotFuture(expiration, now, paramName) == DateTimeOffset.MaxValue ? TimeSpan.MaxValue : expiration - now;
}
