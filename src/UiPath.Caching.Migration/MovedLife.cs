namespace UiPath.Caching.Migration;

/// <summary>The life a moved value may have: "no expiry" and "expired" are two answers, never one number.</summary>
/// <param name="TtlMs">-1 for no expiry, else a count of at least 1 ms; meaningless when <paramref name="Expired"/>.</param>
internal readonly record struct MovedLife(bool Expired, long TtlMs)
{
    private static readonly MovedLife Over = new(true, 0);

    /// <summary>The life of <paramref name="decoded"/> on a key with <paramref name="keyTtlMs"/> left (negative: no expiry) at <paramref name="at"/> (L1 to L5).</summary>
    public static MovedLife Of<T>(long keyTtlMs, DateTimeOffset at, in Decoded<T> decoded)
        where T : class
    {
        // L1: a plain value or a frame without a window keeps the key's TTL, and no expiry stays no expiry.
        if (decoded.StaleWindow is not { } window)
        {
            return new(false, keyTtlMs < 0 ? -1 : keyTtlMs);
        }

        if (decoded.PhysicalUntil is not null && decoded.ExpiresAt is { } exact)
        {
            var freshLife = (long)Math.Floor((exact - at).TotalMilliseconds);
            var remaining = Math.Min(keyTtlMs, freshLife);
            return remaining < 1 ? Over : new MovedLife(false, remaining);
        }

        // L2, L4: a windowed frame on a key with no expiry is never fresh.
        if (keyTtlMs < 0)
        {
            return Over;
        }

        // L3, L5: the key's TTL less the window, and no later than the frame expiration.
        var life = keyTtlMs - (long)Math.Ceiling(window.TotalMilliseconds);
        if (decoded.ExpiresAt is { } expiration && expiration != DateTimeOffset.MaxValue)
        {
            life = Math.Min(life, (long)Math.Floor((expiration - at).TotalMilliseconds));
        }

        return life < 1 ? Over : new(false, life);
    }
}
