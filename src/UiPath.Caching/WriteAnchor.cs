namespace UiPath.Caching;

/// <summary>
/// The monotonic anchor of a deadline that a framed write holds: a <see cref="TimeProvider.GetTimestamp"/> reading taken before the UTC reading
/// that made or validated the deadline, and the life the deadline had at that UTC reading. A send counts the life left on both clocks, so a UTC
/// clock set back after the capture adds nothing. Default is no anchor.
/// </summary>
internal readonly record struct WriteAnchor(long Stamp, TimeSpan Life)
{
    public bool IsSet => Life > TimeSpan.Zero;

    /// <summary>Validates an instant from one UTC reading, taken after the timestamp: the remainder and its anchor. <see cref="TimeSpan.MaxValue"/> and no anchor for <see cref="DateTimeOffset.MaxValue"/>, which reads no clock; null and no anchor for a remainder that is not positive.</summary>
    public static TimeSpan? Validate(TimeProvider clock, DateTimeOffset deadline, out WriteAnchor anchor)
    {
        anchor = default;
        if (deadline == DateTimeOffset.MaxValue)
        {
            return TimeSpan.MaxValue;
        }

        var stamp = clock.GetTimestamp();
        var remaining = deadline - clock.GetUtcNow();
        if (remaining <= TimeSpan.Zero)
        {
            return null;
        }

        anchor = new WriteAnchor(stamp, remaining);
        return remaining;
    }

    /// <summary>Makes the deadline of a duration: the timestamp, then the one UTC reading that makes it. "Never" takes no anchor and reads no clock.</summary>
    public static WriteAnchor Capture(TimeProvider clock, TimeSpan lifetime, out DateTimeOffset deadline)
    {
        if (lifetime == TimeSpan.MaxValue)
        {
            deadline = DateTimeOffset.MaxValue;
            return default;
        }

        var stamp = clock.GetTimestamp();
        deadline = clock.ToDateTimeOffset(lifetime);
        return deadline == DateTimeOffset.MaxValue || lifetime <= TimeSpan.Zero ? default : new WriteAnchor(stamp, lifetime);
    }

    /// <summary>The logical life left of <paramref name="deadline"/>, from one timestamp and one UTC reading: the smaller of the UTC remainder and the anchored life less the monotonic time since. Without an anchor, the UTC remainder alone.</summary>
    public TimeSpan Left(TimeProvider clock, DateTimeOffset deadline)
    {
        if (deadline == DateTimeOffset.MaxValue)
        {
            return TimeSpan.MaxValue;
        }

        if (!IsSet)
        {
            return deadline - clock.GetUtcNow();
        }

        var anchored = Life - clock.GetElapsedTime(Stamp);
        var byUtc = deadline - clock.GetUtcNow();
        return byUtc < anchored ? byUtc : anchored;
    }
}
