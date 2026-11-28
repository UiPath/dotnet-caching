namespace UiPath.Caching.Migration;

internal static class TimestampDeadlines
{
    /// <summary>The timestamp <paramref name="span"/> from now on the clock's monotonic scale, saturating.</summary>
    public static long After(this TimeProvider clock, TimeSpan span)
    {
        var now = clock.GetTimestamp();
        var ticks = span.TotalSeconds * clock.TimestampFrequency;
        return ticks >= long.MaxValue - now ? long.MaxValue : now + (long)ticks;
    }

    /// <summary>The time left until <paramref name="deadline"/>, negative once it has passed.</summary>
    public static TimeSpan Until(this TimeProvider clock, long deadline) => clock.GetElapsedTime(clock.GetTimestamp(), deadline);
}
