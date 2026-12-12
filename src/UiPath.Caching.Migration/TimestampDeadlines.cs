namespace UiPath.Caching.Migration;

internal static class TimestampDeadlines
{
    extension(TimeProvider clock)
    {
        /// <summary>The timestamp <paramref name="span"/> from now on the clock's monotonic scale, saturating.</summary>
        public long After(TimeSpan span)
        {
            var now = clock.GetTimestamp();
            var ticks = span.TotalSeconds * clock.TimestampFrequency;
            return ticks >= long.MaxValue - now ? long.MaxValue : now + (long)ticks;
        }

        /// <summary>The time left until <paramref name="deadline"/>, negative once it has passed.</summary>
        public TimeSpan Until(long deadline) => clock.GetElapsedTime(clock.GetTimestamp(), deadline);
    }
}
