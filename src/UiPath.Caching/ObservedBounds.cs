namespace UiPath.Caching;

/// <summary>The two bounds an anchored judgment of a frame with a window hands on, as timestamps of the cache's monotonic clock; default when the value was not observed so.</summary>
internal readonly record struct ObservedBounds
{
    public ObservedBounds(long freshUntil, long keptUntil)
    {
        FreshUntil = freshUntil;
        KeptUntil = keptUntil;
        IsSet = true;
    }

    public long FreshUntil { get; }

    public long KeptUntil { get; }

    public bool IsSet { get; }

    /// <summary>The bounds of a judgment made at <paramref name="judgedAt"/>, whose logical expiration lay <paramref name="logicalLeft"/> ahead of its UTC reading; negative for an expired frame inside its window.</summary>
    public static ObservedBounds From(TimeProvider clock, long judgedAt, TimeSpan logicalLeft, TimeSpan window)
    {
        var frequency = clock.TimestampFrequency;
        var freshUntil = Add(judgedAt, Units(logicalLeft, frequency));
        return new ObservedBounds(freshUntil, Add(freshUntil, Units(window, frequency)));
    }

    public bool Fresh(long timestamp) => timestamp < FreshUntil;

    public bool Kept(long timestamp) => timestamp < KeptUntil;

    /// <summary>The time since <see cref="FreshUntil"/>; negative while the value is fresh.</summary>
    public TimeSpan Age(TimeProvider clock, long timestamp) => clock.GetElapsedTime(FreshUntil, timestamp);

    /// <summary>A length of time in timestamp units, rounded down, so a bound never lands later than the length allows.</summary>
    private static Int128 Units(TimeSpan span, long frequency)
    {
        var scaled = (Int128)span.Ticks * frequency;
        var units = scaled / TimeSpan.TicksPerSecond;
        return scaled < 0 && units * TimeSpan.TicksPerSecond != scaled ? units - 1 : units;
    }

    private static long Add(long timestamp, Int128 units)
    {
        var sum = timestamp + units;
        if (sum > long.MaxValue)
        {
            return long.MaxValue;
        }

        return sum < long.MinValue ? long.MinValue : (long)sum;
    }
}
