namespace UiPath.Caching.Migration.KeyMove;

/// <summary>How far a server clock is from the node clock, and how sure that is: the offset to the middle of the span between the outermost monotonic reads, ending at the later wall read, and half that span.</summary>
internal readonly record struct ClockReading(TimeSpan Offset, TimeSpan Uncertainty)
{
    // What the local clock may differ from the monotonic one over a read before it counts as stepped; it only reads to about a millisecond.
    private static readonly TimeSpan Resolution = TimeSpan.FromMilliseconds(10);

    public TimeSpan Skew => Offset.Duration() + Uncertainty;

    public static ClockReading Of(DateTimeOffset sent, TimeSpan roundTrip, DateTimeOffset serverTime) =>
        new(serverTime - (sent + (roundTrip / 2)), roundTrip / 2);

    /// <summary>The reading of one read, anchored on the wall read after the reply so that it holds a step, or null when the wall span is too far outside the monotonic ones.</summary>
    public static ClockReading? Measure(DateTimeOffset before, DateTimeOffset after, TimeSpan inner, TimeSpan outer, DateTimeOffset serverTime)
    {
        var wall = after - before;
        var step = TimeSpan.Zero;
        if (wall < inner)
        {
            step = inner - wall;
        }
        else if (wall > outer)
        {
            step = wall - outer;
        }

        return step > (outer / 2) + Resolution ? null : Of(after - outer, outer, serverTime) with { Uncertainty = (outer / 2) + step };
    }

    public bool Exceeds(TimeSpan bound) => Skew > bound;
}
