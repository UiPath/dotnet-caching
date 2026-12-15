namespace UiPath.Caching.Migration.KeyMove;

/// <summary>How far a server clock is from the node clock, and how sure that is: the offset to the middle of the round trip and half the trip.</summary>
internal readonly record struct ClockReading(TimeSpan Offset, TimeSpan Uncertainty)
{
    // What the local clock may differ from the monotonic one over a read before it counts as stepped; it only reads to about a millisecond.
    private static readonly TimeSpan Resolution = TimeSpan.FromMilliseconds(10);

    public TimeSpan Skew => Offset.Duration() + Uncertainty;

    public static ClockReading Of(DateTimeOffset sent, TimeSpan roundTrip, DateTimeOffset serverTime) =>
        new(serverTime - (sent + (roundTrip / 2)), roundTrip / 2);

    /// <summary>The reading of one read, or null when the local clock stepped during it beyond the uncertainty; a smaller step widens the uncertainty by itself.</summary>
    public static ClockReading? Measure(DateTimeOffset before, DateTimeOffset after, TimeSpan roundTrip, DateTimeOffset serverTime)
    {
        var step = ((after - before) - roundTrip).Duration();
        return step > (roundTrip / 2) + Resolution ? null : Of(before, roundTrip, serverTime) with { Uncertainty = (roundTrip / 2) + step };
    }

    public bool Exceeds(TimeSpan bound) => Skew > bound;
}
