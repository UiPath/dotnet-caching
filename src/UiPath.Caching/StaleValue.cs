namespace UiPath.Caching;

/// <summary>One kept value: the entry, the size the local tier charged it, when its local copy expired, the end of the stale age it was written under, the store's epoch when it was kept, and the end of the cooldown after fail-safe last returned it.</summary>
internal sealed class StaleValue(ICacheEntry entry, long size, DateTimeOffset localDeadline, DateTimeOffset until, long epoch)
{
    private long _cooldownUntil = long.MinValue;

    public ICacheEntry Entry { get; } = entry;

    public long Size { get; } = size;

    public DateTimeOffset Until { get; } = until;

    public long Epoch { get; } = epoch;

    /// <summary>When the value stopped being fresh: its local deadline, or the logical expiration of a copy adopted from the shared tier.</summary>
    public DateTimeOffset LocalDeadline => localDeadline;

    /// <summary>Whether the value is a copy adopted from the shared tier, with no local entry behind it.</summary>
    public bool Adopted { get; init; }

    /// <summary>Whether a caller that allows <paramref name="maxStaleAge"/> may be answered with the value: the writer's stale age bounds how long it is kept, each caller's own what it is served.</summary>
    /// <remarks>A value read with its bounds is also served only before its key's own end and within the caller's age counted from its freshness bound, both on the monotonic clock; neither pair can extend the other.</remarks>
    public bool Within(TimeProvider clock, TimeSpan maxStaleAge)
    {
        var now = clock.GetUtcNow();
        if (now >= Until || now.UtcTicks - localDeadline.UtcTicks >= maxStaleAge.Ticks)
        {
            return false;
        }

        if (Entry is not ObservedEntry { Observed: var observed })
        {
            return true;
        }

        var timestamp = clock.GetTimestamp();
        return observed.Kept(timestamp) && observed.Age(clock, timestamp) < maxStaleAge;
    }

    public bool Cooling(TimeProvider clock) => clock.GetTimestamp() < Volatile.Read(ref _cooldownUntil);

    public void Cool(TimeProvider clock, TimeSpan cooldown)
    {
        var now = clock.GetTimestamp();
        var span = cooldown.TotalSeconds * clock.TimestampFrequency;
        Volatile.Write(ref _cooldownUntil, span >= long.MaxValue - now ? long.MaxValue : now + (long)span);
    }
}
