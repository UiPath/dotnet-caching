namespace UiPath.Caching.KeyMove;

/// <summary>The start gate's counts, read one after another: the standard count, the receiving set count, then the instance start scans.</summary>
internal static class StartRound
{
    /// <summary>The holds of the standard count and the receiving set count; without set caches the standard count is followed by the instance scans.</summary>
    public static (bool Standard, bool Sets) Chain(ScanSpan? standard, ScanSpan? sets, bool hasSets, ScanSpan? scans, TimeProvider time)
    {
        // A generation or layout change after a count began voids the round.
        if (scans?.Changed is { } changed && (standard?.Began < changed || sets?.Began < changed))
        {
            return default;
        }

        var holdSets = hasSets && Holds(sets, scans, nextHeld: false, time);
        return (hasSets ? Holds(standard, sets, holdSets, time) : Holds(standard, scans, nextHeld: false, time), holdSets);
    }

    /// <summary>The holds of the two instance scans, which count as one member of the round.</summary>
    /// <remarks>A finished side stays usable while the other side, begun before the reuse window after its end ran out, runs or is fresh.
    /// A change of either side's generation or layout after a side began voids its hold.</remarks>
    public static (bool Src, bool Dst) Pair(ScanSpan? src, ScanSpan? dst, TimeProvider time)
    {
        var changed = Math.Max(src?.Changed ?? long.MinValue, dst?.Changed ?? long.MinValue);
        return (Side(src, dst, changed, time), Side(dst, src, changed, time));
    }

    /// <summary>Whether a finished count stays usable past its own reuse window because the next count of the chain carries the round on.</summary>
    /// <remarks>The next count must begin after this one ended and within the reuse window of its end, and still run, be fresh, or be held itself.</remarks>
    public static bool Holds(ScanSpan? member, ScanSpan? next, bool nextHeld, TimeProvider time)
    {
        if (member is not { Ended: { } ended } || next is not { } following || following.Began < ended || time.GetElapsedTime(ended, following.Began) >= InventoryMoverStatus.ReuseFor)
        {
            return false;
        }

        // A round spanning its counts is the evidence one walk over that window gives. In Off no node writes the standard form or the receiving sets,
        // X1 commits only from the state id the counts began under, and X3 and the copy gate scan again.
        return following.Ended is not { } nextEnded || time.GetElapsedTime(nextEnded) < InventoryMoverStatus.ReuseFor || nextHeld;
    }

    private static bool Side(ScanSpan? side, ScanSpan? other, long changed, TimeProvider time) =>
        side is { Ended: { } ended } held && held.Began >= changed && other is { } next && time.GetElapsedTime(ended, next.Began) < InventoryMoverStatus.ReuseFor &&
        (next.Ended is not { } nextEnded || time.GetElapsedTime(nextEnded) < InventoryMoverStatus.ReuseFor);
}
