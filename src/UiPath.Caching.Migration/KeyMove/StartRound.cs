namespace UiPath.Caching.Migration.KeyMove;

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
    public static (bool Src, bool Dst) Pair(ScanSpan? src, ScanSpan? dst, TimeProvider time)
    {
        var changed = Math.Max(src?.Changed ?? long.MinValue, dst?.Changed ?? long.MinValue);
        return (Side(src, dst, changed, time), Side(dst, src, changed, time));
    }

    /// <summary>Whether a finished count stays usable past its own reuse window because the next count of the chain carries the round on.</summary>
    public static bool Holds(ScanSpan? member, ScanSpan? next, bool nextHeld, TimeProvider time)
    {
        if (member is not { Ended: { } ended } || next is not { } following || following.Began < ended || time.GetElapsedTime(ended, following.Began) >= InventoryMoverStatus.ReuseFor)
        {
            return false;
        }

        // A round spanning its counts is the evidence one walk over that window gives. In Off no node writes the standard form or the receiving sets,
        // the start commits only from the state id the counts began under, and the switch to copying and the copy gate scan again.
        return following.Ended is not { } nextEnded || time.GetElapsedTime(nextEnded) < InventoryMoverStatus.ReuseFor || nextHeld;
    }

    private static bool Side(ScanSpan? side, ScanSpan? other, long changed, TimeProvider time) =>
        side is { Ended: { } ended } held && held.Began >= changed && other is { } next && time.GetElapsedTime(ended, next.Began) < InventoryMoverStatus.ReuseFor &&
        (next.Ended is not { } nextEnded || time.GetElapsedTime(nextEnded) < InventoryMoverStatus.ReuseFor);
}
