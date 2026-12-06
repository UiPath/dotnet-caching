namespace UiPath.Caching.Migration;

/// <summary>A native value and its deadlines travelling with the exact comparison token captured by the source.</summary>
internal sealed record SourceMoveValue<T>(T? Value, SourceValidity Validity)
    where T : class
{
    public static KeyMoveSnap Capture(SourceSnapshot<T> snapshot, DateTimeOffset now, bool cacheNulls)
    {
        if (snapshot.Read.Kind != ReadOutcome.Found)
        {
            return Nonservable(snapshot, snapshot.Read.Kind);
        }

        if (snapshot.Read.Value is null && !cacheNulls)
        {
            return Nonservable(snapshot, ReadOutcome.Absent);
        }

        if (snapshot.Validity is not { ComparisonToken.IsEmpty: false, StoredPayloadBytes: >= 0 and var size } validity)
        {
            return KeyMoveSnap.Of(ReadOutcome.Unreadable);
        }

        var ttl = Remaining(validity, now);
        return ttl == 0 ? Nonservable(snapshot, ReadOutcome.Absent)
            : new KeyMoveSnap(ReadOutcome.Found, validity.ComparisonToken.ToArray(), ttl, now)
            {
                Atomic = true,
                SourcePayloadBytes = size,
                SourceValue = new SourceMoveValue<T>(snapshot.Read.Value, validity),
            };
    }

    public static SourceValidity? StandardValidity(KeyMoveSnap snap, Decoded<T> decoded)
    {
        if (snap.TtlMs < 0)
        {
            if (decoded.ExpiresAt is not { } expiration || expiration == DateTimeOffset.MaxValue)
            {
                return null;
            }

            var utcTicks = expiration.UtcTicks;
            var windowTicks = Math.Min(decoded.StaleWindow.GetValueOrDefault().Ticks, DateTimeOffset.MaxValue.UtcTicks - utcTicks);
            var frameEnd = decoded.PhysicalUntil ?? new DateTimeOffset(utcTicks + windowTicks, TimeSpan.Zero);
            return new SourceValidity(expiration, frameEnd);
        }

        var physical = snap.At.AddMilliseconds(snap.TtlMs);
        if (decoded.PhysicalUntil is { } exact)
        {
            return new SourceValidity(decoded.ExpiresAt, exact < physical ? exact : physical);
        }

        if (decoded.StaleWindow is not { } window)
        {
            return new SourceValidity(physical, physical);
        }

        var fresh = physical - window;
        if (decoded.ExpiresAt is { } expires && expires < fresh)
        {
            return new SourceValidity(expires, expires + window);
        }

        return new SourceValidity(fresh, physical);
    }

    public static bool Windowed(SourceValidity validity) =>
        validity.FreshUntil is { } fresh && validity.PhysicalUntil is { } physical && fresh < physical;

    public static long Remaining(SourceValidity validity, DateTimeOffset now) =>
        (validity.PhysicalUntil ?? validity.FreshUntil) is { } deadline
            ? Math.Max(0, (long)Math.Floor((deadline - now).TotalMilliseconds))
            : -1;

    private static KeyMoveSnap Nonservable(SourceSnapshot<T> snapshot, ReadOutcome kind)
    {
        var snap = KeyMoveSnap.Of(kind);
        return kind is ReadOutcome.Absent or ReadOutcome.Unreadable && snapshot.Validity is { ComparisonToken.IsEmpty: false } validity
            ? snap with { Bytes = validity.ComparisonToken.ToArray() }
            : snap;
    }
}
