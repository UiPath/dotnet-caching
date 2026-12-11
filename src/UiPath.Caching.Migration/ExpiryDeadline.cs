namespace UiPath.Caching.Migration;

internal static class ExpiryDeadline
{
    public static DateTimeOffset? Of(CacheExpiry expiry, TimeProvider clock, TimeSpan? defaultExpiry)
    {
        if (expiry.Deadline is { } absolute)
        {
            return absolute == DateTimeOffset.MaxValue ? null : absolute;
        }

        var deadline = clock.ToDateTimeOffset(expiry.Relative ?? defaultExpiry);
        return deadline == DateTimeOffset.MaxValue ? null : deadline;
    }
}
