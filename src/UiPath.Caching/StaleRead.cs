namespace UiPath.Caching;

internal static class StaleRead
{
    public static bool Wanted(CachePolicy policy) =>
        policy is { FailSafeEnabled: true, FailSafeAllowStaleReads: true };

    public static bool Serves(IStaleMiss miss, CachePolicy policy, TimeProvider clock)
    {
        var now = clock.GetUtcNow();
        var maxAge = StaleCopy.MaxAge(policy);
        if (now >= miss.Until || now - miss.LogicalExpiration >= maxAge)
        {
            return false;
        }

        var timestamp = clock.GetTimestamp();
        var observed = miss.Observed;
        return observed.Kept(timestamp) && observed.Age(clock, timestamp) < maxAge;
    }
}
