namespace UiPath.Caching;

/// <summary>What a policy asks of a tier that can hand an expired copy back.</summary>
internal static class StaleCopy
{
    public static bool Wanted(CachePolicy? policy) =>
        policy is { FailSafeEnabled: true, FailSafeDistributedEnabled: true };

    /// <summary>How old a caller of the policy lets a copy be, counted from its logical expiration.</summary>
    public static TimeSpan MaxAge(CachePolicy policy) =>
        policy.FailSafeMaxStaleAge ?? StaleValues.DefaultMaxStaleAge;
}
