namespace UiPath.Caching;

/// <summary>What a policy asks of a tier that can hand an expired copy back.</summary>
internal static class StaleCopy
{
    public static bool Wanted(CachePolicy? policy) =>
        policy is { FailSafeEnabled: true, FailSafeDistributedEnabled: true };
}
