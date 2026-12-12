namespace UiPath.Caching.Locking;

internal sealed class DefaultDistributedLockKeyStrategy(char separator) : IDistributedLockKeyStrategy
{
    private const string LockSuffix = "lck";
    private readonly string _suffix = $"{separator}{LockSuffix}";

    public string GetLockKey(CacheKey cacheKey) =>
        cacheKey.Name + _suffix;
}
