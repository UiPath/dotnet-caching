namespace UiPath.Caching.Locking;

internal sealed class DefaultDistributedLockKeyStrategy(char separator) : IDistributedLockKeyStrategy
{
    private const string LockSuffix = "lck";
    private readonly string _suffix = $"{separator}{LockSuffix}";

    public KeyLayout Layout { get; } = new(separator, KeyPlacement.Suffix, LockSuffix);

    public string GetLockKey(CacheKey cacheKey) =>
        cacheKey.Name + _suffix;
}
