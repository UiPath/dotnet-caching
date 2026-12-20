namespace UiPath.Caching.Locking;

public interface IDistributedLockKeyStrategy : IKeyLayoutSource
{
    string GetLockKey(CacheKey cacheKey);
}
