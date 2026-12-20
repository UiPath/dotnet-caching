namespace UiPath.Caching.Redis;

public interface IRedisKeyStrategy : IKeyLayoutSource
{
    RedisKey GetRedisKey(CacheKey key);
}
