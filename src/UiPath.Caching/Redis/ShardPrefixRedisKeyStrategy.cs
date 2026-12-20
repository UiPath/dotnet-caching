namespace UiPath.Caching.Redis;

public class ShardPrefixRedisKeyStrategy(string prefix, char separator) : PrefixRedisKeyStrategy(prefix, separator, shardKey: true)
{
    public override RedisKey GetRedisKey(CacheKey key) =>
        ((RedisKey)RedisHashTag.EnsureTag(key.Name, nameof(ShardPrefixRedisKeyStrategy))).Prepend(KeyPrefix);
}
