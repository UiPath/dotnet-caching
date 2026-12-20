namespace UiPath.Caching.Broadcast.Redis;

public interface IRedisStreamKeyStrategy : IKeyLayoutSource
{
    RedisKey GetRedisKey(TopicKey topicKey);
}
