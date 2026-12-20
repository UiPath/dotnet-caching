namespace UiPath.Caching.Broadcast;
public interface ITopicKeyStrategy : IKeyLayoutSource
{
    TopicKey GetTopicKey(Type topicType);

    TopicKey GetTopicKey<T>() => GetTopicKey(typeof(T));
}
