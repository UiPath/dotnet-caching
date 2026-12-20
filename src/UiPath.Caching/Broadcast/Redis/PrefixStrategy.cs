namespace UiPath.Caching.Broadcast.Redis;

public class PrefixStrategy : IRedisChannelStrategy, IRedisStreamKeyStrategy
{
    private readonly string _prefix;
    private readonly KeyComposer _composer;

    public PrefixStrategy(string prefix, CacheOptions options)
    {
        _composer = new KeyComposer(char.ToLowerInvariant(Guard.NotWhiteSpace(options.Separator, nameof(options.Separator))), KeyPlacement.Prefix, shardKey: false);
        _prefix = _composer.CachePart(Guard.NotNullOrWhiteSpace(options.KeyNamespace, nameof(options.KeyNamespace)), Guard.NotNullOrWhiteSpace(prefix, nameof(prefix)));
        Layout = new KeyLayout(_composer.Separator, KeyPlacement.Prefix, _prefix);
    }

    public KeyLayout Layout { get; }

    public RedisChannel GetRedisChannel(TopicKey topicKey) =>
        RedisChannel.Literal(GetKey(topicKey));

    public RedisKey GetRedisKey(TopicKey topicKey) =>
        GetKey(topicKey);

    private string GetKey(string key) =>
        _composer.Key(_prefix, key);
}

