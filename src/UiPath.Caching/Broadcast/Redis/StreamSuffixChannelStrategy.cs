namespace UiPath.Caching.Broadcast.Redis;

internal sealed class StreamSuffixChannelStrategy : IRedisChannelStrategy, IKeyLayoutSource
{
    public const string DefaultName = "notify";

    private readonly IRedisStreamKeyStrategy _streamKeyStrategy;
    private readonly KeyComposer _composer;
    private readonly string _name;

    public StreamSuffixChannelStrategy(IRedisStreamKeyStrategy streamKeyStrategy, CacheOptions options, string? name)
    {
        _streamKeyStrategy = streamKeyStrategy;
        var (separator, resolved) = StreamSuffixChannel.Resolve(options, name);
        _composer = new KeyComposer(separator, KeyPlacement.Suffix, shardKey: false);
        _name = resolved;
        Layout = new(separator, KeyPlacement.Suffix, resolved);
    }

    public KeyLayout Layout { get; }

    public RedisChannel GetRedisChannel(TopicKey topicKey) =>
        RedisChannel.Literal(_composer.Key(_name, _streamKeyStrategy.GetRedisKey(topicKey).ToString()));
}
