namespace UiPath.Caching.Broadcast.Redis;

internal sealed class StreamSuffixShardedChannelStrategy : IRedisChannelStrategy, IKeyLayoutSource
{
    private readonly IRedisStreamKeyStrategy _streamKeyStrategy;
    private readonly KeyComposer _composer;
    private readonly string _name;
    private KeyLayout? _layout;

    public StreamSuffixShardedChannelStrategy(IRedisStreamKeyStrategy streamKeyStrategy, CacheOptions options, string? name)
    {
        _streamKeyStrategy = streamKeyStrategy;
        var (separator, resolved) = StreamSuffixChannel.Resolve(options, name);
        _composer = new KeyComposer(separator, KeyPlacement.Suffix, shardKey: true);
        _name = resolved;
    }

    public KeyLayout Layout => _layout ??= new(_composer.Separator, KeyPlacement.Suffix, _name, shardKey: true);

    public RedisChannel GetRedisChannel(TopicKey topicKey)
    {
        var streamKey = _streamKeyStrategy.GetRedisKey(topicKey).ToString();
        return RedisChannel.Sharded(_composer.Key(_name, streamKey, "Sharded notify channel"));
    }
}
