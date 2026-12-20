namespace UiPath.Caching.Redis;

internal sealed class FormatRedisKeyStrategy(RedisKeyFormat format, string app, string keyspace) : IRedisKeyStrategy
{
    private readonly RedisKey _prefix = format.Prefix(app, keyspace);

    public RedisKeyFormat Format { get; } = format;

    public KeyLayout Layout { get; } = new(format.Separator, KeyPlacement.Prefix, format.Composer.CachePart(app, keyspace), format.ShardKey);

    public RedisKey GetRedisKey(CacheKey key) =>
        Format.BuildName(_prefix, key.Name);
}
