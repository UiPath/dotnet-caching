namespace UiPath.Caching;

/// <summary>Options for the multilayer queue-cache backing (the <c>InMemoryRedis</c> provider), shared by all its collection kinds: a local snapshot (L1) in front of the Redis set cache (L2), the latter configured by <see cref="Redis.RedisSetCacheOptions"/> and <see cref="Redis.RedisCacheOptions"/>.</summary>
public sealed class InMemoryRedisQueueCacheOptions : MultilayerSetCacheOptions
{
    /// <summary><see cref="MultilayerSetCacheOptions.LocalMaxExpiration"/> starts at one minute; <see langword="null"/> is not recommended for multi-node deployments. <see cref="MultilayerSetCacheOptions.DefaultExpiration"/> starts <see langword="null"/>, which inherits the tier's default; a value outranks <see cref="Redis.RedisCacheOptions.DefaultExpiration"/> for this provider's writes.</summary>
    public InMemoryRedisQueueCacheOptions() => LocalMaxExpiration = TimeSpan.FromMinutes(1);
}
