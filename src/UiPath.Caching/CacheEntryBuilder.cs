namespace UiPath.Caching;

internal sealed class CacheEntryBuilder(
    ICacheKeyStrategy cacheKeyStrategy,
    ITopicKeyStrategy topicKeyStrategy,
    TimeProvider clock)
{
    private readonly ITopicKeyStrategy _topicKeyStrategy = topicKeyStrategy;
    private readonly TimeProvider _clock = clock;

    public ICacheKeyStrategy KeyStrategy { get; } = cacheKeyStrategy;

    public CacheEntryOptions BuildEntryOptions<T>(CacheKey cacheKey, DateTimeOffset? expiration = null, CancellationToken token = default)
    {
        if (cacheKey.IsNull)
        {
            throw new ArgumentNullException(nameof(cacheKey));
        }
        token.ThrowIfCancellationRequested();
        var entryCacheKey = KeyStrategy.GetCacheKey<T>(cacheKey);
        if (entryCacheKey.IsNull)
        {
            throw new InvalidOperationException($"The cache key strategy {KeyStrategy.GetType().FullName} returned an empty key.");
        }

        var topicKey = _topicKeyStrategy.GetTopicKey<T>();
        return new CacheEntryOptions
        {
            CacheKey = entryCacheKey,
            CallerKey = cacheKey,
            TopicKey = topicKey,
            Token = token,
            Expiration = _clock.ToDateTimeOffset(expiration),
        };
    }

    /// <summary>The options of a key as the tiers already hold it, which the key strategy does not compose again.</summary>
    public CacheEntryOptions BuildStoredEntryOptions<T>(CacheKey storedKey, CancellationToken token) =>
        new()
        {
            CacheKey = storedKey,
            CallerKey = storedKey,
            TopicKey = _topicKeyStrategy.GetTopicKey<T>(),
            Token = token,
            Expiration = _clock.ToDateTimeOffset(default(DateTimeOffset?)),
        };
}
