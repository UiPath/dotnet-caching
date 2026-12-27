namespace UiPath.Caching;

internal sealed class HashCacheEntryBuilder(
    ICacheKeyStrategy cacheKeyStrategy,
    ITopicKeyStrategy topicKeyStrategy,
    TimeProvider clock)
{
    private readonly ITopicKeyStrategy _topicKeyStrategy = topicKeyStrategy;
    private readonly TimeProvider _clock = clock;

    internal ICacheKeyStrategy KeyStrategy { get; } = cacheKeyStrategy;

    /// <summary>The options of a key that is already composed.</summary>
    internal InternalHashCacheEntryOptions BuildStoredEntryOptions<T>(CacheKey storedKey, CancellationToken token) =>
        new()
        {
            CacheKey = storedKey,
            CallerKey = storedKey,
            TopicKey = _topicKeyStrategy.GetTopicKey<T>(),
            Token = token,
        };

    internal InternalHashCacheEntryOptions BuildEntryOptions<T>(CacheKey cacheKey, CancellationToken token = default)
        => BuildEntryOptions<T>(cacheKey, default, token: token);

    internal InternalHashCacheEntryOptions BuildEntryOptions<T>(CacheKey cacheKey, DateTimeOffset? expiration, HashCacheSetOption setOption = HashCacheSetOption.KeyReplace, CancellationToken token = default)
        => BuildEntryOptions<T>(cacheKey, default, expiration, setOption, token);

    internal InternalHashCacheEntryOptions BuildEntryOptions<T>(CacheKey cacheKey, string[]? fields, DateTimeOffset? expiration, HashCacheSetOption setOption = HashCacheSetOption.KeyReplace, CancellationToken token = default)
    {
        token.ThrowIfCancellationRequested();
        if (cacheKey.IsNull)
        {
            throw new ArgumentNullException(nameof(cacheKey));
        }
        var entryCacheKey = KeyStrategy.GetCacheKey<T>(cacheKey);
        if (entryCacheKey.IsNull)
        {
            throw new InvalidOperationException($"The cache key strategy {KeyStrategy.GetType().FullName} returned an empty key.");
        }

        var topicKey = _topicKeyStrategy.GetTopicKey<T>();
        return new InternalHashCacheEntryOptions {
            CacheKey = entryCacheKey,
            CallerKey = cacheKey,
            Fields = fields,
            TopicKey = topicKey,
            Token = token,
            Expiration = _clock.ToDateTimeOffset(expiration),
            SetOption = setOption,
            Metadata = default,
        };
    }
}
