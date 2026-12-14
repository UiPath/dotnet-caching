namespace UiPath.Caching;

internal sealed class RefreshMetadataState(
    CacheKey cacheKey,
    TopicKey topicKey,
    ICacheEntry cacheEntity,
    ICacheChangeToken token,
    Type entryType,
    TimeSpan? maxExpiration,
    CacheKey callerKey,
    PeerRefreshTarget? refresh = null)
{
    private const long NoMaxExpiration = long.MinValue;
    private long _maxExpirationTicks = maxExpiration?.Ticks ?? NoMaxExpiration;

    public CacheKey CacheKey { get; } = cacheKey;

    public TopicKey TopicKey { get; } = topicKey;

    public ICacheEntry CacheEntity { get; } = cacheEntity;

    public ICacheChangeToken Token { get; } = token;

    public Type EntryType { get; } = entryType;

    public CacheKey CallerKey { get; } = callerKey;

    public PeerRefreshTarget? Refresh { get; } = refresh;

    public Microsoft.Extensions.Caching.Memory.ICacheEntry? MemoryEntry { get; set; }

    public TimeSpan? MaxExpiration
    {
        get => Volatile.Read(ref _maxExpirationTicks) is var ticks && ticks != NoMaxExpiration ? TimeSpan.FromTicks(ticks) : null;
        set => Volatile.Write(ref _maxExpirationTicks, value?.Ticks ?? NoMaxExpiration);
    }
}
