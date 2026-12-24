namespace UiPath.Caching;

internal sealed class RefreshMetadataState(
    CacheKey cacheKey,
    TopicKey topicKey,
    ICacheEntry cacheEntity,
    Type entryType,
    TimeSpan? maxExpiration,
    CacheKey callerKey,
    PeerRefreshTarget? refresh = null) : ITokenIdentity
{
    private const long NoMaxExpiration = long.MinValue;
    private long _maxExpirationTicks = maxExpiration?.Ticks ?? NoMaxExpiration;

    public CacheKey CacheKey { get; } = cacheKey;

    public TopicKey TopicKey { get; } = topicKey;

    public ICacheEntry CacheEntity { get; } = cacheEntity;

    // Set before the first callback registers, including one that fires on registration.
    public ICacheChangeToken Token { get; set; } = null!;

    public Type EntryType { get; } = entryType;

    public CacheKey CallerKey { get; } = callerKey;

    public PeerRefreshTarget? Refresh { get; } = refresh;

    public Microsoft.Extensions.Caching.Memory.ICacheEntry? MemoryEntry { get; set; }

    public TimeSpan? MaxExpiration
    {
        get => Volatile.Read(ref _maxExpirationTicks) is var ticks && ticks != NoMaxExpiration ? TimeSpan.FromTicks(ticks) : null;
        set => Volatile.Write(ref _maxExpirationTicks, value?.Ticks ?? NoMaxExpiration);
    }

    string ITokenIdentity.Key => CacheKey.Name;
}
