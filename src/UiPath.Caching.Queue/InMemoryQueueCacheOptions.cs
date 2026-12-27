namespace UiPath.Caching;

/// <summary>Options for the in-memory queue-cache backing (the <c>InMemory</c> provider), shared by all its collection kinds; mirrors the memory-tier knobs of <see cref="InMemoryCacheOptions"/>, and the set cache stores each set as one <see cref="IMemoryCache"/> entry. There is no backing tier to monitor, so leave the connection monitor off.</summary>
public sealed class InMemoryQueueCacheOptions : MultilayerSetCacheOptions
{
    /// <summary><see cref="MultilayerSetCacheOptions.DefaultExpiration"/> starts at <see cref="CachePolicy.DefaultDistributedExpiration"/>, which <see langword="null"/> also resolves to; <see cref="TimeSpan.MaxValue"/> keeps the set forever. <see cref="MultilayerSetCacheOptions.LocalMaxExpiration"/> stays <see langword="null"/>: with no backing tier, the default expiration already bounds every set.</summary>
    public InMemoryQueueCacheOptions() => DefaultExpiration = CachePolicy.DefaultDistributedExpiration;
}
