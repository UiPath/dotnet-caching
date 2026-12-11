namespace UiPath.Caching.Distributed;

public class UiPathDistributedCacheOptions
{
    /// <summary>Prefix applied by the default <see cref="CacheKeyStrategy"/>.</summary>
    internal const string DefaultKeyPrefix = "d";

    /// <summary>Differentiator used by default for the Redis keyspace; see <see cref="RedisKeyDifferentiator"/>.</summary>
    internal const string DefaultRedisKeyDifferentiator = "dh";

    /// <summary>Composes the storage key from the caller key. Null applies <see cref="PrefixCacheKeyStrategy"/> with the prefix <c>"d"</c>, which keeps a distributed entry out of reach of the application's own caches, local tiers included. Replacing it makes that separation yours to preserve; <see cref="DefaultCacheKeyStrategy"/> opts out of prefixing.</summary>
    public ICacheKeyStrategy? CacheKeyStrategy { get; set; }

    /// <summary>Value placed after <c>KeyNamespace</c>, in the slot the application's caches fill with a <see cref="RedisKeyspaces"/> value. Null uses <c>"dh"</c>; inert on the InMemory tier. One segment of letters and digits; a value any package reserved is rejected at registration, even when caching is disabled.</summary>
    public string? RedisKeyDifferentiator { get; set; }

    /// <summary>Builds the Redis key from the composed <see cref="CacheKey"/>, receiving <see cref="RedisKeyDifferentiator"/>. Null uses the factory the application configured on <see cref="RedisCacheOptions.RedisKeyStrategyFactory"/>, inheriting its <c>KeyNamespace</c>, separator and sharding; set this to take over the layout. A layout that lands on the application's own keys or a reserved keyspace is rejected when <c>IDistributedCache</c> is first resolved. The check is a probe, not a proof: keyspaces composed elsewhere, as broadcast streams are, are only approximated.</summary>
    public IRedisKeyStrategyFactory? RedisKeyStrategyFactory { get; set; }

    /// <summary>Optional <see cref="CachePolicy"/> name, resolved at registration; absent, the provider's default policy applies.</summary>
    public string? PolicyName { get; set; }

    /// <summary>Expiration applied when the caller supplies none, in place of "until removed" unless <see cref="AllowUnboundedEntries"/> is set. Null falls back to the backing tier's default expiration, then <see cref="CachePolicy.DefaultDistributedExpiration"/>.</summary>
    public TimeSpan? DefaultEntryExpiration { get; set; }

    /// <summary>Honors "no expiration" literally instead of substituting a bounded default. Off by default; with no default set, an entry resolves to <see cref="CachePolicy.DefaultDistributedExpiration"/>, not to "until removed".</summary>
    public bool AllowUnboundedEntries { get; set; }
}
