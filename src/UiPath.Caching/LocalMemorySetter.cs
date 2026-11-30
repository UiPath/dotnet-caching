using UiPath.Caching.Telemetry;

namespace UiPath.Caching;

internal sealed class LocalMemorySetter(
    string cacheName,
    IChangeTokenFactory changeTokenFactory,
    ITopicProvider topicProvider,
    IMemoryCache memoryCache,
    ILogger logger,
    TimeProvider clock,
    IMultilayerCacheOptions cacheOptions,
    IMemoryCacheOptions memoryCacheOptions,
    ICachingTelemetryProvider telemetryProvider,
    KeyMasker? masker = null,
    bool ignoreSubscriptionGaps = false)
    : MemoryCacheSetter(cacheName, changeTokenFactory, topicProvider, memoryCache, logger, clock, cacheOptions, memoryCacheOptions, telemetryProvider, masker, ignoreSubscriptionGaps)
{
    protected override ICacheEntryOptions CreateEntry(RefreshMetadataState metadataState, CancellationToken cancellationToken)
    {
        var token = metadataState.Token;
        var expiration = Clock.ToDateTimeOffset(token.Expiration);
        return new CacheEntryOptions
        {
            CacheKey = metadataState.CacheKey,
            CallerKey = metadataState.CallerKey,
            TopicKey = metadataState.TopicKey,
            Token = cancellationToken,
            Expiration = expiration,
            Metadata = RefreshedMetadata(metadataState, expiration),
        };
    }

    private IDictionary<string, string?>? RefreshedMetadata(RefreshMetadataState state, DateTimeOffset expiration)
    {
        var metadata = state.Token.Metadata;
        if (expiration == DateTimeOffset.MaxValue)
        {
            return metadata;
        }

        var candidate = metadata;
        if (candidate is null && EntryValidators.LifetimeOfEntry(state.CacheEntity) is null)
        {
            candidate = state.CacheEntity.Metadata;
        }

        return EntryValidators.Of(candidate) is { Count: > 0, Lifetime: null }
            ? EntryValidators.Keeping(candidate, expiration - Clock.GetUtcNow())
            : metadata;
    }
}
