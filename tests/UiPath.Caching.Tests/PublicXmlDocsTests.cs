namespace UiPath.Caching.Tests;

/// <summary>The XML docs next to each packed library, against the library's own metadata.</summary>
public class PublicXmlDocsTests
{
    [Theory]
    [InlineData(typeof(ReservedRedisKeyspaceExtensions))]
    [InlineData(typeof(CacheKey))]
    [InlineData(typeof(IQueueCacheFactory))]
    [InlineData(typeof(global::UiPath.Caching.Polly.ResiliencePipelineFactory))]
    [InlineData(typeof(global::UiPath.Caching.MessagePack.MessagePackValueSerializerOptions))]
    [InlineData(typeof(global::UiPath.Caching.CloudEvents.CloudCacheEventFactory))]
    [InlineData(typeof(global::UiPath.Caching.Azure.AzureEntraOptions))]
    [InlineData(typeof(global::UiPath.Caching.OpenTelemetry.CachingTelemetryProvider))]
    public void The_docs_hold_only_members_callers_outside_the_assembly_see(Type anchor)
    {
        PublicXmlDocs.Ids(anchor.Assembly).Should().NotBeEmpty();
        PublicXmlDocs.HiddenIds(anchor.Assembly).Should().BeEmpty();
    }

    [Theory]
    [InlineData(typeof(ReservedRedisKeyspaceExtensions), "T:UiPath.Caching.Broadcast.MissedEventsReason")]
    [InlineData(typeof(ReservedRedisKeyspaceExtensions), "F:UiPath.Caching.Broadcast.MissedEventsReason.Lost")]
    [InlineData(typeof(ReservedRedisKeyspaceExtensions), "E:UiPath.Caching.Redis.IRedisConnector.ServerMaintenance")]
    [InlineData(typeof(ReservedRedisKeyspaceExtensions), "P:UiPath.Caching.Redis.RedisCacheBase.SupportsExpireTime")]
    [InlineData(typeof(ReservedRedisKeyspaceExtensions), "M:UiPath.Caching.MultilayerCacheBase.ResolveDuration(UiPath.Caching.CachePolicy)")]
    [InlineData(typeof(ReservedRedisKeyspaceExtensions), "M:UiPath.Caching.Redis.RedisCacheBase.ReadFlagsFor(StackExchange.Redis.RedisKey)")]
    [InlineData(typeof(CacheKey), "T:UiPath.Caching.CacheResult`1")]
    [InlineData(typeof(CacheKey), "M:UiPath.Caching.CacheKey.#ctor(System.String,UiPath.Caching.CacheKeyCasing)")]
    [InlineData(typeof(CacheKey), "M:UiPath.Caching.CacheExtensions.TryFillAsync``1(UiPath.Caching.ICache,UiPath.Caching.CacheKey,``0,System.TimeSpan,System.Threading.CancellationToken)")]
    [InlineData(typeof(CacheKey), "M:UiPath.Caching.CacheExtensions.<G>$92BB0C6F4765F4E88F276F04079966CC.TryFillAsync``1(UiPath.Caching.CacheKey,``0,System.TimeSpan,System.Threading.CancellationToken)")]
    public void A_public_member_keeps_its_doc(Type anchor, string id) => PublicXmlDocs.Ids(anchor.Assembly).Should().Contain(id);
}
