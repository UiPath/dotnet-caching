using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Migration;

/// <summary>What the drain switch shares with the application's set cache, so a call during a move serializes, expires, retries, logs and reports as that cache's own.</summary>
internal sealed record SetCacheRuntime(
    ISerializerProxy<byte[]> Serializer,
    IResiliencePipeline Read,
    IResiliencePipeline Write,
    IResiliencePipeline Remove,
    IResiliencePipeline Pop,
    ICachingTelemetryProvider Telemetry,
    Action<Exception> LogFailure,
    Func<CachePolicy?, TimeSpan> PolicyLife)
{
    public static SetCacheRuntime Of(RedisSetCache cache) =>
        new(cache.Serializer, cache.ReadPipeline, cache.WritePipeline, cache.RemovePipeline, cache.PopPipeline, cache.TelemetryProvider, cache.LogFailure, cache.LifeFor);
}
