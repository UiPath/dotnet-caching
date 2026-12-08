using UiPath.Caching.Policies;
using UiPath.Caching.Redis;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Migration;

/// <summary>What the drain switch shares with the application's set cache, so a call during a move serializes, expires, retries, logs and reports as that cache's own.</summary>
/// <param name="Serializer">Turns a member into the bytes the set cache stores, so both sides hold the same bytes.</param>
/// <param name="Read">The pipeline of reads that remove nothing.</param>
/// <param name="Write">The pipeline of adds, removes and the drain scripts.</param>
/// <param name="Pop">The pipeline of pops, which never abandons a call it started.</param>
/// <param name="LogFailure">Logs a call that failed, which then answers as the set cache does: nothing found, nothing written.</param>
/// <param name="PolicyLife">The life of an add that names no expiration, from its policy; <see cref="TimeSpan.MaxValue"/> for none.</param>
internal sealed record SetCacheRuntime(
    ISerializerProxy<byte[]> Serializer,
    IResiliencePipeline Read,
    IResiliencePipeline Write,
    IResiliencePipeline Pop,
    ICachingTelemetryProvider Telemetry,
    Action<Exception> LogFailure,
    Func<CachePolicy?, TimeSpan> PolicyLife)
{
    public static SetCacheRuntime Of(RedisSetCache cache) =>
        new(cache.Serializer, cache.ReadPipeline, cache.WritePipeline, cache.PopPipeline, cache.TelemetryProvider, cache.LogFailure, cache.LifeFor);
}
