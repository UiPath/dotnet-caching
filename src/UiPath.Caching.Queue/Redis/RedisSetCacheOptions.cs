namespace UiPath.Caching.Redis;

/// <summary>Options for <see cref="RedisSetCache"/>.</summary>
public sealed class RedisSetCacheOptions
{
    /// <summary>Indicates whether the Redis set cache is enabled.</summary>
    public bool Enabled { get; set; } = true;

    /// <summary>Name of the resilience pipeline for non-idempotent, destructive-read operations such as <c>SPOP</c>, resolved via <see cref="IResiliencePipelineProvider"/>; when <see langword="null"/> or empty they run with no pipeline.</summary>
    public string? ResilienceKeyName { get; set; }
}
