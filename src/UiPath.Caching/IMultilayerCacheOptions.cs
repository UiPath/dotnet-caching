using UiPath.Caching.Locking;

namespace UiPath.Caching;

public interface IMultilayerCacheOptions : ICacheOptions
{
    TimeSpan Timeout { get; set; }

    string? Topic { get; set; }

    ITopicKeyStrategy? TopicKeyStrategy { get; set; }

    /// <summary>L1 (in-memory tier) cap on entry lifetime. Aligns with .NET HybridCache's `LocalCacheExpiration` naming.</summary>
    TimeSpan? LocalMaxExpiration { get; set; }

    TimeSpan? ConnectionMonitorPeriod { get; set; }

    /// <summary>Serve from L1 only (without falling back to default) when the L2 connection is unhealthy. Defaults to true; needs the connection monitor.</summary>
    bool? UseLocalOnlyWhenDisconnected { get; set; }

    /// <summary>Clear L1 when a Redis Pub/Sub broadcast reconnects, since invalidations sent while it was down never arrived. Defaults to true; needs the connection monitor.</summary>
    bool? ClearLocalOnReconnect { get; set; }

    /// <summary>L1 cap on entry lifetime while the L2 connection is unhealthy (paired with <see cref="UseLocalOnlyWhenDisconnected"/>).</summary>
    TimeSpan? LocalMaxExpirationDisconnected { get; set; }

    /// <summary>Callers of one process share one generator run per key: the first runs it and the rest join it. Defaults to true; turning it off with <see cref="DistributedLockEnabled"/> on makes every local caller take the distributed lock for itself.</summary>
    bool? LocalSingleFlightEnabled { get; set; }

    /// <summary>How long <c>TryAddAsync</c> waits for a run that holds its key before it is told it lost; <c>GetOrAddAsync</c> callers join a run without waiting. Defaults to 500 ms.</summary>
    TimeSpan? LocalSingleFlightTimeout { get; set; }

    /// <summary>Enables the distributed (cross-node) lock around the cache-miss generator. No effect on providers that supply no real <see cref="IDistributedLock"/>, such as the in-memory-only provider, which passes <see cref="NullDistributedLock"/>.</summary>
    bool? DistributedLockEnabled { get; set; }

    /// <summary>How long a waiter blocks acquiring the distributed lock before running the generator anyway. Defaults to 500 ms. Contention longer than this re-stampedes the generator across nodes, so pick a value above your generator's typical runtime.</summary>
    TimeSpan? DistributedLockTimeout { get; set; }

    /// <summary>TTL for the Redis lock, a safety net so a crashed holder does not deadlock the key. Defaults to 5 s. A generator that runs longer lets the lock expire and waiters acquire it, producing duplicate invocations; set it above your p99 generator runtime or accept the partial herd.</summary>
    TimeSpan? DistributedLockExpiry { get; set; }

    /// <summary>When a local miss has just read Redis and missed, and the Redis lock is free at the first attempt, generate without reading Redis again under the lock. Saves one round trip per locked miss, but a peer's write within that round trip can be generated twice. Defaults to false; an implementation that does not declare it keeps it off.</summary>
#pragma warning disable S3237, S108 // a default interface member: an implementation that does not declare it keeps it off, so the setter ignores the value
    bool? DistributedLockSkipReread { get => null; set { } }
#pragma warning restore S3237, S108

    /// <summary>Derives the Redis distributed-lock key from a cache key; the default appends <c>":lck"</c> to <see cref="CacheKey.Name"/> and does NOT apply your inner-cache prefix scheme (see <see cref="ICacheKeyStrategy"/>), so two applications sharing a Redis have isolated values but COLLIDING lock keys. With a non-trivial cache-key strategy such as <see cref="PrefixCacheKeyStrategy"/>, supply a matching lock-key strategy here too.</summary>
    IDistributedLockKeyStrategy? LockKeyStrategy { get; set; }
}
