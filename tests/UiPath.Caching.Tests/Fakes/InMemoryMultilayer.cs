using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Fakes;

/// <summary>Real multilayer caches over a real <c>MemoryCache</c> and the null inner tier, as the in-memory provider builds them.</summary>
internal static class InMemoryMultilayer
{
    public static MultilayerCache Cache(InMemoryCacheOptions? options = null, ICache? inner = null, bool connectionMonitor = false, TimeProvider? clock = null, ITopicFactory? topics = null, IChangeTokenFactory? tokens = null, IMemoryCacheFactory? memory = null, IDistributedLock? distributedLock = null, ICachingTelemetryProvider? telemetry = null)
    {
        clock ??= new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        options ??= new InMemoryCacheOptions();
        var cacheOptions = new CacheOptions { KeyNamespace = "test", ConnectionMonitorEnabled = connectionMonitor };
        return RunTables.Track(new MultilayerCache(
            KnownCacheProviderNames.InMemory,
            inner ?? NullCache.Instance,
            memory ?? new MemoryCacheFactory(clock, NullLoggerFactory.Instance),
            tokens ?? NullChangeTokenFactory.Instance,
            topics ?? NullTopicFactory.Instance,
            NullCacheEventFactory.Instance,
            telemetry ?? NullTelemetryProvider.Instance,
            options,
            options,
            cacheOptions,
            distributedLock: distributedLock ?? NullDistributedLock.Instance,
            policyFactory: NullCachePolicyFactory.Instance,
            clock: clock,
            logger: NullLogger.Instance));
    }

    public static MultilayerHashCache HashCache(InMemoryCacheOptions? options = null, IHashCache? inner = null, bool connectionMonitor = false, IMemoryCacheFactory? memory = null, IDistributedLock? distributedLock = null, TimeProvider? clock = null)
    {
        clock ??= new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        options ??= new InMemoryCacheOptions();
        var cacheOptions = new CacheOptions { KeyNamespace = "test", ConnectionMonitorEnabled = connectionMonitor };
        return RunTables.Track(new MultilayerHashCache(
            KnownCacheProviderNames.InMemory,
            inner ?? NullHashCache.Instance,
            memory ?? new MemoryCacheFactory(clock, NullLoggerFactory.Instance),
            NullChangeTokenFactory.Instance,
            NullTopicFactory.Instance,
            NullCacheEventFactory.Instance,
            NullTelemetryProvider.Instance,
            options,
            options,
            cacheOptions,
            distributedLock: distributedLock ?? NullDistributedLock.Instance,
            policyFactory: NullCachePolicyFactory.Instance,
            clock: clock,
            logger: NullLogger.Instance));
    }
}
