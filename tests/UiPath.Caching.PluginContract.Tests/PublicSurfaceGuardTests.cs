using System.Reflection;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Broadcast;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.PluginContract.Tests;

public class PublicSurfaceGuardTests
{
    [Fact]
    public void A_consumer_can_construct_a_concrete_multilayer_subclass()
    {
        using var cache = new ExternalMultilayerCache(new InMemoryCacheOptions(), new ManualTimeProvider(DateTimeOffset.UnixEpoch));

        cache.Name.Should().Be("external");
    }

    [Fact]
    public void No_assembly_grants_this_project_access_to_its_internals()
    {
        var self = typeof(PublicSurfaceGuardTests).Assembly.GetName().Name;
        var libraries = new[] { typeof(CachingBuilder).Assembly, typeof(ICacheValueSerializer).Assembly };

        var granted = libraries.SelectMany(a => a.GetCustomAttributes<InternalsVisibleToAttribute>())
            .Select(a => new AssemblyName(a.AssemblyName).Name);

        granted.Should().NotContain(self, "a test that compiles here must use a seam a third-party plugin has too");
    }

    private sealed class ExternalMultilayerCache(InMemoryCacheOptions options, TimeProvider clock) : MultilayerCacheBase(
        "external",
        NullCache.Instance,
        new MemoryCacheFactory(clock, NullLoggerFactory.Instance),
        NullTopicFactory.Instance,
        NullCacheEventFactory.Instance,
        NullTelemetryProvider.Instance,
        options,
        options,
        new CacheOptions(),
        NullDistributedLock.Instance,
        NullCachePolicyFactory.Instance,
        clock,
        NullLogger.Instance);
}
