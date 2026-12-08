using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Queue.Config;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests.Support;

// The application's Redis-only set cache, built by its own container on a connection that need not be reachable.
internal static class RealSetCache
{
    public const string DeadConnection = "127.0.0.1:1,abortConnect=false";

    public static (ServiceProvider Services, RedisSetCache Cache) Create(string connection, string keyNamespace)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = keyNamespace,
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = connection,
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
        }).Build();
        var services = new ServiceCollection().AddLogging();
        services.AddCaching(configuration, builder => builder.AddRedisConnection().AddRedis().AddQueueRedis());
        var provider = services.BuildServiceProvider();
        return (provider, (RedisSetCache)provider.GetRequiredService<IQueueCacheFactory>().CreateSetCache(KnownCacheProviderNames.Redis));
    }
}
