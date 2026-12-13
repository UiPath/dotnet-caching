using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;

namespace UiPath.Caching.Migration.Tests.KeyMove;

public class ClearsOnGapProvidersTests
{
    [Theory]
    [InlineData("redis_only", true)]
    [InlineData("redis_and_memory", false)]
    [InlineData("redis_and_memory_with_memory_broadcast", false)]
    [InlineData("redis_without_broadcast", true)]
    [InlineData("redis_and_memory_without_redis_broadcast", false)]
    [InlineData("redis_without_app_broadcast", true)]
    [InlineData("redis_and_memory_without_app_broadcast", false)]
    [InlineData("memory_only", false)]
    [InlineData("redis_disabled_and_memory", false)]
    public void The_decision_is_the_one_the_providers_gave_before_the_flavors(string setup, bool clears)
    {
        using var provider = Build(setup);

        RouterServiceCollectionExtensions.ClearsOnGap(provider).Should().Be(clears);
    }

    [Fact]
    public void A_selected_flavor_that_keeps_its_local_copy_on_reconnect_decides_for_the_stack()
    {
        using var provider = Build("redis_only", services => services.Configure<InMemoryRedisCacheOptions>(KnownCacheProviderNames.InMemoryRedisStreams, o => o.ClearLocalOnReconnect = false));

        RouterServiceCollectionExtensions.ClearsOnGap(provider).Should().BeFalse();
    }

    [Fact]
    public void An_enabled_flavor_nobody_selected_still_decides_for_the_stack()
    {
        using var provider = Build("redis_only", services => services.Configure<InMemoryRedisCacheOptions>(KnownCacheProviderNames.InMemoryRedisPubSub, o => o.ClearLocalOnReconnect = false));

        RouterServiceCollectionExtensions.ClearsOnGap(provider).Should().BeFalse();
    }

    [Fact]
    public void A_flavor_without_its_connection_monitor_decides_for_the_stack()
    {
        using var provider = Build("redis_only", services => services.Configure<InMemoryRedisCacheOptions>(KnownCacheProviderNames.InMemoryRedisStreams, o => o.ConnectionMonitorEnabled = false));

        RouterServiceCollectionExtensions.ClearsOnGap(provider).Should().BeFalse();
    }

    [Fact]
    public void Flavors_that_clear_on_reconnect_override_a_base_that_does_not()
    {
        using var provider = Build(
            "redis_only",
            services =>
            {
                services.Configure<InMemoryRedisCacheOptions>(o => o.ClearLocalOnReconnect = false);
                services.Configure<InMemoryRedisCacheOptions>(KnownCacheProviderNames.InMemoryRedisStreams, o => o.ClearLocalOnReconnect = true);
                services.Configure<InMemoryRedisCacheOptions>(KnownCacheProviderNames.InMemoryRedisPubSub, o => o.ClearLocalOnReconnect = true);
            });

        RouterServiceCollectionExtensions.ClearsOnGap(provider).Should().BeTrue();
    }

    private static ServiceProvider Build(string setup, Action<IServiceCollection>? configure = null)
    {
        var redis = !setup.StartsWith("memory_only", StringComparison.Ordinal);
        var memory = setup.Contains("memory", StringComparison.Ordinal) && !setup.StartsWith("redis_only", StringComparison.Ordinal);
        var services = new ServiceCollection();
        services.AddLogging();
        configure?.Invoke(services);
        services.AddCaching(
            builder =>
            {
                builder.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddBroadcast();
                if (redis)
                {
                    builder.AddRedis().AddInMemoryRedis(o =>
                    {
                        o.Enabled = setup != "redis_disabled_and_memory";
                        o.BroadcastEnable = !setup.Contains("redis_without_broadcast", StringComparison.Ordinal) && !setup.Contains("without_redis_broadcast", StringComparison.Ordinal);
                    });
                }

                if (memory)
                {
                    builder.AddMemory(o => o.BroadcastEnable = setup.Contains("with_memory_broadcast", StringComparison.Ordinal));
                }
            },
            o =>
            {
                o.KeyNamespace = "app";
                o.BroadcastEnabled = !setup.Contains("without_app_broadcast", StringComparison.Ordinal);
            });
        return services.BuildServiceProvider();
    }
}
