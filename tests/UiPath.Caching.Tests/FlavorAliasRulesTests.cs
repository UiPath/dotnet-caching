using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests;

public class FlavorAliasRulesTests
{
    private const string Redis = KnownCacheProviderNames.InMemoryRedis;
    private const string RedisStreams = KnownCacheProviderNames.InMemoryRedisStreams;
    private const string RedisPubSub = KnownCacheProviderNames.InMemoryRedisPubSub;
    private const string Memory = KnownCacheProviderNames.InMemory;
    private const string MemoryStreams = KnownCacheProviderNames.InMemoryStreams;

    [Theory]
    [InlineData("Caching:InMemoryRedisStreams:Enabled")]
    [InlineData("Caching:InMemoryRedisStreams:BroadcastEnable")]
    public void A_selected_flavor_that_is_off_turns_the_alias_off_instead_of_a_broadcasting_plain_instance(string setting)
    {
        using var provider = Build(new() { [setting] = "false" });
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.ProviderNames.Should().NotContain([Redis, RedisStreams]);
        factory.CreateCache(Redis).Should().BeSameAs(NullCache.Instance);
        factory.CreateCache(RedisPubSub).Name.Should().Be(RedisPubSub);
    }

    [Fact]
    public void A_custom_topic_keeps_the_alias_as_one_plain_instance_under_its_own_name()
    {
        using var provider = Build(new() { ["Caching:InMemoryRedis:Topic"] = "Custom", ["Caching:InMemory:BroadcastEnable"] = "true", ["Caching:InMemory:Topic"] = "Custom" });
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.ProviderNames.Should().Contain([Redis, Memory]);
        factory.CreateCache(Redis).Name.Should().Be(Redis);
        factory.CreateCache(Memory).Name.Should().Be(Memory);
        factory.CreateCache(Redis).Should().NotBeSameAs(factory.CreateCache(RedisStreams));
    }

    [Fact]
    public void An_alias_that_delegates_is_not_listed_and_one_that_serves_itself_is()
    {
        using var delegating = Build([]);
        using var plain = Build(new() { ["Caching:InMemoryRedis:BroadcastEnable"] = "false" });

        delegating.GetRequiredService<ICacheFactory>().ProviderNames.Should().Contain([RedisStreams, RedisPubSub]).And.NotContain(Redis);
        plain.GetRequiredService<ICacheFactory>().ProviderNames.Should().Contain(Redis).And.NotContain([RedisStreams, RedisPubSub]);
    }

    [Fact]
    public void A_post_configure_of_the_base_options_reaches_both_flavors_and_the_base()
    {
        using var provider = Build([], services => services.PostConfigure<InMemoryRedisCacheOptions>(o => o.Timeout = TimeSpan.FromSeconds(9)));
        var options = provider.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>();

        provider.GetRequiredService<IOptions<InMemoryRedisCacheOptions>>().Value.Timeout.Should().Be(TimeSpan.FromSeconds(9));
        options.Get(RedisStreams).Timeout.Should().Be(TimeSpan.FromSeconds(9));
        options.Get(RedisPubSub).Timeout.Should().Be(TimeSpan.FromSeconds(9));
        options.Get(RedisPubSub).Topic.Should().Be(KnownTopicNames.RedisPubSub);
    }

    [Fact]
    public void A_post_configure_of_the_base_topic_does_not_move_a_flavor_off_its_transport()
    {
        using var provider = Build([], services => services.PostConfigure<InMemoryRedisCacheOptions>(o => o.Topic = KnownTopicNames.RedisPubSub));
        var options = provider.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>();

        options.Get(RedisStreams).Topic.Should().Be(KnownTopicNames.RedisStreams);
    }

    [Fact]
    public void A_flavor_that_differs_from_the_base_on_CacheNullValues_fails_host_start()
    {
        using var provider = Build(new() { ["Caching:InMemoryRedisPubSub:CacheNullValues"] = "true" });
        var validator = provider.GetServices<IHostedService>().OfType<UiPath.Caching.Broadcast.TopicSelectionValidator>().Single();

        validator.Validate().Should().ContainSingle().Which.Should().Contain("InMemoryRedisPubSub.CacheNullValues").And.Contain("must match");
    }

    [Fact]
    public void A_flavor_that_matches_the_base_on_CacheNullValues_is_accepted()
    {
        using var provider = Build(new() { ["Caching:InMemoryRedis:CacheNullValues"] = "true" });
        var validator = provider.GetServices<IHostedService>().OfType<UiPath.Caching.Broadcast.TopicSelectionValidator>().Single();

        validator.Validate().Should().BeEmpty();
        provider.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>().Get(RedisStreams).CacheNullValues.Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_named_configure_of_an_InMemoryRedis_flavor_wins_in_either_registration_order(bool before)
    {
        using var provider = Build(
            new() { ["Caching:InMemoryRedis:Timeout"] = "00:00:02", ["Caching:InMemoryRedis:Topic"] = KnownTopicNames.RedisPubSub },
            services => services.Configure<InMemoryRedisCacheOptions>(RedisStreams, o => o.Timeout = TimeSpan.FromSeconds(7)),
            namedBefore: before);
        var options = provider.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>().Get(RedisStreams);

        options.Timeout.Should().Be(TimeSpan.FromSeconds(7));
        options.Topic.Should().Be(KnownTopicNames.RedisStreams);
        provider.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>().Get(RedisPubSub).Timeout.Should().Be(TimeSpan.FromSeconds(2));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_named_configure_of_an_InMemory_flavor_wins_in_either_registration_order(bool before)
    {
        using var provider = Build(
            new() { ["Caching:InMemory:BroadcastEnable"] = "true", ["Caching:InMemory:SizeLimit"] = "100" },
            services => services.Configure<InMemoryCacheOptions>(MemoryStreams, o => o.SizeLimit = 700),
            namedBefore: before);
        var options = provider.GetRequiredService<IOptionsMonitor<InMemoryCacheOptions>>().Get(MemoryStreams);

        options.SizeLimit.Should().Be(700);
        options.Topic.Should().Be(KnownTopicNames.RedisStreams);
        options.BroadcastEnable.Should().BeTrue("the base value still reaches what the named configure left alone");
    }

    [Fact]
    public async Task A_memory_only_host_with_no_Redis_connection_builds_and_starts()
    {
        await using var provider = BuildWithoutConnection(withBroadcast: false, pubSub: true);

        provider.GetRequiredService<ICacheFactory>().CreateCache(Memory).Name.Should().Be(Memory);
        foreach (var hosted in provider.GetServices<IHostedService>())
        {
            await hosted.StartAsync(TestContext.Current.CancellationToken);
        }
    }

    [Fact]
    public void A_broadcast_host_with_no_Redis_connection_fails_the_same_way_with_Pub_Sub_on_as_with_Streams_alone()
    {
        using var withBoth = BuildWithoutConnection(withBroadcast: true, pubSub: true);
        using var streamsOnly = BuildWithoutConnection(withBroadcast: true, pubSub: false);

        var both = () => withBoth.GetRequiredService<ICacheFactory>();
        var alone = () => streamsOnly.GetRequiredService<ICacheFactory>();

        both.Should().Throw<InvalidOperationException>();
        alone.Should().Throw<InvalidOperationException>("a broadcast host needs the Redis connection for Streams already");
    }

    private static ServiceProvider Build(Dictionary<string, string?> settings, Action<IServiceCollection>? configure = null, bool namedBefore = false)
    {
        settings["Caching:KeyNamespace"] = "app";
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        var services = new ServiceCollection();
        services.AddLogging();
        if (namedBefore)
        {
            configure?.Invoke(services);
        }

        services.AddCaching(configuration, builder => builder.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis().AddMemory());
        if (!namedBefore)
        {
            configure?.Invoke(services);
        }

        return services.BuildServiceProvider();
    }

    private static ServiceProvider BuildWithoutConnection(bool withBroadcast, bool pubSub)
    {
        var settings = new Dictionary<string, string?> { ["Caching:KeyNamespace"] = "app", ["Caching:Broadcast:RedisPubSub:Enabled"] = pubSub ? "true" : "false" };
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCaching(
            new ConfigurationBuilder().AddInMemoryCollection(settings).Build(),
            builder =>
            {
                if (withBroadcast)
                {
                    builder.AddBroadcast();
                }

                builder.AddMemory();
            });
        return services.BuildServiceProvider();
    }
}
