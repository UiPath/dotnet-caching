using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests;

public class InMemoryFlavorTests
{
    private const string Alias = KnownCacheProviderNames.InMemory;
    private const string Streams = KnownCacheProviderNames.InMemoryStreams;
    private const string PubSub = KnownCacheProviderNames.InMemoryPubSub;
    private const string BroadcastOn = "Caching:InMemory:BroadcastEnable";

    [Fact]
    public void By_default_broadcast_is_off_and_the_alias_is_one_plain_instance_with_no_flavors()
    {
        using var provider = Build([]);
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.ProviderNames.Should().Contain(Alias).And.NotContain([Streams, PubSub]);
        var cache = factory.CreateCache(Alias);
        cache.Name.Should().Be(Alias);
        cache.Should().BeSameAs(factory.CreateCache(Alias));
    }

    [Fact]
    public void With_broadcast_on_both_flavors_are_available_and_the_alias_shares_the_streams_instance()
    {
        using var provider = Build(new() { [BroadcastOn] = "true" });
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.ProviderNames.Should().Contain([Streams, PubSub]).And.NotContain(Alias, "the alias is listed only while it serves its own instance");
        var streams = factory.CreateCache(Streams);
        factory.CreateCache(Alias).Should().BeSameAs(streams);
        factory.CreateHashCache(Alias).Should().BeSameAs(factory.CreateHashCache(Streams));
        streams.Name.Should().Be(Streams);
        var pubSub = factory.CreateCache(PubSub);
        pubSub.Should().NotBeSameAs(streams);
        pubSub.Name.Should().Be(PubSub);
    }

    [Fact]
    public void A_pubsub_topic_on_InMemory_makes_the_alias_resolve_to_the_pubsub_flavor()
    {
        using var provider = Build(new() { [BroadcastOn] = "true", ["Caching:InMemory:Topic"] = KnownTopicNames.RedisPubSub });
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.CreateCache(Alias).Should().BeSameAs(factory.CreateCache(PubSub));
        factory.CreateHashCache(Alias).Should().BeSameAs(factory.CreateHashCache(PubSub));
        factory.CreateCache(Alias).Should().NotBeSameAs(factory.CreateCache(Streams));
    }

    [Fact]
    public void A_pubsub_flavor_is_unavailable_while_its_transport_is_disabled()
    {
        using var provider = Build(new() { [BroadcastOn] = "true", ["Caching:Broadcast:RedisPubSub:Enabled"] = "false" });
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.ProviderNames.Should().Contain(Streams).And.NotContain([Alias, PubSub]);
    }

    [Fact]
    public void Broadcast_off_for_the_app_leaves_the_alias_plain_and_the_flavors_unavailable()
    {
        using var provider = Build(new() { [BroadcastOn] = "true", ["Caching:BroadcastEnabled"] = "false" });
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.ProviderNames.Should().NotContain([Streams, PubSub]);
        factory.CreateCache(Alias).Name.Should().Be(Alias);
    }

    [Fact]
    public void A_flavor_section_overrides_that_flavor_only()
    {
        using var provider = Build(new()
        {
            [BroadcastOn] = "true",
            ["Caching:InMemory:SizeLimit"] = "100",
            ["Caching:InMemoryPubSub:SizeLimit"] = "200",
        });
        var options = provider.GetRequiredService<IOptionsMonitor<InMemoryCacheOptions>>();

        provider.GetRequiredService<IOptions<InMemoryCacheOptions>>().Value.SizeLimit.Should().Be(100);
        options.Get(Streams).SizeLimit.Should().Be(100);
        options.Get(PubSub).SizeLimit.Should().Be(200);
        options.Get(Streams).Topic.Should().Be(KnownTopicNames.RedisStreams);
        options.Get(PubSub).Topic.Should().Be(KnownTopicNames.RedisPubSub);
    }

    [Fact]
    public async Task A_flavor_section_that_names_the_other_transport_fails_host_start()
    {
        using var provider = Build(new() { [BroadcastOn] = "true", ["Caching:InMemoryStreams:Topic"] = KnownTopicNames.RedisPubSub });
        var validator = provider.GetServices<IHostedService>().OfType<UiPath.Caching.Broadcast.TopicSelectionValidator>().Single();

        var start = () => validator.StartAsync(TestContext.Current.CancellationToken);

        var thrown = await start.Should().ThrowAsync<OptionsValidationException>();
        thrown.Which.Failures.Should().ContainSingle().Which.Should().Contain("InMemoryStreams.Topic");
    }

    [Fact]
    public void InMemoryRedis_keeps_its_own_alias_next_to_the_InMemory_one()
    {
        using var provider = Build(new() { [BroadcastOn] = "true" }, withInMemoryRedis: true);
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.CreateCache(KnownCacheProviderNames.InMemoryRedis).Should().BeSameAs(factory.CreateCache(KnownCacheProviderNames.InMemoryRedisStreams));
        factory.CreateCache(KnownCacheProviderNames.InMemoryRedis).Should().NotBeSameAs(factory.CreateCache(Alias));
    }

    [Theory]
    [InlineData(null)]
    [InlineData(false)]
    [InlineData(true)]
    public void Without_configuration_each_flavor_takes_the_base_options_and_its_own_topic(bool? broadcast)
    {
        using var provider = BuildWithoutConfiguration(broadcast);
        var options = provider.GetRequiredService<IOptionsMonitor<InMemoryCacheOptions>>();
        var expectedBroadcast = broadcast ?? new InMemoryCacheOptions().BroadcastEnable;

        foreach (var (name, topic) in new[] { (Streams, KnownTopicNames.RedisStreams), (PubSub, KnownTopicNames.RedisPubSub) })
        {
            var flavor = options.Get(name);
            flavor.SizeLimit.Should().Be(100);
            flavor.BroadcastEnable.Should().Be(expectedBroadcast);
            flavor.Topic.Should().Be(topic);
        }

        provider.GetRequiredService<ICacheFactory>().ProviderNames.Should().Contain(expectedBroadcast ? [Streams, PubSub] : [Alias]);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void Flavor_section_binding_is_registered_only_when_there_is_configuration(bool hasConfiguration, bool populated)
    {
        var services = new ServiceCollection();
        var settings = populated ? new Dictionary<string, string?> { ["Caching:InMemoryPubSub:SizeLimit"] = "200" } : [];
        var configuration = hasConfiguration ? new ConfigurationBuilder().AddInMemoryCollection(settings).Build() : null;
        services.AddCaching(configuration?.GetSection("Caching"), builder => builder.AddMemory(o => o.SizeLimit = 100));

        var flavorSetups = services
            .Where(d => d.ServiceType == typeof(IConfigureOptions<InMemoryCacheOptions>))
            .Select(d => d.ImplementationInstance)
            .OfType<ConfigureNamedOptions<InMemoryCacheOptions>>()
            .Select(s => s.Name)
            .Where(name => name != Options.DefaultName);

        string[] expected = hasConfiguration ? [Streams, PubSub] : [];
        flavorSetups.Should().BeEquivalentTo(expected);
        using var provider = services.BuildServiceProvider();
        provider.GetRequiredService<IOptionsMonitor<InMemoryCacheOptions>>().Get(PubSub).SizeLimit.Should().Be(populated ? 200 : 100);
    }

    [Theory]
    [InlineData(null, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public void The_memory_providers_build_the_broadcast_factories_only_with_broadcast_on(bool? broadcast, bool built)
    {
        var services = new ServiceCollection();
        var counts = CountBroadcastFactories(services);
        services.AddCaching(builder => builder.AddMemory(o =>
        {
            if (broadcast is { } value)
            {
                o.BroadcastEnable = value;
            }
        }));
        using var provider = services.BuildServiceProvider();

        provider.GetRequiredService<ICacheFactory>().CreateCache(Alias).Should().NotBeNull();

        counts[typeof(ITopicFactory)].Should().BePositive("resolving it fails a broadcast host with no Redis connection");
        counts.Where(c => c.Key != typeof(ITopicFactory)).Should().AllSatisfy(c => (c.Value > 0).Should().Be(built, c.Key.Name));
    }

    [Theory]
    [InlineData(null, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    public void The_layered_providers_build_the_broadcast_factories_only_with_broadcast_on(bool? broadcast, bool built)
    {
        var services = new ServiceCollection();
        var counts = CountBroadcastFactories(services);
        services.AddCaching(builder => builder.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis(o =>
        {
            if (broadcast is { } value)
            {
                o.BroadcastEnable = value;
            }
        }));
        using var provider = services.BuildServiceProvider();

        provider.GetRequiredService<ICacheFactory>().ProviderNames.Should().Contain(KnownCacheProviderNames.InMemoryRedis);

        counts.Where(c => c.Key != typeof(ITopicFactory)).Should().AllSatisfy(c => (c.Value > 0).Should().Be(built, c.Key.Name));
    }

    private static Dictionary<Type, int> CountBroadcastFactories(ServiceCollection services)
    {
        var counts = new Dictionary<Type, int> { [typeof(ICacheEventFactory)] = 0, [typeof(IChangeTokenFactory)] = 0, [typeof(ITopicFactory)] = 0 };
        services.AddSingleton<ICacheEventFactory>(_ => Count<ICacheEventFactory>(counts, NullCacheEventFactory.Instance));
        services.AddSingleton<IChangeTokenFactory>(_ => Count<IChangeTokenFactory>(counts, NullChangeTokenFactory.Instance));
        services.AddSingleton<ITopicFactory>(_ => Count<ITopicFactory>(counts, NullTopicFactory.Instance));
        return counts;
    }

    private static T Count<T>(Dictionary<Type, int> counts, T instance)
    {
        counts[typeof(T)]++;
        return instance;
    }

    private static ServiceProvider BuildWithoutConfiguration(bool? broadcast)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCaching(
            builder =>
            {
                builder.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddBroadcast();
                builder.AddMemory(o =>
                {
                    o.SizeLimit = 100;
                    if (broadcast is { } value)
                    {
                        o.BroadcastEnable = value;
                    }
                });
            },
            o => o.KeyNamespace = "app");
        return services.BuildServiceProvider();
    }

    private static ServiceProvider Build(Dictionary<string, string?> settings, bool withInMemoryRedis = false)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).AddInMemoryCollection(new Dictionary<string, string?> { ["Caching:KeyNamespace"] = "app" }).Build();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCaching(configuration, builder =>
        {
            builder.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddBroadcast().AddMemory();
            if (withInMemoryRedis)
            {
                builder.AddRedis().AddInMemoryRedis();
            }
        });
        return services.BuildServiceProvider();
    }
}
