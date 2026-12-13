using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests;

public class InMemoryRedisFlavorTests
{
    private const string Alias = KnownCacheProviderNames.InMemoryRedis;
    private const string Streams = KnownCacheProviderNames.InMemoryRedisStreams;
    private const string PubSub = KnownCacheProviderNames.InMemoryRedisPubSub;
    private const string PubSubEnabled = "Caching:Broadcast:RedisPubSub:Enabled";

    [Fact]
    public void By_default_both_flavors_are_available_and_the_alias_shares_the_streams_instance()
    {
        using var provider = Build([]);
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.ProviderNames.Should().Contain([Streams, PubSub]).And.NotContain(Alias, "the alias is listed only while it serves its own instance");
        factory.CreateCache(Alias).Should().BeSameAs(factory.CreateCache(Streams));
        factory.CreateHashCache(Alias).Should().BeSameAs(factory.CreateHashCache(Streams));
        factory.CreateCache(Alias).Name.Should().Be(Streams);
    }

    [Fact]
    public void With_pubsub_disabled_only_the_streams_flavor_is_available()
    {
        using var provider = Build(new() { [PubSubEnabled] = "false" });
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.ProviderNames.Should().Contain(Streams).And.NotContain([Alias, PubSub]);
        factory.CreateCache(PubSub).Should().BeSameAs(factory.CreateCache(Alias), "a provider that is off gives the default cache");
    }

    [Fact]
    public void With_pubsub_enabled_both_flavors_are_available_on_their_own_topic()
    {
        using var provider = Build(new() { [PubSubEnabled] = "true" });
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.ProviderNames.Should().Contain([Streams, PubSub]).And.NotContain(Alias, "the alias is listed only while it serves its own instance");
        var streams = factory.CreateCache(Streams);
        var pubSub = factory.CreateCache(PubSub);
        pubSub.Should().NotBeSameAs(streams);
        pubSub.Name.Should().Be(PubSub);
        streams.Name.Should().Be(Streams);
        var options = provider.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>();
        options.Get(Streams).Topic.Should().Be(KnownTopicNames.RedisStreams);
        options.Get(PubSub).Topic.Should().Be(KnownTopicNames.RedisPubSub);
        factory.CreateCache(Alias).Should().BeSameAs(streams);
    }

    [Fact]
    public void A_pubsub_topic_on_InMemoryRedis_makes_the_alias_resolve_to_the_pubsub_flavor()
    {
        using var provider = Build(new() { [PubSubEnabled] = "true", ["Caching:InMemoryRedis:Topic"] = KnownTopicNames.RedisPubSub });
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.CreateCache(Alias).Should().BeSameAs(factory.CreateCache(PubSub));
        factory.CreateCache(Alias).Should().NotBeSameAs(factory.CreateCache(Streams));
        factory.CreateHashCache(Alias).Should().BeSameAs(factory.CreateHashCache(PubSub));
    }

    [Fact]
    public void A_default_topic_of_pubsub_makes_the_alias_resolve_to_the_pubsub_flavor()
    {
        using var provider = Build(new() { [PubSubEnabled] = "true", ["Caching:DefaultTopic"] = KnownTopicNames.RedisPubSub });
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.CreateCache(Alias).Should().BeSameAs(factory.CreateCache(PubSub));
    }

    [Theory]
    [InlineData("Caching:InMemoryRedis:BroadcastEnable")]
    [InlineData("Caching:BroadcastEnabled")]
    public void With_broadcast_off_the_alias_is_one_plain_instance_and_the_flavors_are_unavailable(string setting)
    {
        using var provider = Build(new() { [setting] = "false", [PubSubEnabled] = "true" });
        var factory = provider.GetRequiredService<ICacheFactory>();

        factory.ProviderNames.Should().Contain(Alias).And.NotContain([Streams, PubSub]);
        var cache = factory.CreateCache(Alias);
        cache.Name.Should().Be(Alias);
        cache.Should().BeSameAs(factory.CreateCache(Alias));
    }

    [Fact]
    public void A_flavor_section_overrides_that_flavor_only()
    {
        using var provider = Build(new()
        {
            [PubSubEnabled] = "true",
            ["Caching:InMemoryRedis:Timeout"] = "00:00:02",
            ["Caching:InMemoryRedis:Topic"] = KnownTopicNames.RedisPubSub,
            ["Caching:InMemoryRedisPubSub:Timeout"] = "00:00:03",
        });
        var options = provider.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>();

        provider.GetRequiredService<IOptions<InMemoryRedisCacheOptions>>().Value.Timeout.Should().Be(TimeSpan.FromSeconds(2));
        options.Get(Streams).Timeout.Should().Be(TimeSpan.FromSeconds(2));
        options.Get(PubSub).Timeout.Should().Be(TimeSpan.FromSeconds(3));
        options.Get(Streams).Topic.Should().Be(KnownTopicNames.RedisStreams, "the base topic selects the alias target, not a flavor's transport");
    }

    [Fact]
    public async Task A_flavor_section_that_names_the_other_transport_fails_host_start()
    {
        using var provider = Build(new() { [PubSubEnabled] = "true", ["Caching:InMemoryRedisStreams:Topic"] = KnownTopicNames.RedisPubSub });
        var validator = provider.GetServices<IHostedService>().OfType<TopicSelectionValidator>().Single();

        var start = () => validator.StartAsync(TestContext.Current.CancellationToken);

        var thrown = await start.Should().ThrowAsync<OptionsValidationException>();
        thrown.Which.Failures.Should().ContainSingle().Which.Should().Contain("InMemoryRedisStreams.Topic");
    }

    [Fact]
    public void An_alias_that_resolves_to_a_disabled_transport_fails_host_start()
    {
        using var provider = Build(new() { [PubSubEnabled] = "false", ["Caching:InMemoryRedis:Topic"] = KnownTopicNames.RedisPubSub, ["Caching:DefaultTopic"] = KnownTopicNames.RedisPubSub });
        var validator = provider.GetServices<IHostedService>().OfType<TopicSelectionValidator>().Single();

        validator.Validate().Should().NotBeEmpty();
        provider.GetRequiredService<ICacheFactory>().ProviderNames.Should().NotContain(PubSub);
    }

    [Fact]
    public void Disposing_the_container_does_not_fail_with_the_alias_and_both_flavors_built()
    {
        var provider = Build(new() { [PubSubEnabled] = "true" });
        var factory = provider.GetRequiredService<ICacheFactory>();
        factory.CreateCache(Alias);
        factory.CreateCache(PubSub);

        var dispose = provider.Dispose;

        dispose.Should().NotThrow();
    }

    private static ServiceProvider Build(Dictionary<string, string?> settings)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).AddInMemoryCollection(new Dictionary<string, string?> { ["Caching:KeyNamespace"] = "app" }).Build();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCaching(configuration, builder => builder.AddRedisConnection(o => o.ConnectionString = "localhost:1").AddRedis().AddInMemoryRedis());
        return services.BuildServiceProvider();
    }
}
