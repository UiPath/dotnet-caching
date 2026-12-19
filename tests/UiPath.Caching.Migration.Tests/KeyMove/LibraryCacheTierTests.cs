using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Negotiation;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>What the application's own caches must be for an instance move to carry the caches its factory builds from library cache definitions.</summary>
public sealed class LibraryCacheTierTests
{
    [Fact]
    public void A_move_to_the_application_own_connection_is_accepted_and_a_move_to_a_named_destination_is_refused()
    {
        var plain = () => LibraryCacheTier.RequireDestination(namedDestination: false);
        var named = () => LibraryCacheTier.RequireDestination(namedDestination: true);

        plain.Should().NotThrow();
        named.Should().Throw<InvalidOperationException>().WithMessage("*named destination*stays on the source*routed tier*later release*");
    }

    [Fact]
    public void A_router_with_a_library_cache_and_a_named_destination_is_refused_when_it_is_created()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:Connections:Redis:ConnectionString"] = "127.0.0.1:1",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:KeyNamespace"] = "app",
            ["Router:KeyNamespace"] = "router",
        }).Build();
        var move = new InstanceMoveOptions
        {
            Source = Substitute.For<IRedisConnector>(),
            Destination = Substitute.For<IRedisConnector>(),
            StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)),
            Groups = ["g1"],
            ClockRegressionBound = TimeSpan.FromSeconds(3),
        };
        var services = new ServiceCollection().AddLogging();
        services.AddCaching(configuration, builder => builder.AddRedisConnection().AddRedis());
        services.AddCachingRouter(
            configuration,
            router => router.UseLibraryWhen(_ => true).UseInstanceMove(move, moves => moves.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddLibraryCache(Units(), "g1")),
            "Router");
        using var provider = services.BuildServiceProvider();

        var act = () => provider.GetRequiredService<IRouter>();

        act.Should().Throw<InvalidOperationException>().WithMessage("*library cache*named destination*");
    }

    [Theory]
    [InlineData("Redis")]
    [InlineData("InMemoryRedis")]
    public void A_provider_that_is_off_and_replaced_by_one_that_keeps_no_data_in_redis_is_refused_though_its_name_keeps_data_in_redis(string named)
    {
        using var factory = Factory(KnownCacheProviderNames.InMemory, Enabled(KnownCacheProviderNames.InMemory), Disabled(KnownCacheProviderNames.InMemoryRedis), Disabled(KnownCacheProviderNames.Redis));

        var act = () => LibraryCacheTier.RequireProviders(factory, [Units(named)]);

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*provider 'InMemory'*");
    }
    [Fact]
    public void A_layered_provider_that_keeps_its_data_in_a_redis_provider_the_factory_does_not_serve_is_refused()
    {
        using var factory = Factory(KnownCacheProviderNames.InMemory, Enabled(KnownCacheProviderNames.InMemory), Enabled(KnownCacheProviderNames.InMemoryRedis), Disabled(KnownCacheProviderNames.Redis));

        var act = () => LibraryCacheTier.RequireProviders(factory, [Units(KnownCacheProviderNames.InMemoryRedis)]);

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*keeps its data in the Redis provider*'InMemory'*");
    }

    [Fact]
    public void A_provider_the_factory_serves_is_accepted()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:Connections:Redis:ConnectionString"] = "127.0.0.1:1",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:KeyNamespace"] = "app",
        }).Build();
        var services = new ServiceCollection().AddLogging();
        services.AddCaching(configuration, builder => builder.AddRedisConnection().AddRedis().AddInMemoryRedis());
        using var provider = services.BuildServiceProvider();
        var factory = provider.GetRequiredService<ICacheFactory>();

        var act = () => LibraryCacheTier.RequireProviders(factory, [Units(KnownCacheProviderNames.InMemoryRedis), Units()]);

        act.Should().NotThrow();
    }

    [Theory]
    [InlineData("Redis")]
    [InlineData("InMemoryRedis")]
    public void A_custom_provider_registered_under_a_name_of_the_library_is_refused_though_the_name_keeps_data_in_redis(string named)
    {
        using var factory = Factory(KnownCacheProviderNames.InMemory, Enabled(KnownCacheProviderNames.InMemory), Enabled(KnownCacheProviderNames.InMemoryRedis), Enabled(KnownCacheProviderNames.Redis));

        var act = () => LibraryCacheTier.RequireProviders(factory, [Units(named)]);

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*not a Redis-backed provider of the library*");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_layered_provider_with_a_key_strategy_of_its_own_is_refused_because_its_cache_composes_keys_the_move_does_not(bool providerStrategy)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:Connections:Redis:ConnectionString"] = "127.0.0.1:1",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:KeyNamespace"] = "app",
        }).Build();
        var services = new ServiceCollection().AddLogging();
        services.AddCaching(
            configuration,
            builder => builder.AddRedisConnection().AddRedis().AddInMemoryRedis(options => options.CacheKeyStrategy = providerStrategy ? new PrefixCacheKeyStrategy("tenant") : null));
        using var provider = services.BuildServiceProvider();
        var factory = provider.GetRequiredService<ICacheFactory>();

        var act = () => LibraryCacheTier.RequireProviders(factory, [Units(KnownCacheProviderNames.InMemoryRedis)]);

        if (providerStrategy)
        {
            act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*key strategy of its own*CacheKeyStrategy*");
        }
        else
        {
            act.Should().NotThrow();
        }
    }

    [Fact]
    public void A_stream_key_strategy_set_for_one_topic_is_refused_as_a_global_one_is()
    {
        var cache = new CacheOptions { KeyNamespace = "app", BroadcastEnabled = true };
        var streams = new RedisStreamsTopicOptions { Enabled = true };
        var topics = new PerTopicOptionsRegistry<RedisStreamsTopicOptions>(new ConfigurationBuilder().Build().GetSection("Topics"));
        LibraryCacheTier.ApplicationStreamPrefix(cache, streams, topics).Should().StartWith("app:", "no topic overrides the strategy yet");
        topics.Configure("units", options => options.RedisStreamKeyStrategy = Substitute.For<IRedisStreamKeyStrategy>());

        var act = () => LibraryCacheTier.ApplicationStreamPrefix(cache, streams, topics);

        act.Should().Throw<InvalidOperationException>().WithMessage("*custom RedisStreamKeyStrategy*topic*");
    }

    [Fact]
    public void The_node_list_of_the_applications_own_format_negotiation_is_a_node_list_of_the_move_and_only_as_a_hash()
    {
        var application = NodeListStore.KeyFor(new CacheOptions { KeyNamespace = "app" }, new RedisCacheOptions()).ToString();
        application.Should().StartWith("app:").And.EndWith(":nodes");
        var registration = new InstanceKeyRegistration((_, _) => null, NodeListKey: "router:s:caching:nodes", ApplicationNodeListKey: application);
        var source = Substitute.For<IDatabase>();
        source.Multiplexer.Returns(Substitute.For<IConnectionMultiplexer>());
        var destination = Substitute.For<IDatabase>();
        destination.Multiplexer.Returns(Substitute.For<IConnectionMultiplexer>());
        using var views = MoveViews.Create(source, destination, string.Empty);
        var side = new InstanceSide(views, RecordSide.Src, new MoveKeyNames(string.Empty, "lib:", cluster: false), new SideCapabilities([], ScanMode.PerShard, false, [], []), ["app:"]);

        registration.Classify(side, application, RedisType.Hash, out _).Should().Be(InstanceKeyClass.NodeList);
        registration.Classify(side, application, RedisType.String, out _).Should().Be(InstanceKeyClass.Invalid);
        registration.Classify(side, "router:s:caching:nodes", RedisType.Hash, out _).Should().Be(InstanceKeyClass.NodeList);
        new InstanceKeyRegistration((_, _) => null, NodeListKey: "router:s:caching:nodes").Classify(side, application, RedisType.Hash, out _).Should().NotBe(InstanceKeyClass.NodeList);
    }

    [Fact]
    public void The_router_gives_the_application_node_list_to_the_inventory_only_when_it_has_library_caches()
    {
        var services = new ServiceCollection().AddOptions();
        services.Configure<CacheOptions>(options => options.KeyNamespace = "app");
        services.Configure<RedisCacheOptions>(_ => { });
        using var provider = services.BuildServiceProvider();
        var move = new InstanceMoveOptions { Source = Substitute.For<IRedisConnector>(), StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), Groups = ["g1"], ClockRegressionBound = TimeSpan.FromSeconds(3) };
        var withLibrary = new RouterBuilder().UseInstanceMove(move, moves => moves.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddLibraryCache(Units(), "g1"));
        var without = new RouterBuilder().UseInstanceMove(move, moves => moves.UseLibraryKeyPrefix("lib:").AddGroup("g1"));

        RouterServiceCollectionExtensions.ApplicationNodeListKey(provider, withLibrary).Should().Be(NodeListStore.KeyFor(new CacheOptions { KeyNamespace = "app" }, new RedisCacheOptions()).ToString());
        RouterServiceCollectionExtensions.ApplicationNodeListKey(provider, without).Should().BeNull();
    }

    [Fact]
    public void A_factory_that_cannot_say_which_provider_builds_a_cache_is_refused()
    {
        var act = () => LibraryCacheTier.RequireProviders(Substitute.For<ICacheFactory>(), [Units()]);

        act.Should().Throw<InvalidOperationException>().WithMessage("*cannot say which provider*");
    }

    [Fact]
    public void The_application_stream_prefix_is_that_of_its_own_options_and_none_when_it_writes_no_stream()
    {
        var cache = new CacheOptions { KeyNamespace = "app", BroadcastEnabled = true };
        var streams = new RedisStreamsTopicOptions { Enabled = true };

        LibraryCacheTier.ApplicationStreamPrefix(cache, streams).Should().Be(new PrefixStrategy(RedisKeyspaces.Streams, cache).GetRedisKey(string.Empty).ToString()).And.StartWith("app:");
        LibraryCacheTier.ApplicationStreamPrefix(new CacheOptions { KeyNamespace = "app", BroadcastEnabled = false }, streams).Should().BeNull();
        LibraryCacheTier.ApplicationStreamPrefix(cache, new RedisStreamsTopicOptions { Enabled = false }).Should().BeNull();
        LibraryCacheTier.ApplicationStreamPrefix(null, null).Should().BeNull();
    }

    [Fact]
    public void A_custom_stream_key_strategy_of_the_application_is_refused()
    {
        var cache = new CacheOptions { KeyNamespace = "app", BroadcastEnabled = true };
        var streams = new RedisStreamsTopicOptions { Enabled = true, RedisStreamKeyStrategy = Substitute.For<IRedisStreamKeyStrategy>() };

        var act = () => LibraryCacheTier.ApplicationStreamPrefix(cache, streams);

        act.Should().Throw<InvalidOperationException>().WithMessage("*custom RedisStreamKeyStrategy*");
    }

    [Fact]
    public void A_stream_of_the_application_in_another_namespace_than_the_router_is_a_stream_of_the_move_and_not_an_invalid_key()
    {
        var router = new CacheOptions { KeyNamespace = "router", BroadcastEnabled = true };
        var application = new CacheOptions { KeyNamespace = "app", BroadcastEnabled = true };
        var streams = InstanceStreams.Of(["g1"], new Dictionary<string, RoutedEntry>(), router);

        streams.StreamPatterns.Should().Equal("router:st:*");

        streams.ApplicationPrefix = LibraryCacheTier.ApplicationStreamPrefix(application, new RedisStreamsTopicOptions { Enabled = true });

        streams.StreamPatterns.Should().Equal("router:st:*", "app:st:*");
        streams.StreamPatterns.Should().Contain(pattern => GlobPatterns.Matches(pattern, "app:st:units"));
    }

    [Fact]
    public void The_stream_a_factory_cache_receives_on_is_a_receiving_stream_of_its_group_though_no_routed_topic_names_it()
    {
        var application = new CacheOptions { KeyNamespace = "app", BroadcastEnabled = true };
        var streams = InstanceStreams.Of(["g1"], new Dictionary<string, RoutedEntry>(), new CacheOptions { KeyNamespace = "router", BroadcastEnabled = true });
        var entries = new[] { (Definition: (LibraryCacheDefinition)Units(KnownCacheProviderNames.InMemoryRedisStreams), Group: "g1"), (Units(), "g1") };

        var keys = LibraryCacheTier.ApplicationStreamKeys(entries, application, new InMemoryRedisCacheOptions()).ToArray();
        streams.AddApplicationStreams(keys);
        streams.AddApplicationStreams(keys);

        var topic = new DefaultTopicKeyStrategy(application.Separator).GetTopicKey(typeof(Item));
        var stream = new PrefixStrategy(RedisKeyspaces.Streams, application).GetRedisKey(topic).ToString();
        keys.Should().Equal([("g1", stream)], "a plain Redis cache broadcasts nothing");
        streams.KeysOf("g1").Should().Equal(stream);
        streams.KeysOf("g2").Should().BeEmpty();
    }

    [Fact]
    public void A_topic_key_strategy_of_the_provider_names_the_stream_of_a_factory_cache()
    {
        var application = new CacheOptions { KeyNamespace = "app", BroadcastEnabled = true };
        var topics = Substitute.For<ITopicKeyStrategy>();
        topics.GetTopicKey(typeof(Item)).Returns(new TopicKey("custom-topic"));

        var keys = LibraryCacheTier.ApplicationStreamKeys([(Units(KnownCacheProviderNames.InMemoryRedis), "g1")], application, new InMemoryRedisCacheOptions { TopicKeyStrategy = topics });

        keys.Should().ContainSingle().Which.Key.Should().Be(new PrefixStrategy(RedisKeyspaces.Streams, application).GetRedisKey(new TopicKey("custom-topic")).ToString());
    }

    [Fact]
    public void A_namespace_with_glob_characters_makes_stream_patterns_that_match_only_itself()
    {
        var options = new CacheOptions { KeyNamespace = "app:tenant[1]", BroadcastEnabled = true };
        var streams = InstanceStreams.Of(["g1"], new Dictionary<string, RoutedEntry>(), options);

        streams.StreamPatterns.Should().Contain(pattern => GlobPatterns.Matches(pattern, "app:tenant[1]:st:units"));
        streams.StreamPatterns.Should().NotContain(pattern => GlobPatterns.Matches(pattern, "app:tenant1:st:units"), "an unescaped bracket would read as a character class and take another tenant's streams");
    }

    [Fact]
    public void The_same_namespace_for_the_application_and_the_router_adds_no_second_stream_pattern()
    {
        var options = new CacheOptions { KeyNamespace = "app", BroadcastEnabled = true };
        var streams = InstanceStreams.Of(["g1"], new Dictionary<string, RoutedEntry>(), options);

        streams.ApplicationPrefix = LibraryCacheTier.ApplicationStreamPrefix(options, new RedisStreamsTopicOptions { Enabled = true });

        streams.StreamPatterns.Should().ContainSingle();
    }

    private static LibraryCacheDefinition<Item> Units(string provider = "Redis") =>
        LibraryCacheDefinition.Create<Item>("units", provider, new PrefixCacheKeyStrategy("org-unit"));

    private static CacheFactory Factory(string fallback, params ICacheProvider[] providers) =>
        new(Options.Create(new CacheOptions { DisabledProviderFallback = fallback }), providers);

    private static ICacheProvider Enabled(string name) => Provider(name, true);

    private static ICacheProvider Disabled(string name) => Provider(name, false);

    private static ICacheProvider Provider(string name, bool enabled)
    {
        var provider = Substitute.For<ICacheProvider>();
        provider.Name.Returns(name);
        provider.Enabled.Returns(enabled);
        return provider;
    }
}
