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
    public static TheoryData<string, string, bool> BroadcastKinds() => new()
    {
        { KnownCacheProviderNames.Redis, "redis", false },
        { KnownCacheProviderNames.InMemoryRedis, "broadcast-off", false },
        { KnownCacheProviderNames.InMemoryRedis, "pubsub", false },
        { KnownCacheProviderNames.InMemoryRedisPubSub, "pubsub", false },
        { KnownCacheProviderNames.InMemoryRedis, "streams", true },
        { KnownCacheProviderNames.InMemoryRedisStreams, "streams", true },
    };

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
        using var application = Application(PubSub(), builder => builder.AddRedis().AddInMemoryRedis().AddBroadcast());

        var act = () => LibraryCacheTier.RequireProviders(application.Factory, [Units(KnownCacheProviderNames.InMemoryRedis), Units()], application.Connector, application.RedisOptions);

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
        using var application = Application(PubSub(), builder => builder.AddRedis().AddInMemoryRedis(options => options.CacheKeyStrategy = providerStrategy ? new PrefixCacheKeyStrategy("tenant") : null).AddBroadcast());

        var act = () => application.Require(Units(KnownCacheProviderNames.InMemoryRedis));

        if (providerStrategy)
        {
            act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*key strategy of its own*CacheKeyStrategy*");
        }
        else
        {
            act.Should().NotThrow();
        }
    }

    [Theory]
    [InlineData(true, false, true)]
    [InlineData(false, true, true)]
    [InlineData(false, false, false)]
    public void A_layered_library_cache_that_takes_a_distributed_lock_is_refused_since_its_lock_keys_lie_outside_the_namespace(bool providerLock, bool definitionLock, bool refused)
    {
        using var application = Application(PubSub(), builder => builder.AddRedis().AddInMemoryRedis(options => options.DistributedLockEnabled = providerLock).AddBroadcast());
        var definition = LibraryCacheDefinition.Create<Item>("units", KnownCacheProviderNames.InMemoryRedis, new PrefixCacheKeyStrategy("org-unit"), definitionLock ? new CachePolicy { Lock = new LockProfile { DistributedLockEnabled = true } } : null);

        var act = () => application.Require(definition);

        if (refused)
        {
            act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*distributed lock*DistributedLockEnabled*");
        }
        else
        {
            act.Should().NotThrow();
        }
    }

    [Fact]
    public async Task A_second_service_provider_cannot_resolve_a_router_registration_the_first_one_bound()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:Connections:Redis:ConnectionString"] = "127.0.0.1:1",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:KeyNamespace"] = "app",
            ["Caching:DefaultTopic"] = KnownTopicNames.RedisPubSub,
            ["Caching:Broadcast:RedisStreams:Enabled"] = "false",
            ["Caching:Broadcast:RedisPubSub:Enabled"] = "true",
            ["Router:KeyNamespace"] = "router",
        }).Build();
        var move = new InstanceMoveOptions
        {
            Source = Substitute.For<IRedisConnector>(),
            StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)),
            Groups = ["g1"],
            ClockRegressionBound = TimeSpan.FromSeconds(3),
        };
        var services = new ServiceCollection().AddLogging();
        services.AddCaching(configuration, builder => builder.AddRedisConnection().AddRedis().AddInMemoryRedis().AddBroadcast());
        services.AddCachingRouter(
            configuration,
            router => router.UseLibraryWhen(_ => true).UseInstanceMove(move, moves => moves.UseLibraryKeyPrefix("app:").AddGroup("g1").AddLibraryCache(Units(KnownCacheProviderNames.InMemoryRedis), "g1")),
            "Router");
        await using var first = services.BuildServiceProvider();
        await using var second = services.BuildServiceProvider();

        first.GetRequiredService<IRouter>();
        var act = () => second.GetRequiredService<IRouter>();

        act.Should().Throw<InvalidOperationException>().WithMessage("*one service provider*new service collection*");
    }

    [Fact]
    public async Task A_router_refused_for_a_library_key_it_cannot_leave_to_the_application_is_refused_again_by_the_next_resolution()
    {
        var settings = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:Connections:Redis:ConnectionString"] = "127.0.0.1:1",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:KeyNamespace"] = "app",
            ["Caching:DefaultTopic"] = KnownTopicNames.RedisPubSub,
            ["Caching:Broadcast:RedisStreams:Enabled"] = "false",
            ["Caching:Broadcast:RedisPubSub:Enabled"] = "true",
            ["Router:KeyNamespace"] = "router",
        }).Build();
        var move = new InstanceMoveOptions { Source = Substitute.For<IRedisConnector>(), StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), Groups = ["g1"], ClockRegressionBound = TimeSpan.FromSeconds(3) };
        var nodeList = NodeListStore.KeyFor(new CacheOptions { KeyNamespace = "app" }, new RedisCacheOptions()).ToString();
        var covering = LibraryCacheDefinition.Create<Item>("units", KnownCacheProviderNames.InMemoryRedis, new PrefixCacheKeyStrategy(nodeList["app:s:".Length..nodeList.LastIndexOf(':')]));
        var services = new ServiceCollection().AddLogging();
        services.AddSingleton(new FormatNegotiation { Advertisement = new NodeAdvertisement("library", "instance", [], new Dictionary<string, IReadOnlyList<string>>()) });
        services.AddCaching(settings, builder => builder.AddRedisConnection().AddRedis().AddInMemoryRedis().AddBroadcast());
        services.AddCachingRouter(
            settings,
            router => router.UseLibraryWhen(_ => true).UseInstanceMove(move, moves => moves.UseLibraryKeyPrefix("app:").AddGroup("g1").AddLibraryCache(covering, "g1")),
            "Router");
        await using var provider = services.BuildServiceProvider();

        var first = () => provider.GetRequiredService<IRouter>();
        var second = () => provider.GetRequiredService<IRouter>();

        first.Should().Throw<InvalidOperationException>().WithMessage("*'units'*node list*");
        second.Should().Throw<InvalidOperationException>().WithMessage("*'units'*node list*", "a refusal leaves no setup behind to skip the checks");
    }
    [Theory]
    [InlineData(true, false, true)]
    [InlineData(false, true, true)]
    [InlineData(false, false, false)]
    public void A_layered_library_cache_that_rehydrates_is_refused_since_its_rehydration_locks_lie_outside_the_namespace(bool providerDefault, bool definitionPolicy, bool refused)
    {
        using var application = Application(PubSub(), builder => builder.AddRedis().AddInMemoryRedis().AddBroadcast().Services.AddSingleton(Policies(providerDefault)));
        var definition = LibraryCacheDefinition.Create<Item>("units", KnownCacheProviderNames.InMemoryRedis, new PrefixCacheKeyStrategy("org-unit"), definitionPolicy ? new CachePolicy { RehydrateEnabled = true, Rehydrate = new RehydrateOptions() } : null);

        var act = () => application.Require(definition);

        if (refused)
        {
            act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*rehydrates*rehydrate:*RehydrateEnabled*");
        }
        else
        {
            act.Should().NotThrow();
        }
    }

    [Fact]
    public void A_policy_a_definition_supplies_is_used_as_it_is_so_the_default_rehydration_does_not_count_when_it_does_not_name_one()
    {
        using var rehydrating = Application(PubSub(), builder => builder.AddRedis().AddInMemoryRedis().AddBroadcast().Services.AddSingleton(Policies(true)));
        var expirationOnly = LibraryCacheDefinition.Create<Item>("units", KnownCacheProviderNames.InMemoryRedis, new PrefixCacheKeyStrategy("org-unit"), new CachePolicy { LocalExpiration = TimeSpan.FromSeconds(5) });
        var noPolicy = Units(KnownCacheProviderNames.InMemoryRedis);

        var supplied = () => rehydrating.Require(expirationOnly);
        var defaulted = () => rehydrating.Require(noPolicy);

        supplied.Should().NotThrow("the cache uses a supplied policy whole, without the default's rehydration merged in");
        defaulted.Should().Throw<InvalidOperationException>().WithMessage("*rehydrates*");
    }

    [Fact]
    public void A_definition_that_turns_a_lock_or_rehydration_off_is_accepted_whatever_its_provider_defaults_to()
    {
        using var locking = Application(PubSub(), builder => builder.AddRedis().AddInMemoryRedis(options => options.DistributedLockEnabled = true).AddBroadcast());
        using var rehydrating = Application(PubSub(), builder => builder.AddRedis().AddInMemoryRedis().AddBroadcast().Services.AddSingleton(Policies(true)));
        var noLock = LibraryCacheDefinition.Create<Item>("units", KnownCacheProviderNames.InMemoryRedis, new PrefixCacheKeyStrategy("org-unit"), new CachePolicy { Lock = new LockProfile { DistributedLockEnabled = false } });
        var noRehydration = LibraryCacheDefinition.Create<Item>("units", KnownCacheProviderNames.InMemoryRedis, new PrefixCacheKeyStrategy("org-unit"), new CachePolicy { RehydrateEnabled = false });

        var lockOff = () => locking.Require(noLock);
        var lockDefault = () => locking.Require(Units(KnownCacheProviderNames.InMemoryRedis));
        var rehydrationOff = () => rehydrating.Require(noRehydration);
        var rehydrationDefault = () => rehydrating.Require(Units(KnownCacheProviderNames.InMemoryRedis));

        lockOff.Should().NotThrow("the definition's own setting wins over the provider's default");
        lockDefault.Should().Throw<InvalidOperationException>().WithMessage("*distributed lock*");
        rehydrationOff.Should().NotThrow();
        rehydrationDefault.Should().Throw<InvalidOperationException>().WithMessage("*rehydrates*");
    }

    [Fact]
    public void A_provider_that_turns_its_lock_off_wins_over_a_global_default_that_turns_it_on()
    {
        using var off = Application(PubSub(), builder => builder.AddRedis().AddInMemoryRedis(options => options.DistributedLockEnabled = false).AddBroadcast().Services.AddSingleton(Policies(false, distributedLock: true)));
        using var unset = Application(PubSub(), builder => builder.AddRedis().AddInMemoryRedis().AddBroadcast().Services.AddSingleton(Policies(false, distributedLock: true)));

        var providerOff = () => off.Require(Units(KnownCacheProviderNames.InMemoryRedis));
        var globalOn = () => unset.Require(Units(KnownCacheProviderNames.InMemoryRedis));

        providerOff.Should().NotThrow("the provider's own setting is nearer than the global default");
        globalOn.Should().Throw<InvalidOperationException>().WithMessage("*distributed lock*");
    }

    [Fact]
    public void The_application_stream_prefix_is_held_only_when_a_streams_provider_is_registered()
    {
        static ServiceProvider Root(bool streamsProvider)
        {
            var services = new ServiceCollection().AddOptions();
            services.Configure<CacheOptions>(options => options.KeyNamespace = "app");
            if (streamsProvider)
            {
                services.AddSingleton<RedisStreamsTopicProvider>(_ => null!);
            }

            services.Configure<RedisStreamsTopicOptions>(_ => { });
            return services.BuildServiceProvider();
        }

        var with = InstanceStreams.Of([], new Dictionary<string, RoutedEntry>(), new CacheOptions { KeyNamespace = "router" });
        var without = InstanceStreams.Of([], new Dictionary<string, RoutedEntry>(), new CacheOptions { KeyNamespace = "router" });

        LibraryCacheTier.HoldApplicationStreams(Root(true), with);
        LibraryCacheTier.HoldApplicationStreams(Root(false), without);

        with.ApplicationPrefix.Should().StartWith("app:");
        without.ApplicationPrefix.Should().BeNull("with no Streams provider the application writes no stream, whatever its options default to");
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
    public void The_router_gives_the_application_node_list_to_the_inventory_only_when_it_has_library_caches_and_a_negotiation_that_writes_it()
    {
        var services = new ServiceCollection().AddOptions();
        services.Configure<CacheOptions>(options => options.KeyNamespace = "app");
        services.Configure<RedisCacheOptions>(_ => { });
        services.AddSingleton(new FormatNegotiation { Advertisement = new NodeAdvertisement("library", "instance", [], new Dictionary<string, IReadOnlyList<string>>()) });
        using var provider = services.BuildServiceProvider();
        var inactive = new ServiceCollection().AddOptions();
        inactive.Configure<CacheOptions>(options => options.KeyNamespace = "app");
        inactive.Configure<RedisCacheOptions>(_ => { });
        inactive.AddSingleton(FormatNegotiation.Inactive);
        using var idle = inactive.BuildServiceProvider();
        var move = new InstanceMoveOptions { Source = Substitute.For<IRedisConnector>(), StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), Groups = ["g1"], ClockRegressionBound = TimeSpan.FromSeconds(3) };
        var withLibrary = new RouterBuilder().UseInstanceMove(move, moves => moves.UseLibraryKeyPrefix("lib:").AddGroup("g1").AddLibraryCache(Units(), "g1"));
        var without = new RouterBuilder().UseInstanceMove(move, moves => moves.UseLibraryKeyPrefix("lib:").AddGroup("g1"));

        RouterServiceCollectionExtensions.ApplicationNodeListKey(provider, withLibrary).Should().Be(NodeListStore.KeyFor(new CacheOptions { KeyNamespace = "app" }, new RedisCacheOptions()).ToString());
        RouterServiceCollectionExtensions.ApplicationNodeListKey(provider, without).Should().BeNull();
        RouterServiceCollectionExtensions.ApplicationNodeListKey(idle, withLibrary).Should().BeNull("with no negotiation the name is a key a factory cache may write");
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

    [Theory]
    [MemberData(nameof(BroadcastKinds))]
    public void A_factory_cache_is_accepted_unless_it_broadcasts_over_streams(string provider, string kind, bool refused)
    {
        using var application = kind switch
        {
            "redis" => Application(Streams(), builder => builder.AddRedis()),
            "broadcast-off" => Application(Streams(), builder => builder.AddRedis().AddInMemoryRedis(options => options.BroadcastEnable = false).AddBroadcast()),
            "pubsub" => Application(PubSub(), builder => builder.AddRedis().AddInMemoryRedis().AddBroadcast()),
            _ => Application(Streams(), builder => builder.AddRedis().AddInMemoryRedis().AddBroadcast()),
        };

        var act = () => application.Require(Units(provider));

        if (refused)
        {
            act.Should().Throw<InvalidOperationException>().WithMessage("*library cache 'units' broadcasts over Redis Streams; instance move support for it comes with routed broadcast*");
        }
        else
        {
            act.Should().NotThrow();
        }
    }

    [Fact]
    public void A_factory_cache_with_broadcast_off_for_the_whole_application_is_accepted()
    {
        var settings = Streams();
        settings["Caching:BroadcastEnabled"] = "false";
        using var application = Application(settings, builder => builder.AddRedis().AddInMemoryRedis().AddBroadcast());

        var act = () => application.Require(Units(KnownCacheProviderNames.InMemoryRedis));

        act.Should().NotThrow();
    }

    [Fact]
    public void A_redis_provider_built_with_a_connector_or_options_of_its_own_is_refused()
    {
        using var application = Application(Streams(), builder => builder.AddRedis());
        var other = Substitute.For<IRedisConnector>();

        var connector = () => LibraryCacheTier.RequireProviders(application.Factory, [Units()], other, application.RedisOptions);
        var options = () => LibraryCacheTier.RequireProviders(application.Factory, [Units()], application.Connector, new RedisCacheOptions());

        connector.Should().Throw<InvalidOperationException>().WithMessage("*'units'*application's own Redis connector and options*");
        options.Should().Throw<InvalidOperationException>().WithMessage("*'units'*application's own Redis connector and options*");
    }

    [Fact]
    public void A_topic_no_provider_is_registered_for_that_resolves_to_streams_is_refused()
    {
        using var application = Application(Streams(), builder => builder.AddRedis().AddInMemoryRedis(options => options.Topic = "unregistered").AddBroadcast());

        var act = () => application.Require(Units(KnownCacheProviderNames.InMemoryRedis));

        act.Should().Throw<InvalidOperationException>().WithMessage("*library cache 'units' broadcasts over Redis Streams*");
    }

    [Fact]
    public void A_redis_provider_with_cache_options_of_its_own_is_refused()
    {
        using var application = Application(Streams(), builder => builder.AddRedis());

        var act = () => LibraryCacheTier.RequireProviders(application.Factory, [Units()], application.Connector, application.RedisOptions, new CacheOptions { KeyNamespace = "app" });

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*application's own Redis connector and options*");
    }

    [Fact]
    public void A_layered_provider_that_builds_its_redis_tier_from_another_factory_is_refused()
    {
        using var application = Application(PubSub(), builder => builder.AddRedis().AddInMemoryRedis().AddBroadcast());
        using var other = new CacheFactory(Options.Create(application.CacheOptions), application.Providers);

        var act = () => LibraryCacheTier.RequireProviders(other, [Units(KnownCacheProviderNames.InMemoryRedis)], application.Connector, application.RedisOptions, application.CacheOptions);

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*another cache factory*");
    }

    [Fact]
    public void A_custom_redis_key_strategy_factory_is_refused()
    {
        using var application = Application(Streams(), builder => builder.AddRedis());
        application.RedisOptions.RedisKeyStrategyFactory = Substitute.For<IRedisKeyStrategyFactory>();

        var act = () => application.Require(Units());

        act.Should().Throw<InvalidOperationException>().WithMessage("*'units'*custom IRedisKeyStrategyFactory*");
    }
    [Fact]
    public void A_flavor_whose_named_topic_resolves_to_streams_is_refused_whatever_its_name_says()
    {
        var settings = PubSub();
        settings["Caching:Broadcast:RedisStreams:Enabled"] = "true";
        settings["Caching:InMemoryRedisPubSub:Topic"] = KnownTopicNames.RedisStreams;
        using var application = Application(settings, builder => builder.AddRedis().AddInMemoryRedis().AddBroadcast());

        var act = () => application.Require(Units(KnownCacheProviderNames.InMemoryRedisPubSub));

        act.Should().Throw<InvalidOperationException>().WithMessage("*library cache 'units' broadcasts over Redis Streams*");
    }

    [Fact]
    public void A_flavor_named_for_streams_whose_topic_is_pubsub_is_accepted()
    {
        var settings = PubSub();
        settings["Caching:Broadcast:RedisStreams:Enabled"] = "true";
        settings["Caching:InMemoryRedisStreams:Topic"] = KnownTopicNames.RedisPubSub;
        using var application = Application(settings, builder => builder.AddRedis().AddInMemoryRedis().AddBroadcast());

        var act = () => application.Require(Units(KnownCacheProviderNames.InMemoryRedisStreams));

        act.Should().NotThrow();
    }
    private static Dictionary<string, string?> Streams() => new()
    {
        ["Caching:DefaultTopic"] = KnownTopicNames.RedisStreams,
        ["Caching:Broadcast:RedisStreams:Enabled"] = "true",
        ["Caching:Broadcast:RedisPubSub:Enabled"] = "false",
    };

    private static Dictionary<string, string?> PubSub() => new()
    {
        ["Caching:DefaultTopic"] = KnownTopicNames.RedisPubSub,
        ["Caching:Broadcast:RedisStreams:Enabled"] = "false",
        ["Caching:Broadcast:RedisPubSub:Enabled"] = "true",
    };

    private static Running Application(Dictionary<string, string?> settings, Action<ICachingBuilder> configure)
    {
        settings["Caching:Connections:Redis:ConnectionString"] = "127.0.0.1:1";
        settings["Caching:Connections:Redis:WarmUpOnStart"] = "false";
        settings["Caching:KeyNamespace"] = "app";
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        var services = new ServiceCollection().AddLogging();
        services.AddCaching(configuration, builder => configure(builder.AddRedisConnection()));
        return new Running(services.BuildServiceProvider());
    }

    private static ICachePolicyFactory Policies(bool rehydrate, bool distributedLock = false)
    {
        var factory = Substitute.For<ICachePolicyFactory>();
        factory.Default.Returns(rehydrate || distributedLock ? new CachePolicy { RehydrateEnabled = rehydrate ? true : null, Rehydrate = rehydrate ? new RehydrateOptions() : null, Lock = distributedLock ? new LockProfile { DistributedLockEnabled = true } : null } : null);
        return factory;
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

    private sealed class Running(ServiceProvider provider) : IDisposable
    {
        public ICacheFactory Factory => provider.GetRequiredService<ICacheFactory>();

        public IRedisConnector Connector => provider.GetRequiredService<IRedisConnector>();

        public RedisCacheOptions RedisOptions => provider.GetRequiredService<IOptions<RedisCacheOptions>>().Value;

        public CacheOptions CacheOptions => provider.GetRequiredService<IOptions<CacheOptions>>().Value;

        public IEnumerable<ICacheProvider> Providers => provider.GetServices<ICacheProvider>();

        public void Require(LibraryCacheDefinition definition) => LibraryCacheTier.RequireProviders(Factory, [definition], Connector, RedisOptions, CacheOptions);

        public void Dispose() => provider.Dispose();
    }
}
