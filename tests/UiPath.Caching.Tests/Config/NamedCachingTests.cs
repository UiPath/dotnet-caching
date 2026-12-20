using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using UiPath.Caching.Config;
using UiPath.Caching.Locking;
using UiPath.Caching.Queue.Config;
using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Config;

/// <summary>Nothing connects: <see cref="RedisConnector"/> is lazy, warm-up and planned maintenance are off.</summary>
public class NamedCachingTests
{
    private const string Name = "SecondaryRedis";

    [Fact]
    public void Nothing_that_touches_redis_or_local_memory_is_shared_between_the_stacks()
    {
        using var root = Build();

        root.GetRequiredKeyedService<IRedisConnector>(Name).Should().NotBeSameAs(root.GetRequiredService<IRedisConnector>());
        root.GetRequiredKeyedService<ICacheFactory>(Name).Should().NotBeSameAs(root.GetRequiredService<ICacheFactory>());
        root.GetRequiredKeyedService<IQueueCacheFactory>(Name).Should().NotBeSameAs(root.GetRequiredService<IQueueCacheFactory>());
        root.GetRequiredKeyedService<IDistributedLock>(Name).Should().NotBeSameAs(root.GetRequiredService<IDistributedLock>());
        root.GetRequiredKeyedService<ICache>(Name).Should().NotBeSameAs(root.GetRequiredService<ICacheFactory>().CreateCache());
        root.GetRequiredKeyedService<IHashCache>(Name).Should().NotBeSameAs(root.GetRequiredService<ICacheFactory>().CreateHashCache());
        root.GetRequiredKeyedService<ISetCache>(Name).Should().NotBeSameAs(root.GetRequiredService<ISetCache>());
        // The multilayer caches' L1 comes from the memory cache factory, so a separate factory means separate L1s.
        Child(root).GetRequiredService<IMemoryCacheFactory>().Should().NotBeSameAs(root.GetRequiredService<IMemoryCacheFactory>());

        root.GetRequiredService<IOptions<RedisConnectionOptions>>().Value.ConnectionString.Should().Be("primary:6379");
        Child(root).GetRequiredService<IOptions<RedisConnectionOptions>>().Value.ConnectionString.Should().Be("secondary:6380");
    }

    [Fact]
    public async Task Local_memory_is_per_stack()
    {
        using var root = Build();
        var primary = root.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemory);
        var secondary = root.GetRequiredKeyedService<ICacheFactory>(Name).CreateCache(KnownCacheProviderNames.InMemory);

        var token = TestContext.Current.CancellationToken;
        await primary.SetAsync("k", "v", policy: null, token: token);

        (await primary.GetAsync<string>("k", policy: null, token: token)).Should().Be("v");
        (await secondary.GetAsync<string>("k", policy: null, token: token)).Should().BeNull();
    }

    [Fact]
    public void A_stack_on_the_primarys_server_is_refused_without_naming_the_connection_string()
    {
        using var root = Build(("Caching:Connections:SecondaryRedis:ConnectionString", "PRIMARY:6379,password=hunter2"),
            ("Caching:Connections:Redis:ConnectionString", "primary:6379,password=hunter2"));

        var act = () => root.GetRequiredKeyedService<ICacheFactory>(Name);

        var message = act.Should().Throw<InvalidOperationException>()
            .WithMessage("*same ConnectionString as the application's primary*").Which.Message;
        // A connection string carries credentials and this lands in startup logs.
        message.Should().NotContain("hunter2").And.NotContain("6379");
    }

    [Fact]
    public void A_stack_matching_a_primary_connection_configured_in_code_is_refused()
    {
        using var root = Build(register: (services, configuration) =>
        {
            services.AddCaching(configuration, b => b.AddRedisConnection(o => o.ConnectionString = "code:1").AddRedis());
            services.AddNamedCaching(Name, configuration, NamedChain, configureConnection: o => o.ConnectionString = "code:1");
        });

        var act = () => root.GetRequiredKeyedService<ICacheFactory>(Name);

        act.Should().Throw<InvalidOperationException>().WithMessage("*same ConnectionString as the application's primary*");
    }

    [Fact]
    public void The_keyed_caches_survive_a_disabled_stack()
    {
        using var root = Build(("Caching:Enabled", "false"));

        root.GetRequiredKeyedService<ICache<string>>(Name).Should().NotBeNull();
        root.GetRequiredKeyedService<IHashCache<string>>(Name).Should().NotBeNull();
        root.GetRequiredKeyedService<ISetCache<string>>(Name).Should().NotBeNull();
        // Nothing registers one when caching is off; the typed caches fall back to the factory's policy.
        root.GetKeyedService<ICachePolicyFactory>(Name).Should().BeNull();
    }

    /// <summary>A strategy that throws proves it was used: dropped from a constructor, the default silently takes over.</summary>
    [Fact]
    public async Task A_key_strategy_registered_in_the_stack_reaches_each_of_its_typed_caches()
    {
        using var root = Build(register: (services, configuration) =>
        {
            services.AddCaching(configuration, RootChain);
            services
                .AddNamedCaching(
                    Name,
                    configuration,
                    NamedChain,
                    configureServices: (child, _) => child.AddSingleton<ICacheKeyStrategy>(new ThrowingCacheKeyStrategy()))
                .ExposeQueueCaches();
        });
        var token = TestContext.Current.CancellationToken;

        root.GetRequiredKeyedService<ICacheKeyStrategy>(Name).Should().BeOfType<ThrowingCacheKeyStrategy>();

        var cache = async () => await root.GetRequiredKeyedService<ICache<string>>(Name).GetAsync("k", token);
        var hashCache = async () => await root.GetRequiredKeyedService<IHashCache<string>>(Name).GetAsync("h", token);
        var setCache = async () => await root.GetRequiredKeyedService<ISetCache<string>>(Name).MembersAsync("s", token);

        (await cache.Should().ThrowAsync<NotSupportedException>()).WithMessage("*k*");
        (await hashCache.Should().ThrowAsync<NotSupportedException>()).WithMessage("*h*");
        (await setCache.Should().ThrowAsync<NotSupportedException>()).WithMessage("*s*");
    }

    [Fact]
    public void Named_stack_sees_its_own_and_forwarded_serializers()
    {
        var shared = new FakeValueSerializer(0x10);
        var own = new FakeValueSerializer(0x11);
        using var root = Build(register: (services, configuration) =>
        {
            services.AddCaching(configuration, b => b.AddRedisConnection().AddRedis().AddValueSerializer("shared", shared.FormatIds, _ => shared));
            services.AddNamedCaching(Name, configuration, b => b.AddRedis().AddValueSerializer("own", own.FormatIds, _ => own));
        });

        var registry = Child(root).GetRequiredService<ValueSerializerRegistry>();

        registry.Resolve("shared").Should().BeSameAs(shared);
        registry.Resolve("own").Should().BeSameAs(own);
        root.GetRequiredService<ValueSerializerRegistry>().TryResolve("own", out _).Should().BeFalse();
    }

    [Fact]
    public void A_stacks_own_serializer_replaces_a_forwarded_one_of_the_same_name()
    {
        var forwarded = new FakeValueSerializer(0x10);
        var own = new FakeValueSerializer(0x10);
        using var root = Build(register: (services, configuration) =>
        {
            services.AddCaching(configuration, b => b.AddRedisConnection().AddRedis().AddValueSerializer("allocated", [0x05], _ => new FakeValueSerializer(0x05)).AddValueSerializer("fast", forwarded.FormatIds, _ => forwarded));
            services.AddNamedCaching(Name, configuration, b => b.AddRedis().AddValueSerializer("allocated", [0x05], _ => new FakeValueSerializer(0x05)).AddValueSerializer("fast", own.FormatIds, _ => own));
        });

        var registry = Child(root).GetRequiredService<ValueSerializerRegistry>();

        registry.Resolve("fast").Should().BeSameAs(own);
        registry.TryGetByFormat(0x05, out _).Should().BeTrue();
    }

    [Fact]
    public void A_forwarded_serializer_is_disposed_once_by_the_application()
    {
        var shared = new DisposableFakeValueSerializer(0x10);
        var root = Build(register: (services, configuration) =>
        {
            services.AddCaching(configuration, b => b.AddRedisConnection().AddRedis().AddValueSerializer("shared", shared.FormatIds, _ => shared));
            services.AddNamedCaching(Name, configuration, b => b.AddRedis());
        });
        _ = Child(root).GetRequiredService<ValueSerializerRegistry>();

        root.Dispose();

        shared.Disposed.Should().Be(1);
    }

    [Fact]
    public void A_forwarded_serializer_keeps_an_allocated_id()
    {
        using var root = Build(register: (services, configuration) =>
        {
            services.AddCaching(configuration, b => b.AddRedisConnection().AddRedis().AddValueSerializer("allocated", [0x05], _ => new FakeValueSerializer(0x05)));
            services.AddNamedCaching(Name, configuration, b => b.AddRedis());
        });

        Child(root).GetRequiredService<ValueSerializerRegistry>().TryGetByFormat(0x05, out _).Should().BeTrue();
    }

    [Fact]
    public void A_stack_without_caching_on_the_application_container_is_refused()
    {
        using var root = Build(register: (services, configuration) => services.AddNamedCaching(Name, configuration, NamedChain));

        var act = () => root.GetRequiredKeyedService<ICacheFactory>(Name);

        act.Should().Throw<InvalidOperationException>().WithMessage("*no caching on the application's container*");
    }

    [Fact]
    public void Only_the_application_container_runs_the_start_up_warm_up()
    {
        using var root = Build();

        root.GetServices<IHostedService>().OfType<StartupWarmUp>().Should().ContainSingle();
        Child(root).GetServices<IHostedService>().OfType<StartupWarmUp>().Should().BeEmpty();
    }

    [Fact]
    public void A_service_the_stack_does_not_register_reads_as_absent()
    {
        // Planned maintenance is off in the base settings, so neither container registers one.
        using var root = Build();

        root.GetKeyedService<IRedisPlannedMaintenance>(Name).Should().BeNull();
        root.GetService<IRedisPlannedMaintenance>().Should().BeNull();
    }

    [Fact]
    public void The_keyed_caches_are_the_stacks_own_and_typed_ones_resolve()
    {
        using var root = Build();
        var factory = root.GetRequiredKeyedService<ICacheFactory>(Name);

        root.GetRequiredKeyedService<ICache>(Name).Should().BeSameAs(factory.CreateCache());
        root.GetRequiredKeyedService<IHashCache>(Name).Should().BeSameAs(factory.CreateHashCache());
        root.GetRequiredKeyedService<ICache<string>>(Name).Name.Should().Be(root.GetRequiredKeyedService<ICache>(Name).Name);
        root.GetRequiredKeyedService<IHashCache<string>>(Name).Should().NotBeNull();
        root.GetRequiredKeyedService<ISetCache<string>>(Name).Should().NotBeNull();
    }

    [Fact]
    public void A_stacks_factory_gives_the_disabled_provider_fallback_for_a_known_provider_it_does_not_register()
    {
        using var root = Build(("Caching:DisabledProviderFallback", KnownCacheProviderNames.InMemory));
        var factory = root.GetRequiredKeyedService<ICacheFactory>(Name);
        var inMemory = factory.CreateCache(KnownCacheProviderNames.InMemory).Name;

        inMemory.Should().NotBe(factory.CreateCache(KnownCacheProviderNames.Redis).Name);
        // The stack registers no InMemoryRedis, so the known name degrades to DisabledProviderFallback.
        factory.CreateCache<string>(KnownCacheProviderNames.InMemoryRedis).Name.Should().Be(inMemory);
        factory.CreateHashCache(KnownCacheProviderNames.InMemoryRedis).Name.Should().Be(factory.CreateHashCache(KnownCacheProviderNames.InMemory).Name);
        factory.Invoking(f => f.CreateCache("Redsi")).Should().Throw<ArgumentException>();
    }

    [Fact]
    public void Everything_but_the_connection_is_the_same_configuration()
    {
        using var root = Build(("Caching:Redis:KeyPrefix", "shared"), ("Caching:Connections:Redis:ConnectionStringExtraParams", "syncTimeout=1234"));
        var child = Child(root);

        child.GetRequiredService<IOptions<CacheOptions>>().Value.KeyNamespace.Should().Be("app");
        child.GetRequiredService<IOptions<RedisCacheOptions>>().Value.KeyPrefix.Should().Be("shared");
        // A connection key the stack's section leaves unset keeps the primary connection's value.
        child.GetRequiredService<IOptions<RedisConnectionOptions>>().Value.ConnectionStringExtraParams.Should().Be("syncTimeout=1234");
    }

    [Fact]
    public void A_connection_key_of_the_stack_overrides_only_that_key()
    {
        using var root = Build(("Caching:Connections:SecondaryRedis:ConnectionStringExtraParams", "syncTimeout=9"));

        Child(root).GetRequiredService<IOptions<RedisConnectionOptions>>().Value.ConnectionStringExtraParams.Should().Be("syncTimeout=9");
        root.GetRequiredService<IOptions<RedisConnectionOptions>>().Value.ConnectionStringExtraParams.Should().BeNull();
    }

    [Fact]
    public void Typed_timeouts_inherit_and_override_by_key()
    {
        using var root = Build(
            ("Caching:Connections:Redis:ConnectTimeout", "0:00:02"),
            ("Caching:Connections:Redis:SyncTimeout", "0:00:03"),
            ("Caching:Connections:Redis:AsyncTimeout", "0:00:04"),
            ("Caching:Connections:SecondaryRedis:SyncTimeout", "0:00:05"),
            ("Caching:Connections:SecondaryRedis:ConnectionStringExtraParams", "connectRetry=2"));

        var primary = root.GetRequiredService<IRedisConfigurationOptionsProvider>().GetConfiguration();
        var secondary = Child(root).GetRequiredService<IRedisConfigurationOptionsProvider>().GetConfiguration();
        (primary.ConnectTimeout, primary.SyncTimeout, primary.AsyncTimeout).Should().Be((2000, 3000, 4000));
        (secondary.ConnectTimeout, secondary.SyncTimeout, secondary.AsyncTimeout).Should().Be((2000, 5000, 4000));
    }

    [Theory]
    [InlineData("ConnectTimeout", "connectTimeout")]
    [InlineData("SyncTimeout", "syncTimeout")]
    [InlineData("AsyncTimeout", "asyncTimeout")]
    public void An_inherited_typed_timeout_overrides_the_named_connection_string(string property, string key)
    {
        using var root = Build(
            ($"Caching:Connections:Redis:{property}", "0:00:02"),
            ("Caching:Connections:SecondaryRedis:ConnectionString", $"secondary:6380,{key}=1307"));

        var config = Child(root).GetRequiredService<IRedisConfigurationOptionsProvider>().GetConfiguration();

        config.ToString(includePassword: false).Split(',').Should().Contain($"{key}=2000");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void An_explicit_named_timeout_overrides_both_the_primary_timeout_and_connection_string(bool configureFromCode)
    {
        (string Path, string? Value)[] configuredTimeout = configureFromCode
            ? []
            : [("Caching:Connections:SecondaryRedis:SyncTimeout", "0:00:03")];
        using var root = Build(
            register: (services, configuration) =>
            {
                services.AddCaching(configuration, RootChain);
                services.AddNamedCaching(Name, configuration, NamedChain, configureConnection: configureFromCode
                    ? options => options.SyncTimeout = TimeSpan.FromSeconds(3)
                    : null);
            },
            [
                ("Caching:Connections:Redis:SyncTimeout", "0:00:02"),
                ("Caching:Connections:SecondaryRedis:ConnectionString", "secondary:6380,syncTimeout=1307"),
                .. configuredTimeout,
            ]);

        var config = Child(root).GetRequiredService<IRedisConfigurationOptionsProvider>().GetConfiguration();

        config.SyncTimeout.Should().Be(3000);
    }

    [Fact]
    public void ConfigureConnection_runs_after_both_sections()
    {
        using var root = Build(register: (services, configuration) =>
        {
            services.AddCaching(configuration, RootChain);
            services.AddNamedCaching(Name, configuration, NamedChain, configureConnection: o => o.ConnectionString = "code:1");
        });

        Child(root).GetRequiredService<IOptions<RedisConnectionOptions>>().Value.ConnectionString.Should().Be("code:1");
    }

    [Fact]
    public void A_separate_section_is_bound_when_asked_for()
    {
        using var root = Build(
            register: (services, configuration) =>
            {
                services.AddCaching(configuration, RootChain);
                services.AddNamedCaching("cold", configuration, NamedChain, sectionName: "CachingCold");
            },
            ("CachingCold:KeyNamespace", "cold"),
            ("CachingCold:DefaultCache", KnownCacheProviderNames.Redis),
            ("CachingCold:Connections:cold:ConnectionString", "cold:6381"));
        var child = Child(root, "cold");

        child.GetRequiredService<IOptions<CacheOptions>>().Value.KeyNamespace.Should().Be("cold");
        child.GetRequiredService<IOptions<RedisConnectionOptions>>().Value.ConnectionString.Should().Be("cold:6381");
    }

    [Fact]
    public void A_missing_connection_section_is_refused_at_registration()
    {
        var act = () => Build(("Caching:Connections:SecondaryRedis:ConnectionString", null));

        act.Should().Throw<InvalidOperationException>().WithMessage("*no ConnectionString*Caching:Connections:SecondaryRedis*");
    }

    [Fact]
    public void The_primary_connections_name_is_refused()
    {
        var act = () => Build(register: (services, configuration) => services.AddNamedCaching("redis", configuration, NamedChain));

        act.Should().Throw<ArgumentException>().WithMessage("*primary connection*");
    }

    [Fact]
    public void The_same_name_twice_is_refused()
    {
        var act = () => Build(register: (services, configuration) =>
        {
            services.AddNamedCaching(Name, configuration, NamedChain);
            services.AddNamedCaching(Name, configuration, NamedChain);
        });

        act.Should().Throw<InvalidOperationException>().WithMessage("*already*");
    }

    [Fact]
    public void A_stack_on_the_primary_connection_reuses_the_applications_connector_and_opens_none_of_its_own()
    {
        using var root = BuildShared(
            (services, configuration) =>
            {
                services.AddCaching(configuration, RootChain);
                services.AddNamedCachingOnPrimaryConnection(Name, configuration, NamedChain);
            });

        var child = Child(root);

        child.GetRequiredService<IRedisConnector>().Should().BeSameAs(root.GetRequiredService<IRedisConnector>()).And.BeOfType<RedisConnector>();
        child.GetService<IConnectionMultiplexerFactory>().Should().BeNull();
        root.GetRequiredKeyedService<ICacheFactory>(Name).Should().NotBeSameAs(root.GetRequiredService<ICacheFactory>());
    }

    [Fact]
    public void Disposing_a_stack_on_the_primary_connection_leaves_the_applications_connector_alive()
    {
        var connector = Substitute.For<IRedisConnector>();
        using var root = BuildShared((services, configuration) =>
        {
            services.AddSingleton(connector);
            services.AddCaching(configuration, b => b.AddRedis().AddMemory());
            services.AddNamedCachingOnPrimaryConnection(Name, configuration, b => b.AddRedis().AddMemory());
        });
        Child(root).GetRequiredService<IRedisConnector>().Should().BeSameAs(connector);

        NamedCachingContainer.Of(root, Name).Dispose();

        connector.DidNotReceive().Dispose();
    }

    [Fact]
    public void A_stack_on_the_primary_connection_shares_the_applications_profiler_planned_maintenance_and_disruption_state()
    {
        var profiler = Substitute.For<IRedisProfiler>();
        var maintenance = Substitute.For<IRedisPlannedMaintenance>();
        var disruption = Substitute.For<UiPath.Caching.Policies.IDisruptionState>();
        using var root = BuildShared((services, configuration) =>
        {
            services.AddSingleton(profiler);
            services.AddSingleton(maintenance);
            services.AddSingleton(disruption);
            services.AddCaching(configuration, RootChain);
            services.AddNamedCachingOnPrimaryConnection(Name, configuration, NamedChain);
        });

        var child = Child(root);

        child.GetRequiredService<IRedisProfiler>().Should().BeSameAs(profiler);
        child.GetRequiredService<IRedisPlannedMaintenance>().Should().BeSameAs(maintenance);
        child.GetRequiredService<UiPath.Caching.Policies.IDisruptionState>().Should().BeSameAs(disruption);
    }

    [Fact]
    public void A_stack_on_the_primary_connection_runs_no_stream_maintainer_beside_the_applications()
    {
        using var root = BuildShared((services, configuration) =>
        {
            services.AddCaching(configuration, b => Broadcast(b.AddRedisConnection().AddRedis()));
            services.AddNamedCachingOnPrimaryConnection(Name, configuration, b => Broadcast(b.AddRedis()));
        });

        root.GetServices<IHostedService>().Should().Contain(service => service is RedisStreamHealthMaintainer, "the application's chain registers one");
        Child(root).GetServices<IHostedService>().Should().NotContain(service => service is RedisStreamHealthMaintainer);
    }

    [Fact]
    public void A_stack_on_the_primary_connection_has_a_source_of_its_own_so_its_consumer_group_is_its_own()
    {
        using var root = BuildShared((services, configuration) =>
        {
            services.AddCaching(configuration, RootChain);
            services.AddNamedCachingOnPrimaryConnection(Name, configuration, NamedChain);
        });

        var application = root.GetRequiredService<IOptions<CacheOptions>>().Value.SourceUri;
        var stack = Child(root).GetRequiredService<IOptions<CacheOptions>>().Value.SourceUri;

        stack.Should().NotBeNull().And.NotBe(application);
        stack!.ToString().Should().EndWith($"?stack={Name}");
    }

    [Fact]
    public void A_connection_section_for_a_stack_on_the_primary_connection_is_refused_as_it_would_be_ignored()
    {
        var act = () => Build(
            register: (services, configuration) =>
            {
                services.AddCaching(configuration, RootChain);
                services.AddNamedCachingOnPrimaryConnection(Name, configuration, NamedChain);
            });

        act.Should().Throw<InvalidOperationException>().WithMessage("*would ignore*");
    }

    [Fact]
    public void The_applications_connector_is_not_offered_through_the_stacks_name_and_stays_the_applications_to_dispose()
    {
        var external = Substitute.For<IRedisConnector>();
        var owned = Substitute.For<IRedisConnector>();
        var rootOfExternal = BuildShared((services, configuration) =>
        {
            services.AddSingleton(external);
            services.AddCaching(configuration, b => b.AddRedis().AddMemory());
            services.AddNamedCachingOnPrimaryConnection(Name, configuration, b => b.AddRedis().AddMemory());
        });
        var rootOfOwned = BuildShared((services, configuration) =>
        {
            services.AddSingleton<IRedisConnector>(_ => owned);
            services.AddCaching(configuration, b => b.AddRedis().AddMemory());
            services.AddNamedCachingOnPrimaryConnection(Name, configuration, b => b.AddRedis().AddMemory());
        });
        rootOfExternal.GetRequiredKeyedService<ICacheFactory>(Name);
        rootOfOwned.GetRequiredKeyedService<ICacheFactory>(Name);

        rootOfExternal.GetKeyedService<IRedisConnector>(Name).Should().BeNull();
        rootOfExternal.Dispose();
        rootOfOwned.Dispose();

        external.DidNotReceive().Dispose();
        owned.Received(1).Dispose();
    }

    [Fact]
    public void A_stack_on_the_primary_connection_is_refused_when_the_application_has_none()
    {
        using var root = BuildShared((services, configuration) =>
        {
            services.AddCaching(configuration, b => b.AddMemory());
            services.AddNamedCachingOnPrimaryConnection(Name, configuration, b => b.AddMemory());
        });

        var act = () => root.GetRequiredKeyedService<ICacheFactory>(Name);

        act.Should().Throw<InvalidOperationException>().WithMessage("*application's container has none*");
    }

    [Fact]
    public void A_chain_on_the_primary_connection_that_adds_its_own_connection_is_refused()
    {
        using var root = BuildShared((services, configuration) =>
        {
            services.AddCaching(configuration, RootChain);
            services.AddNamedCachingOnPrimaryConnection(Name, configuration, b => b.AddRedisConnection().AddRedis());
        });

        var act = () => root.GetRequiredKeyedService<ICacheFactory>(Name);

        act.Should().Throw<InvalidOperationException>().WithMessage("*uses the application's connector*");
    }

    [Fact]
    public void A_chain_that_adds_its_own_connection_is_refused()
    {
        using var root = Build(register: (services, configuration) =>
        {
            services.AddCaching(configuration, RootChain);
            services.AddNamedCaching(Name, configuration, b => b.AddRedisConnection().AddRedis());
        });

        var act = () => root.GetRequiredKeyedService<ICacheFactory>(Name);

        act.Should().Throw<InvalidOperationException>().WithMessage("*remove AddRedisConnection*");
    }

    [Fact]
    public void An_empty_connection_string_is_refused_at_registration()
    {
        var act = () => Build(("Caching:Connections:SecondaryRedis:ConnectionString", "   "));

        act.Should().Throw<InvalidOperationException>().WithMessage("*no ConnectionString*Caching:Connections:SecondaryRedis*");
    }

    [Fact]
    public void A_connection_section_carrying_no_connection_string_is_refused_at_registration()
    {
        var act = () => Build(
            ("Caching:Connections:SecondaryRedis:ConnectionString", null),
            ("Caching:Connections:SecondaryRedis:WarmUpOnStart", "true"));

        act.Should().Throw<InvalidOperationException>().WithMessage("*no ConnectionString*");
    }

    [Fact]
    public void A_connection_supplied_only_from_code_is_accepted()
    {
        using var root = Build(
            register: (services, configuration) =>
            {
                services.AddCaching(configuration, RootChain);
                services.AddNamedCaching(Name, configuration, NamedChain, configureConnection: o => o.ConnectionString = "code:1");
            },
            ("Caching:Connections:SecondaryRedis:ConnectionString", null));

        Child(root).GetRequiredService<IOptions<RedisConnectionOptions>>().Value.ConnectionString.Should().Be("code:1");
    }

    [Fact]
    public void A_connection_that_code_leaves_empty_is_refused()
    {
        using var root = Build(register: (services, configuration) =>
        {
            services.AddCaching(configuration, RootChain);
            services.AddNamedCaching(Name, configuration, NamedChain, configureConnection: o => o.ConnectionString = " ");
        });

        var act = () => root.GetRequiredKeyedService<ICacheFactory>(Name);

        act.Should().Throw<InvalidOperationException>().WithMessage("*empty ConnectionString*");
    }

    [Fact]
    public void Logging_clock_and_telemetry_are_forwarded_not_duplicated()
    {
        var telemetry = Substitute.For<ICachingTelemetryProvider>();
        using var root = Build(register: (services, configuration) =>
        {
            services.AddSingleton(telemetry);
            services.AddCaching(configuration, RootChain);
            services.AddNamedCaching(Name, configuration, NamedChain);
        });
        var child = Child(root);

        child.GetRequiredService<TimeProvider>().Should().BeSameAs(root.GetRequiredService<TimeProvider>());
        child.GetRequiredService<ILoggerFactory>().Should().BeSameAs(root.GetRequiredService<ILoggerFactory>());
        root.GetRequiredService<ICachingTelemetryProvider>().Should().BeSameAs(telemetry);
        child.GetRequiredService<ICachingTelemetryProvider>().TrackMetric("metric", 1d);
        telemetry.Received(1).TrackMetric("metric", 1d, (TelemetryTags<string>)[new(StackTelemetryProvider.StackProperty, Name)]);
        child.GetRequiredService<ILogger<NamedCachingTests>>().Should().NotBeNull();
    }

    [Fact]
    public void A_stack_over_an_observable_provider_gets_the_observable_wrapper()
    {
        var telemetry = Substitute.For<ICachingTelemetryProvider, IObservableTelemetryProvider>();
        using var root = Build(register: (services, configuration) =>
        {
            services.AddSingleton(telemetry);
            services.AddCaching(configuration, RootChain);
            services.AddNamedCaching(Name, configuration, NamedChain);
        });

        Child(root).GetRequiredService<ICachingTelemetryProvider>().Should().BeOfType<ObservableStackTelemetryProvider>();
    }

    [Fact]
    public void A_stack_over_a_push_only_provider_gets_the_plain_wrapper()
    {
        var telemetry = Substitute.For<ICachingTelemetryProvider>();
        using var root = Build(register: (services, configuration) =>
        {
            services.AddSingleton(telemetry);
            services.AddCaching(configuration, RootChain);
            services.AddNamedCaching(Name, configuration, NamedChain);
        });

        Child(root).GetRequiredService<ICachingTelemetryProvider>().Should().BeOfType<StackTelemetryProvider>();
    }

    [Fact]
    public void Without_telemetry_on_the_application_the_stack_has_none_either()
    {
        using var root = Build();

        Child(root).GetRequiredService<ICachingTelemetryProvider>().Should().BeSameAs(NullTelemetryProvider.Instance);
    }

    [Fact]
    public void Telemetry_the_stack_registers_itself_is_left_as_it_is()
    {
        var own = Substitute.For<ICachingTelemetryProvider>();
        using var root = Build(register: (services, configuration) =>
        {
            services.AddSingleton(Substitute.For<ICachingTelemetryProvider>());
            services.AddCaching(configuration, RootChain);
            services.AddNamedCaching(Name, configuration, NamedChain, configureServices: (child, _) => child.AddSingleton(own));
        });

        Child(root).GetRequiredService<ICachingTelemetryProvider>().Should().BeSameAs(own);
    }

    [Fact]
    public void A_session_the_application_opens_is_the_stacks_session_too()
    {
        using var root = Build(("Caching:Connections:Redis:ProfilerEnabled", "true"));
        var stack = Child(root).GetRequiredService<IRedisProfiler>();
        stack.Should().NotBeSameAs(root.GetRequiredService<IRedisProfiler>());

        using (root.GetRequiredService<IRedisProfiler>().CreateSession("request"))
        {
            stack.GetSession()!.UserToken.Should().Be("request");
        }

        stack.GetSession()!.UserToken.Should().Be("default");
    }

    [Fact]
    public void A_stack_handed_the_applications_profiler_shares_it()
    {
        using var root = Build(register: (services, configuration) =>
        {
            services.AddCaching(configuration, RootChain);
            services.AddNamedCaching(
                Name,
                configuration,
                NamedChain,
                configureServices: (child, application) => child.AddSingleton(application.GetRequiredService<IRedisProfiler>()));
        },
        ("Caching:Connections:Redis:ProfilerEnabled", "true"));
        var profiler = root.GetRequiredService<IRedisProfiler>();

        Child(root).GetRequiredService<IRedisProfiler>().Should().BeSameAs(profiler);
        using (profiler.CreateSession("request"))
        {
            profiler.Count.Should().Be(1);
        }

        profiler.Count.Should().Be(0);
    }

    [Fact]
    public void Expose_reaches_anything_the_stack_registers_and_reports_what_it_does_not()
    {
        using var root = Build(register: (services, configuration) =>
        {
            services.AddCaching(configuration, RootChain);
            services.AddNamedCaching(Name, configuration, NamedChain, configureServices: (child, _) => child.AddSingleton<Marker>())
                .Expose<Marker>()
                .Expose<Missing>()
                .Expose(stack => new Exposed(stack.GetRequiredService<IOptions<CacheOptions>>().Value.KeyNamespace!));
        });

        root.GetRequiredKeyedService<Marker>(Name).Should().NotBeNull();
        root.GetRequiredKeyedService<Exposed>(Name).KeyNamespace.Should().Be("app");
        root.GetKeyedService<Missing>(Name).Should().BeNull();
        var act = () => root.GetRequiredKeyedService<Missing>(Name);
        act.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public async Task The_stacks_hosted_services_are_started_and_stopped_with_the_host()
    {
        using var root = Build(register: (services, configuration) =>
        {
            services.AddCaching(configuration, RootChain);
            services.AddNamedCaching(Name, configuration, NamedChain, configureServices: (child, _) => child.AddSingleton<IHostedService, HostedProbe>());
        });
        var bridge = root.GetServices<IHostedService>().OfType<NamedCachingHostedService>().Single();

        await bridge.StartAsync(CancellationToken.None);
        var probe = Child(root).GetServices<IHostedService>().OfType<HostedProbe>().Single();
        probe.Started.Should().BeTrue();
        probe.Stopped.Should().BeFalse();

        await bridge.StopAsync(CancellationToken.None);
        probe.Stopped.Should().BeTrue();
    }

    [Fact]
    public async Task A_stack_whose_topic_names_a_disabled_provider_fails_to_start()
    {
        using var root = Build(
            (services, configuration) =>
            {
                services.AddCaching(configuration, RootChain);
                services.AddNamedCaching(Name, configuration, b => b.AddRedis().AddMemory().AddInMemoryRedis());
            },
            ("Caching:DefaultTopic", KnownTopicNames.RedisStreams),
            ("Caching:Broadcast:RedisStreams:Enabled", "false"));
        var bridge = root.GetServices<IHostedService>().OfType<NamedCachingHostedService>().Single();

        var start = () => bridge.StartAsync(CancellationToken.None);

        (await start.Should().ThrowAsync<OptionsValidationException>()).Which.Failures.Should().Contain(f => f.Contains("Broadcast:RedisStreams:Enabled"));
    }

    [Fact]
    public async Task Every_hosted_service_is_stopped_even_when_one_throws()
    {
        using var root = Build(register: (services, configuration) =>
        {
            services.AddCaching(configuration, RootChain);
            services.AddNamedCaching(Name, configuration, NamedChain, configureServices: (child, _) =>
            {
                child.AddSingleton<IHostedService, HostedProbe>();
                child.AddSingleton<IHostedService, ThrowingHostedProbe>();
            });
        });
        var bridge = root.GetServices<IHostedService>().OfType<NamedCachingHostedService>().Single();
        var probe = Child(root).GetServices<IHostedService>().OfType<HostedProbe>().Single();
        await bridge.StartAsync(CancellationToken.None);

        var act = async () => await bridge.StopAsync(CancellationToken.None);

        // The thrower is stopped first, in reverse registration order, so the probe behind it proves the loop continued.
        (await act.Should().ThrowAsync<AggregateException>()).Which.InnerExceptions.Should().ContainSingle();
        probe.Stopped.Should().BeTrue();
    }

    [Fact]
    public void Disposing_the_application_container_disposes_the_stack()
    {
        var root = Build(register: (services, configuration) =>
        {
            services.AddCaching(configuration, RootChain);
            services.AddNamedCaching(Name, configuration, NamedChain, configureServices: (child, _) => child.AddSingleton<DisposableProbe>());
        });
        var probe = Child(root).GetRequiredService<DisposableProbe>();

        root.Dispose();

        probe.Disposed.Should().BeTrue();
    }

    /// <summary>The stack and the application's container both dispose an exposed service, which <see cref="IDisposable"/> allows.</summary>
    [Fact]
    public void Disposal_reaching_every_exposed_service_twice_is_safe()
    {
        var root = Build();
        object[] exposed =
        [
            root.GetRequiredKeyedService<ICacheFactory>(Name),
            root.GetRequiredKeyedService<IQueueCacheFactory>(Name),
            root.GetRequiredKeyedService<IRedisConnector>(Name),
            root.GetRequiredKeyedService<IDistributedLock>(Name),
            root.GetRequiredKeyedService<ITopicFactory>(Name),
            root.GetRequiredKeyedService<ICache>(Name),
            root.GetRequiredKeyedService<IHashCache>(Name),
            root.GetRequiredKeyedService<ISetCache>(Name),
        ];
        exposed.Should().AllSatisfy(service => service.Should().NotBeNull());

        var act = root.Dispose;

        act.Should().NotThrow();
    }

    private static ServiceProvider Child(IServiceProvider root, string name = Name) =>
        NamedCachingContainer.Of(root, name).Provider;

    private static void Broadcast(ICachingBuilder b)
    {
        b.AddBroadcast();
        b.Services.AddSingleton<IEventFormatterProxy<ICacheEvent>, CacheEventFormatter>();
        b.Services.AddSingleton<ICacheEventFactory, CacheEventFactory>();
    }

    private static void RootChain(ICachingBuilder b) =>
        b.AddRedisConnection().AddRedis().AddMemory().AddRedisDistributedLock().AddQueueRedis();

    private static void NamedChain(ICachingBuilder b) =>
        b.AddRedis().AddMemory().AddRedisDistributedLock().AddQueueRedis();

    private static ServiceProvider BuildShared(Action<IServiceCollection, IConfiguration> register) =>
        Build(register, ($"Caching:Connections:{Name}:ConnectionString", null));

    private static ServiceProvider Build(params (string Path, string? Value)[] settings) =>
        Build(register: null, settings);

    private static ServiceProvider Build(Action<IServiceCollection, IConfiguration>? register, params (string Path, string? Value)[] settings)
    {
        var values = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase)
        {
            ["Caching:KeyNamespace"] = "app",
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = "primary:6379",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
            ["Caching:Connections:SecondaryRedis:ConnectionString"] = "secondary:6380",
        };
        foreach (var (path, value) in settings)
        {
            values[path] = value;
        }

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(values).Build();
        var services = new ServiceCollection();
        services.AddLogging();
        if (register is null)
        {
            services.AddCaching(configuration, RootChain);
            services.AddNamedCaching(Name, configuration, NamedChain).ExposeQueueCaches();
        }
        else
        {
            register(services, configuration);
        }

        return services.BuildServiceProvider(new ServiceProviderOptions { ValidateScopes = true });
    }

#pragma warning disable S2094 // Marker types for the exposed-service lookups.
    private sealed class Marker;

    private sealed class Missing;
#pragma warning restore S2094

    private sealed record Exposed(string KeyNamespace);

    private sealed class HostedProbe : IHostedService
    {
        public bool Started { get; private set; }

        public bool Stopped { get; private set; }

        public Task StartAsync(CancellationToken cancellationToken)
        {
            Started = true;
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            Stopped = true;
            return Task.CompletedTask;
        }
    }

    /// <summary>Throws where a real strategy would compose the key, before the cache reaches Redis.</summary>
    private sealed class ThrowingCacheKeyStrategy : ICacheKeyStrategy, ISpanCacheKeyStrategy
    {
        public KeyLayout Layout => KeyLayout.Opaque;

        public CacheKey GetCacheKey<T>(CacheKey key) => throw new NotSupportedException($"strategy reached for '{key}'");

        public bool TryGetCacheKey<T>(ReadOnlySpan<char> key, Span<char> destination, out int written)
        {
            written = 0;
            return false;
        }
    }

    private sealed class ThrowingHostedProbe : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => throw new InvalidOperationException("stop failed");
    }

    private sealed class DisposableProbe : IDisposable
    {
        public bool Disposed { get; private set; }

        public void Dispose() => Disposed = true;
    }
}
