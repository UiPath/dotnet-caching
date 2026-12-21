using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// UseKeyMove without a usable Redis cache, in the application or in the router, fails the host once at startup; a configuration that needs none starts.
public sealed class KeyMoveStartupTests
{
    public enum App
    {
        NoRedisProvider,
        DefaultCacheIsNotRedis,
        RedisProviderWithoutCodec,
        InMemoryDefaultWithRedis,
        NoKeyMove,
        ZeroCaches,
    }

    [Theory]
    [InlineData(App.NoRedisProvider, "application's Redis cache")]
    [InlineData(App.DefaultCacheIsNotRedis, "application's Redis cache")]
    [InlineData(App.RedisProviderWithoutCodec, "application's Redis cache")]
    public async Task Startup_fails_with_a_clear_message_each_time_it_is_tried(App app, string message)
    {
        await using var provider = Provider(app);

        var act = () => provider.GetRequiredService<IRouter>();

        act.Should().Throw<InvalidOperationException>().WithMessage($"*UseKeyMove needs the {message}*");
        act.Should().Throw<InvalidOperationException>("a second attempt fails the same way, and nothing is retried in the background");
    }

    // A container that keeps no failed singleton calls the factory again, with another provider object.
    [Fact]
    public async Task A_second_provider_over_the_same_registrations_gets_the_first_startup_error_and_not_the_one_provider_refusal()
    {
        var services = Services(App.NoRedisProvider);
        await using var first = services.BuildServiceProvider();
        await using var second = services.BuildServiceProvider();

        var firstFailure = Record.Exception(() => first.GetRequiredService<IRouter>());
        var secondFailure = Record.Exception(() => second.GetRequiredService<IRouter>());

        firstFailure.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Contain("UseKeyMove needs the application's Redis cache");
        secondFailure.Should().BeSameAs(firstFailure, "the first exception is kept, not replaced by the refusal of another provider");
        secondFailure!.StackTrace.Should().Contain(nameof(RouterServiceCollectionExtensions.ValidateCodecCaches), "the stack of the first failure is kept");
    }

    // The provider the builder is bound to may try again, as a container that does not keep a failed singleton does; only a different one is told of the failure.
    [Fact]
    public async Task The_bound_provider_creates_the_router_again_after_a_transient_failure_and_builds_nothing_twice()
    {
        var attempts = 0;
        var built = 0;
        var services = Services(App.NoKeyMove, router => router.AddSet(
            new RouterSetCacheRegistration { Name = "queue", Group = "sets", RedisKey = key => "q:" + key },
            _ =>
            {
                attempts++;
                return attempts == 1 ? throw new InvalidOperationException("transient") : BuiltSet();
            }));
        await using var first = services.BuildServiceProvider();
        await using var second = services.BuildServiceProvider();
        ISetCache BuiltSet()
        {
            built++;
            return Substitute.For<ISetCache>();
        }

        var failed = Record.Exception(() => first.GetRequiredService<IRouter>());
        var other = Record.Exception(() => second.GetRequiredService<IRouter>());
        var router = first.GetRequiredService<IRouter>();
        var afterSuccess = Record.Exception(() => second.GetRequiredService<IRouter>());

        failed.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Be("transient");
        other.Should().BeSameAs(failed, "a different provider is told what failed");
        router.Should().NotBeNull();
        (attempts, built).Should().Be((2, 1), "the set is built by the second attempt only, and the first one left nothing behind");
        afterSuccess.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Contain("serves one service provider", "a created router is the first provider's");
    }

    [Fact]
    public async Task A_second_provider_is_still_refused_when_the_first_one_started_the_router()
    {
        var services = Services(App.InMemoryDefaultWithRedis);
        await using var first = services.BuildServiceProvider();
        await using var second = services.BuildServiceProvider();
        _ = first.GetRequiredService<IRouter>();

        var act = () => second.GetRequiredService<IRouter>();

        act.Should().Throw<InvalidOperationException>().WithMessage("*serves one service provider*");
    }

    [Theory]
    [InlineData("AckStableWindow", "-00:00:01")]
    [InlineData("AckStableWindow", "00:00:00")]
    [InlineData("CloseDelay", "-00:00:01")]
    [InlineData("CloseDelay", "00:00:00")]
    [InlineData("CloseConfirm", "-00:00:01")]
    [InlineData("CloseConfirm", "00:00:00")]
    [InlineData("MoverPassInterval", "00:00:00")]
    [InlineData("MoverPassInterval", "00:00:00.0005000")]
    [InlineData("MoverPassInterval", "50.00:00:00")]
    [InlineData("MoverPollInterval", "00:00:00")]
    [InlineData("MoverPollInterval", "50.00:00:00")]
    [InlineData("PromotionTimeout", "00:00:00")]
    [InlineData("PromotionTimeout", "not a duration")]
    public async Task Invalid_router_key_move_timings_fail_at_startup(string name, string value)
    {
        await using var provider = Provider(App.InMemoryDefaultWithRedis, timing: (name, value));

        var resolve = () => provider.GetRequiredService<IRouter>();

        resolve.Should().Throw<InvalidOperationException>().WithMessage($"*RouterCaching:KeyMove:{name}*");
    }

    [Fact]
    public async Task The_key_move_node_scans_at_the_pace_of_the_mover()
    {
        await using var provider = Provider(App.InMemoryDefaultWithRedis);

        var router = (Router)provider.GetRequiredService<IRouter>();

        router.KeyMove!.Setup.ScanPace.Should().BeOfType<IntervalScanPace>("the node's own scans of the key space must not run unpaced")
            .Which.Interval.Should().Be(new MoverOptions().MinScanInterval);
    }

    [Theory]
    [InlineData("1", 1)]
    [InlineData(null, null)]
    public async Task The_replica_count_under_the_router_section_reaches_the_key_move_node(string? replicas, int? expected)
    {
        await using var provider = Provider(App.InMemoryDefaultWithRedis, timing: replicas is null ? null : ("ExpectedReplicasPerMaster", replicas));

        var router = (Router)provider.GetRequiredService<IRouter>();

        router.KeyMove!.Setup.State.ExpectedReplicasPerMaster.Should().Be(expected);
        router.KeyMove.Setup.State.ExpectedReplicasFromSettings.Should().Be(replicas is not null, "only a count from the setting blocks a larger connected count");
    }

    [Theory]
    [InlineData(App.InMemoryDefaultWithRedis)]
    [InlineData(App.NoKeyMove)]
    public async Task A_configuration_that_needs_no_other_cache_starts(App app)
    {
        await using var provider = Provider(app);

        var act = () => provider.GetRequiredService<IRouter>();

        act.Should().NotThrow();
    }

    [Theory]
    [InlineData(App.InMemoryDefaultWithRedis)]
    [InlineData(App.NoKeyMove)]
    public async Task The_format_switch_hold_and_alert_are_wired_to_the_nodes_key_move_groups(App app)
    {
        await using var provider = Provider(app, router => router
            .UseCutoverWhen(_ => true)
            .UseValueSerializers(stack => stack.AddValueSerializer("messagepack", [TestFormatSerializer.Id], _ => new TestFormatSerializer()))
            .UseWriteFormatWhen(_ => "messagepack"));
        var core = ((Router)provider.GetRequiredService<IRouter>()).Core;
        var formats = core.WriteFormats!;

        if (app == App.NoKeyMove)
        {
            formats.MoveHold.Should().BeNull();
            formats.Alert.Should().BeNull();
            core.Cutovers!.SwitchHold.Should().BeNull();
            return;
        }

        formats.Alert.Should().NotBeNull();
        formats.MoveHold!("g").Should().BeTrue();
        formats.MoveHold("other").Should().BeFalse();
        core.Cutovers!.SwitchHold.Should().BeSameAs(formats.MoveHold);
    }

    // A key move with no cache has nothing to move, and the registration refuses it before any host starts.
    [Fact]
    public void UseKeyMove_with_a_group_and_no_cache_is_refused_at_registration()
    {
        var act = () => Provider(App.ZeroCaches);

        act.Should().Throw<InvalidOperationException>().WithMessage("*key move group 'g' has no cache*");
    }

    // The router's own stack always registers its Redis provider (its section cannot switch it off), so the check on that side is proved on the factories.
    [Fact]
    public async Task Each_side_of_the_check_names_the_cache_it_misses()
    {
        await using var working = Provider(App.InMemoryDefaultWithRedis);
        var factory = working.GetRequiredService<ICacheFactory>();

        var noRouter = () => RouterServiceCollectionExtensions.ValidateCodecCaches(factory, NullCacheFactory.Instance);
        var noApp = () => RouterServiceCollectionExtensions.ValidateCodecCaches(NullCacheFactory.Instance, factory);
        var both = () => RouterServiceCollectionExtensions.ValidateCodecCaches(factory, factory);

        noRouter.Should().Throw<InvalidOperationException>().WithMessage("*router's own Redis cache*");
        noApp.Should().Throw<InvalidOperationException>().WithMessage("*application's Redis cache*");
        both.Should().NotThrow();
    }

    private static ServiceProvider Provider(App app, Action<RouterBuilder>? configure = null, (string Name, string Value)? timing = null) =>
        Services(app, configure, timing).BuildServiceProvider();

    private static IServiceCollection Services(App app, Action<RouterBuilder>? configure = null, (string Name, string Value)? timing = null)
    {
        var settings = new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = "kmstart",
            ["Caching:DefaultCache"] = UsesMemoryDefault(app) ? KnownCacheProviderNames.InMemory : KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = "127.0.0.1:1,abortConnect=false",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
            ["RouterCaching:KeyNamespace"] = "kmstartrouter",
            ["RouterCaching:Separator"] = "$",
            ["RouterCaching:SourceUri"] = "urn:km-start",
        };
        if (timing is { } entry)
        {
            settings[$"RouterCaching:KeyMove:{entry.Name}"] = entry.Value;
        }

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        var services = new ServiceCollection().AddLogging();
        services.AddCaching(configuration, builder => AddApplicationCaching(builder, app));
        if (app == App.RedisProviderWithoutCodec)
        {
            services.AddSingleton<ICacheProvider>(new NullRedisProvider());
        }

        services.AddCachingRouter(
            configuration,
            router =>
            {
                ConfigureRouter(router, app);
                configure?.Invoke(router);
            },
            "RouterCaching");
        return services;
    }

    private static bool UsesMemoryDefault(App app) => app is App.DefaultCacheIsNotRedis or App.InMemoryDefaultWithRedis;

    private static void AddApplicationCaching(ICachingBuilder builder, App app)
    {
        builder.AddRedisConnection();
        if (UsesMemoryDefault(app))
        {
            builder.AddMemory();
        }

        if (app == App.InMemoryDefaultWithRedis)
        {
            builder.AddRedis();
        }
    }

    private static void ConfigureRouter(RouterBuilder router, App app)
    {
        router
            .UseLibraryWhen(_ => true)
            .UseEnvelope(new InPlaceEnvelopeProxy())
            .UseSourceConnection(() => throw new NotSupportedException())
            .Add(new RouterCacheRegistration<Item> { Name = "items", Group = app == App.ZeroCaches ? "other" : "g", Source = new NoSource(), RedisKey = key => $"l:{key}" });
        if (app == App.NoKeyMove)
        {
            return;
        }

        router.UseKeyMove(new Stage(), moves =>
        {
            moves.UseLibraryKeyPrefix("kmstart:").AddGroup("g").OnAlert(_ => { });
            if (app != App.ZeroCaches)
            {
                moves.AddCache(ItemsRegistration());
            }
        });
    }

    private static KeyMoveCacheRegistration ItemsRegistration() => new()
    {
        Name = "items",
        Group = "g",
        InPlacePattern = "l:*",
        ParseInPlaceKey = key => key.StartsWith("l:", StringComparison.Ordinal) ? key[2..] : null,
        StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "kmstart", "s"),
    };

    private sealed class Stage : IMigrationStageSource
    {
        public ValueTask<int?> GetStageAsync(string group, CancellationToken cancellationToken) => ValueTask.FromResult<int?>(2);
    }

    // A provider named like the Redis one whose cache cannot encode: it is not a Redis cache.
    private sealed class NullRedisProvider : ICacheProvider
    {
        public string Name => KnownCacheProviderNames.Redis;

        public bool Enabled => true;

        public ICache CreateCache() => NullCache.Instance;

        public IHashCache CreateHashCache() => NullHashCache.Instance;

        public void Dispose()
        {
        }
    }

    private sealed class NoSource : ISourceCache<Item>
    {
        public ValueTask<SourceRead<Item>> GetAsync(string key, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<WriteResult> SetAsync(string key, Item value, CacheExpiry expiry, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<AddResult> TryAddAsync(string key, Item value, CacheExpiry expiry, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) => throw new NotSupportedException();

        public ValueTask ClearAsync(CancellationToken cancellationToken) => throw new NotSupportedException();
    }
}
