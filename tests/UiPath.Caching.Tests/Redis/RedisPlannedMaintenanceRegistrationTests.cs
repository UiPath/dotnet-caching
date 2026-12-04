using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Redis;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Redis;

public class RedisPlannedMaintenanceRegistrationTests
{
    [Fact]
    public async Task Starting_planned_maintenance_opens_no_connection_of_its_own()
    {
        // A second multiplexer keeps every node it has learned, and only the connector's is rebuilt when one retires.
        var factory = Substitute.For<IConnectionMultiplexerFactory>();
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:AppShortName"] = "app",
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = "localhost:6379",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
        }).Build();
        var services = new ServiceCollection();
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        services.AddSingleton<TimeProvider>(clock);
        services.AddLogging();
        services.AddSingleton(factory);
        services.AddCaching(configuration, b => b.AddRedisConnection().AddRedis());
        await using var provider = services.BuildServiceProvider();
        var maintenance = provider.GetRequiredService<RedisPlannedMaintenance>();

        await maintenance.StartAsync(TestContext.Current.CancellationToken);
        clock.Advance(TimeSpan.FromMilliseconds(500));

        factory.ReceivedCalls().Should().BeEmpty();
    }

    [Fact]
    public void Planned_maintenance_depends_on_nothing_it_could_open_a_connection_with()
    {
        Type[] legacy = [typeof(ICachingTelemetryProvider), typeof(IRedisConnector), typeof(TimeProvider)];

        static string Shape(IEnumerable<Type> types) => string.Join(", ", types.Select(type => type.FullName));

        typeof(RedisPlannedMaintenance).GetConstructors()
            .Select(constructor => Shape(constructor.GetParameters().Select(parameter => parameter.ParameterType)))
            .Should().BeEquivalentTo(Shape(legacy), Shape([.. legacy, typeof(IOptions<CacheOptions>), typeof(IOptions<RedisCacheOptions>)]));
    }

    [Fact]
    public async Task The_registered_probe_writes_under_the_app_short_name()
    {
        var connector = Substitute.For<IRedisConnector>();
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:AppShortName"] = "app",
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = "localhost:6379",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
        }).Build();
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        services.AddLogging();
        services.AddSingleton(Substitute.For<IConnectionMultiplexerFactory>());
        services.AddSingleton(connector);
        services.AddCaching(configuration, b => b.AddRedisConnection().AddRedis());
        await using var provider = services.BuildServiceProvider();

        var key = await WrittenProbeKeyAsync(provider.GetRequiredService<RedisPlannedMaintenance>(), connector);

        key.Should().Be("app:pm:probeRedis_" + Environment.MachineName);
    }

    [Fact]
    public async Task A_probe_built_without_cache_options_keeps_the_bare_key()
    {
        var connector = Substitute.For<IRedisConnector>();
        var sut = new RedisPlannedMaintenance(Substitute.For<ICachingTelemetryProvider>(), connector, new ManualTimeProvider(DateTimeOffset.UnixEpoch));

        (await WrittenProbeKeyAsync(sut, connector)).Should().Be("probeRedis_" + Environment.MachineName);
    }

    [Theory]
    [InlineData("App", ':', "app:pm:")]
    [InlineData("app", '$', "app$pm$")]
    public async Task The_probe_key_is_built_like_the_cache_keys(string appShortName, char separator, string prefix)
    {
        var connector = Substitute.For<IRedisConnector>();
        var options = Options.Create(new CacheOptions { AppShortName = appShortName, Separator = separator });
        var sut = new RedisPlannedMaintenance(Substitute.For<ICachingTelemetryProvider>(), connector, new ManualTimeProvider(DateTimeOffset.UnixEpoch), options, Options.Create(new RedisCacheOptions()));

        (await WrittenProbeKeyAsync(sut, connector)).Should().Be(prefix + "probeRedis_" + Environment.MachineName);
    }

    [Fact]
    public async Task The_probe_key_follows_the_configured_key_format()
    {
        var connector = Substitute.For<IRedisConnector>();
        var sut = new RedisPlannedMaintenance(
            Substitute.For<ICachingTelemetryProvider>(),
            connector,
            new ManualTimeProvider(DateTimeOffset.UnixEpoch),
            Options.Create(new CacheOptions { AppShortName = "app" }),
            Options.Create(new RedisCacheOptions { KeyFormat = RedisKeyFormat.Dollar }));

        (await WrittenProbeKeyAsync(sut, connector)).Should().Be("app$pm$probeRedis_" + Environment.MachineName);
    }

    [Fact]
    public async Task A_connection_only_setup_still_resolves_and_starts_planned_maintenance()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:AppShortName"] = "app",
            ["Caching:Connections:Redis:ConnectionString"] = "localhost:6379",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
        }).Build();
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        services.AddLogging();
        services.AddSingleton(Substitute.For<IConnectionMultiplexerFactory>());
        services.AddCaching(configuration, b => b.AddRedisConnection());
        await using var provider = services.BuildServiceProvider();

        var start = () => provider.GetRequiredService<RedisPlannedMaintenance>().StartAsync(TestContext.Current.CancellationToken);

        await start.Should().NotThrowAsync();
    }

    [Fact]
    public async Task The_probe_key_follows_a_custom_key_strategy_factory()
    {
        var connector = Substitute.For<IRedisConnector>();
        var factory = Substitute.For<IRedisKeyStrategyFactory>();
        factory.Create(Arg.Any<CacheOptions>(), RedisKeyspaces.Maintenance).Returns(new PrefixRedisKeyStrategy("custom", ':'));
        var sut = new RedisPlannedMaintenance(
            Substitute.For<ICachingTelemetryProvider>(),
            connector,
            new ManualTimeProvider(DateTimeOffset.UnixEpoch),
            Options.Create(new CacheOptions { AppShortName = "app" }),
            Options.Create(new RedisCacheOptions { RedisKeyStrategyFactory = factory }));

        (await WrittenProbeKeyAsync(sut, connector)).Should().Be("custom:probeRedis_" + Environment.MachineName);
    }

    [Fact]
    public async Task Options_without_an_app_short_name_fail_at_start_instead_of_falling_back_to_the_bare_key()
    {
        var options = Options.Create(new CacheOptions { AppShortName = " " });
        var sut = new RedisPlannedMaintenance(Substitute.For<ICachingTelemetryProvider>(), Substitute.For<IRedisConnector>(), new ManualTimeProvider(DateTimeOffset.UnixEpoch), options, Options.Create(new RedisCacheOptions()));

        var start = () => sut.StartAsync(TestContext.Current.CancellationToken);

        await start.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public void Resolving_planned_maintenance_does_not_read_the_cache_options()
    {
        var options = Substitute.For<IOptions<CacheOptions>>();

        _ = new RedisPlannedMaintenance(Substitute.For<ICachingTelemetryProvider>(), Substitute.For<IRedisConnector>(), new ManualTimeProvider(DateTimeOffset.UnixEpoch), options, Options.Create(new RedisCacheOptions()));

        _ = options.DidNotReceive().Value;
    }

    /// <summary>Runs one probe and returns the key it wrote.</summary>
    private static async Task<string?> WrittenProbeKeyAsync(RedisPlannedMaintenance sut, IRedisConnector connector)
    {
        await sut.StartAsync(TestContext.Current.CancellationToken);
        using var cancel = new CancellationTokenSource();
        var probe = sut.ProbeOnceForTestsAsync(cancel.Token);
        await cancel.CancelAsync();
        await probe;
        return connector.Database.ReceivedCalls()
            .Where(call => call.GetMethodInfo().Name == nameof(IDatabaseAsync.StringSetAsync))
            .Select(call => ((RedisKey)call.GetArguments()[0]!).ToString())
            .Single();
    }
}
