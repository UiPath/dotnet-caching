using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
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
        typeof(RedisPlannedMaintenance).GetConstructors()
            .SelectMany(constructor => constructor.GetParameters())
            .Select(parameter => parameter.ParameterType)
            .Distinct()
            .Should().BeEquivalentTo([typeof(ICachingTelemetryProvider), typeof(IRedisConnector), typeof(TimeProvider), typeof(IOptions<CacheOptions>)]);
    }

    [Fact]
    public void The_registered_probe_writes_under_the_app_short_name()
    {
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
        services.AddCaching(configuration, b => b.AddRedisConnection().AddRedis());
        using var provider = services.BuildServiceProvider();

        provider.GetRequiredService<RedisPlannedMaintenance>().ProbeKey.Should().Be("app:probeRedis_" + Environment.MachineName);
    }

    [Fact]
    public void A_probe_built_without_cache_options_keeps_the_bare_key()
    {
        var sut = new RedisPlannedMaintenance(Substitute.For<ICachingTelemetryProvider>(), Substitute.For<IRedisConnector>(), new ManualTimeProvider(DateTimeOffset.UnixEpoch));

        sut.ProbeKey.Should().Be("probeRedis_" + Environment.MachineName);
    }

    [Fact]
    public void The_probe_key_uses_the_configured_separator()
    {
        var options = Options.Create(new CacheOptions { AppShortName = "app", Separator = '$' });

        var sut = new RedisPlannedMaintenance(Substitute.For<ICachingTelemetryProvider>(), Substitute.For<IRedisConnector>(), new ManualTimeProvider(DateTimeOffset.UnixEpoch), options);

        sut.ProbeKey.Should().Be("app$probeRedis_" + Environment.MachineName);
    }
}
