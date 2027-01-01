using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Config;

namespace UiPath.Caching.Migration.Tests;

// A router built through AddCachingRouter takes its source timeout from the source connection unless UseSourceTimeout says otherwise.
public sealed class SourceTimeoutWiringTests
{
    private const string ClientConfiguration = "localhost:6379,syncTimeout=2000";

    [Fact]
    public async Task A_router_with_a_source_connection_takes_the_source_clients_timeout_and_the_banner_says_so()
    {
        // The router's advertiser reads the source client on a thread of its own once the router exists, so only a read on the thread that builds the router counts.
        var building = Environment.CurrentManagedThreadId;
        var calls = 0;
        var database = Database(ClientConfiguration, 2000);
        RouterBuilder? captured = null;
        await using var provider = Build(router => captured = router.UseSourceConnection(() =>
        {
            if (Environment.CurrentManagedThreadId == building)
            {
                calls++;
            }

            return database;
        }));

        var core = ((Router)provider.GetRequiredService<IRouter>()).Core;

        calls.Should().Be(0, "the source client is read on first use, not while the router is built");
        RouterBanner.Describe(captured!, "p1", core).Should().Contain("source timeout=read from the source client on first use");
        core.SourceTimeout.Should().Be(TimeSpan.FromSeconds(2));
        RouterBanner.Describe(captured!, "p1", core).Should().Contain("source timeout=00:00:02 (source client)");
    }

    [Fact]
    public async Task UseSourceTimeout_wins_over_the_source_clients_timeout()
    {
        // As above: the advertiser's read on its own thread is not a read while the router is built.
        var building = Environment.CurrentManagedThreadId;
        var calls = 0;
        var database = Database(ClientConfiguration, 2000);
        RouterBuilder? captured = null;
        await using var provider = Build(router => captured = router.UseSourceTimeout(TimeSpan.FromSeconds(7)).UseSourceConnection(() =>
        {
            if (Environment.CurrentManagedThreadId == building)
            {
                calls++;
            }

            return database;
        }));

        var core = ((Router)provider.GetRequiredService<IRouter>()).Core;

        core.SourceTimeout.Should().Be(TimeSpan.FromSeconds(7));
        calls.Should().Be(0);
        RouterBanner.Describe(captured!, "p1", core).Should().Contain("source timeout=00:00:07 (UseSourceTimeout)");
    }

    [Fact]
    public async Task A_router_with_no_source_connection_takes_30_seconds_and_the_banner_says_it_is_the_fallback()
    {
        RouterBuilder? captured = null;
        await using var provider = Build(router => captured = router);

        var core = ((Router)provider.GetRequiredService<IRouter>()).Core;

        core.SourceTimeout.Should().Be(TimeSpan.FromSeconds(30));
        RouterBanner.Describe(captured!, "p1", core).Should().Contain("source timeout=00:00:30 (30 second fallback)");
    }

    private static IDatabase Database(string configuration, int timeoutMilliseconds)
    {
        var multiplexer = Substitute.For<IConnectionMultiplexer>();
        multiplexer.Configuration.Returns(configuration);
        multiplexer.TimeoutMilliseconds.Returns(timeoutMilliseconds);
        var database = Substitute.For<IDatabase>();
        database.Multiplexer.Returns(multiplexer);
        return database;
    }

    private static ServiceProvider Build(Action<RouterBuilder> configure)
    {
        var settings = new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = $"srctimeout{Guid.NewGuid():N}"[..10],
            ["Caching:SourceUri"] = "urn:source-timeout-test-host",
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = "127.0.0.1:1,connectTimeout=100,syncTimeout=100",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
        };
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(settings).Build();
        var source = new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        services.AddCaching(configuration, builder => builder.AddRedisConnection());
        services.AddCachingRouter(
            configuration,
            router =>
            {
                router
                    .Add(new RouterCacheRegistration<Item> { Name = "items", Group = "g", Source = source, RedisKey = key => key })
                    .UseLibraryWhen(_ => true)
                    .UseEnvelope(new InPlaceEnvelopeProxy());
                configure(router);
            });
        return services.BuildServiceProvider();
    }
}
