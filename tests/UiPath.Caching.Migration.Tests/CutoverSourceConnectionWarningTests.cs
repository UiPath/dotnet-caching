using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests;

// A cutover without UseSourceConnection keeps its node entry on the library's connection only, which the router warns about at creation.
public sealed class CutoverSourceConnectionWarningTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_cutover_setting_without_a_source_connection_logs_a_warning()
    {
        var logger = new RecordingLogger();
        await using var provider = Build(logger, router => router.UseCutoverWhen(_ => false));

        provider.GetRequiredService<IRouter>().Should().NotBeNull();

        logger.Entries.Should().Contain(entry => entry.Level == LogLevel.Warning && entry.Message.Contains("without UseSourceConnection", StringComparison.Ordinal));
        await provider.DisposeAsync().AsTask().WaitAsync(Ct);
    }

    [Fact]
    public async Task A_cutover_setting_with_a_source_connection_logs_no_such_warning()
    {
        var logger = new RecordingLogger();
        var source = Substitute.For<IDatabase>();
        await using var provider = Build(logger, router => router.UseCutoverWhen(_ => false).UseSourceConnection(() => source));

        provider.GetRequiredService<IRouter>().Should().NotBeNull();

        logger.Entries.Should().NotContain(entry => entry.Message.Contains("without UseSourceConnection", StringComparison.Ordinal));
        await provider.DisposeAsync().AsTask().WaitAsync(Ct);
    }

    [Fact]
    public async Task A_router_without_a_cutover_setting_logs_no_such_warning()
    {
        var logger = new RecordingLogger();
        await using var provider = Build(logger, _ => { });

        provider.GetRequiredService<IRouter>().Should().NotBeNull();

        logger.Entries.Should().NotContain(entry => entry.Message.Contains("without UseSourceConnection", StringComparison.Ordinal));
        await provider.DisposeAsync().AsTask().WaitAsync(Ct);
    }

    [Fact]
    public async Task A_cutover_setting_with_an_instance_move_logs_no_such_warning()
    {
        var logger = new RecordingLogger();
        await using var provider = Build(
            logger,
            router => router
                .UseCutoverWhen(_ => false)
                .UseInstanceMove(
                    new InstanceMoveOptions { Groups = ["g"], Source = new PrefixingConnector(null!, "p:"), StageSource = new IntFlagStageSource((_, _, _) => ValueTask.FromResult(0)), ClockRegressionBound = TimeSpan.Zero },
                    moves => moves.UseLibraryKeyPrefix("lib:").AddGroup("g").AddCache(new KeyMoveCacheRegistration
                    {
                        Name = "items",
                        Group = "g",
                        InPlacePattern = "items:*",
                        ParseInPlaceKey = key => key,
                        StandardKeyFormat = new RedisStandardKeyFormat(RedisKeyFormat.Colon, "lib:n", "items"),
                    })));

        provider.GetRequiredService<IRouter>().Should().NotBeNull();

        logger.Entries.Should().NotContain(entry => entry.Message.Contains("without UseSourceConnection", StringComparison.Ordinal));
        await provider.DisposeAsync().AsTask().WaitAsync(Ct);
    }

    [Fact]
    public async Task A_cutover_setting_whose_caches_all_have_no_source_logs_no_such_warning()
    {
        var logger = new RecordingLogger();
        await using var provider = Build(logger, router => router.UseCutoverWhen(_ => false), withoutSource: true);

        provider.GetRequiredService<IRouter>().Should().NotBeNull();

        logger.Entries.Should().NotContain(entry => entry.Message.Contains("without UseSourceConnection", StringComparison.Ordinal));
        await provider.DisposeAsync().AsTask().WaitAsync(Ct);
    }

    private static ServiceProvider Build(RecordingLogger logger, Action<RouterBuilder> configure, bool withoutSource = false)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = $"srcwarn{Guid.NewGuid():N}"[..10],
            ["Caching:SourceUri"] = "urn:source-warning-test-host",
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = "127.0.0.1:1,abortConnect=false,connectTimeout=100",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
        }).Build();
        var services = new ServiceCollection()
            .AddLogging(logging => logging.AddProvider(new SingleLoggerProvider(logger)))
            .AddSingleton<TimeProvider>(new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        services.AddCaching(configuration, builder => builder.AddRedisConnection().AddRedis());
        services.AddCachingRouter(
            configuration,
            router =>
            {
                router
                    .Add(new RouterCacheRegistration<Item> { Name = "items", Group = "g", Source = withoutSource ? null : new FakeBackend([], new ManualTimeProvider(DateTimeOffset.UnixEpoch)), WithoutSource = withoutSource, RedisKey = key => key })
                    .UseLibraryWhen(_ => true)
                    .UseEnvelope(new InPlaceEnvelopeProxy());
                configure(router);
            });
        return services.BuildServiceProvider();
    }

    private sealed class SingleLoggerProvider(ILogger logger) : ILoggerProvider
    {
        public ILogger CreateLogger(string categoryName) => logger;

        public void Dispose()
        {
        }
    }
}
