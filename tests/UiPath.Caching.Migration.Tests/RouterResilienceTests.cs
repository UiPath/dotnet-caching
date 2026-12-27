using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Policies;

namespace UiPath.Caching.Migration.Tests;

/// <summary>Which resilience the router's own stacks run. A provider of the application may repeat a write after a client timeout, over a value another node stored in between, so the stacks keep the built-in pipeline.</summary>
public sealed class RouterResilienceTests
{
    [Theory]
    [InlineData(RouterServiceCollectionExtensions.StackName)]
    [InlineData(RouterServiceCollectionExtensions.SourceStackName)]
    public async Task The_routers_stacks_do_not_take_over_a_provider_of_the_application(string stack)
    {
        await using var host = Build(services => services.AddSingleton<IResiliencePipelineProvider>(new OwnProvider()));

        Provider(host, stack).Should().BeOfType<DefaultResiliencePipelineProvider>();
    }

    [Theory]
    [InlineData(RouterServiceCollectionExtensions.StackName)]
    [InlineData(RouterServiceCollectionExtensions.SourceStackName)]
    public async Task The_routers_stacks_follow_the_settings_of_the_application(string stack)
    {
        await using var host = Build(services => services.AddSingleton<IResiliencePipelineProvider>(new OwnProvider()).Configure<ResilienceOptions>(o => o.RetryCount = 4));

        var options = NamedCachingContainer.Of(host, stack).Provider.GetRequiredService<IOptions<ResilienceOptions>>().Value;

        options.RetryCount.Should().Be(4);
        options.DurationOfBreak.Should().Be(TimeSpan.FromSeconds(33));
    }

    [Theory]
    [InlineData(RouterServiceCollectionExtensions.StackName)]
    [InlineData(RouterServiceCollectionExtensions.SourceStackName)]
    public async Task The_routers_stacks_have_no_pipeline_when_the_application_turned_it_off(string stack)
    {
        await using var host = Build(services => services.Configure<ResilienceOptions>(o => o.Enabled = false));

        Provider(host, stack).Should().BeSameAs(EmptyResiliencePipelineProvider.Instance);
    }

    private static IResiliencePipelineProvider Provider(IServiceProvider host, string stack) =>
        NamedCachingContainer.Of(host, stack).Provider.GetRequiredService<IResiliencePipelineProvider>();

    private static ServiceProvider Build(Action<IServiceCollection> application)
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = "resilience",
            ["Caching:SourceUri"] = "urn:router-resilience-test-host",
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = "127.0.0.1:1,abortConnect=false,connectTimeout=100",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
            ["Caching:ResiliencePolicies:DurationOfBreak"] = "0:00:33",
        }).Build();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddCaching(configuration, builder => builder.AddRedisConnection().AddRedis());
        application(services);
        services.AddCachingRouter(
            configuration,
            router => router
                .Add(new RouterCacheRegistration<Item> { Name = "items", Group = "g", WithoutSource = true, RedisKey = key => key })
                .UseLibraryWhen(_ => true)
                .UseEnvelope(new InPlaceEnvelopeProxy())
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
        return services.BuildServiceProvider();
    }

    private sealed class OwnProvider : IResiliencePipelineProvider
    {
        public IResiliencePipeline Get(string? name) => EmptyResiliencePipeline.Instance;
    }
}
