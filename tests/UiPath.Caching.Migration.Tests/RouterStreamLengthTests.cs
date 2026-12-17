using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Config;

namespace UiPath.Caching.Migration.Tests;

public sealed class RouterStreamLengthTests
{
    private const string LengthSetting = "Router:Broadcast:RedisStreams:MaxLength";

    [Fact]
    public void The_router_stream_keeps_2048_entries_by_default()
    {
        using var provider = Build();

        RouterStreamLength(provider).Should().Be(2_048);
    }

    [Fact]
    public void The_library_default_is_not_changed()
    {
        new RedisStreamsTopicOptions().MaxLength.Should().Be(32_768);
    }

    [Fact]
    public void The_configured_length_wins_over_the_default()
    {
        using var provider = Build(settings: [(LengthSetting, "500")]);

        RouterStreamLength(provider).Should().Be(500);
    }

    [Fact]
    public void The_builder_length_wins_over_the_configured_one()
    {
        using var provider = Build(router => router.UseStreamMaxLength(700), [(LengthSetting, "500")]);

        RouterStreamLength(provider).Should().Be(700);
    }

    [Fact]
    public void The_builder_length_wins_over_the_default()
    {
        using var provider = Build(router => router.UseStreamMaxLength(700));

        RouterStreamLength(provider).Should().Be(700);
    }

    [Fact]
    public void The_application_keeps_its_own_length()
    {
        using var provider = Build(router => router.UseStreamMaxLength(700), applicationLength: 9_000);

        provider.GetRequiredService<IOptions<RedisStreamsTopicOptions>>().Value.MaxLength.Should().Be(9_000);
        RouterStreamLength(provider).Should().Be(700);
    }

    [Fact]
    public void The_application_without_a_length_keeps_the_library_default()
    {
        using var provider = Build();

        provider.GetRequiredService<IOptions<RedisStreamsTopicOptions>>().Value.MaxLength.Should().Be(32_768);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void A_builder_length_below_one_is_refused(long length)
    {
        var act = () => new RouterBuilder().UseStreamMaxLength(length);

        act.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Theory]
    [InlineData("0")]
    [InlineData("-5")]
    public void A_configured_length_below_one_is_refused(string value)
    {
        using var provider = Build(settings: [(LengthSetting, value)]);

        var act = () => RouterStreamLength(provider);

        act.Should().Throw<InvalidOperationException>().WithMessage($"*{LengthSetting}*at least 1*");
    }

    private static long? RouterStreamLength(ServiceProvider provider) =>
        provider.GetRequiredKeyedService<StackServices>(RouterServiceCollectionExtensions.StackName).StreamMaxLength;

    private static ServiceProvider Build(Action<RouterBuilder>? configure = null, (string Key, string Value)[]? settings = null, long? applicationLength = null)
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        var values = new Dictionary<string, string?>
        {
            ["Caching:KeyNamespace"] = $"rs{Guid.NewGuid():N}"[..10],
            ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
            ["Caching:Connections:Redis:ConnectionString"] = "127.0.0.1:1,abortConnect=false,connectTimeout=100",
            ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
            ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
        };
        foreach (var (key, value) in settings ?? [])
        {
            values[key] = value;
        }

        var configuration = new ConfigurationBuilder().AddInMemoryCollection(values).Build();
        var source = new FakeBackend([], clock);
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(clock);
        services.AddCaching(configuration, builder => builder.AddRedisConnection());
        if (applicationLength is { } length)
        {
            // As an application sets it in code, on its own options.
            services.Configure<RedisStreamsTopicOptions>(options => options.MaxLength = length);
        }

        services.AddCachingRouter(
            configuration,
            router =>
            {
                router
                    .Add(new RouterCacheRegistration<Item> { Name = "items", Group = "g", Source = source, RedisKey = key => key })
                    .UseLibraryWhen(_ => false)
                    .UseEnvelope(new InPlaceEnvelopeProxy())
                    .UseLibrarySettleBound(TimeSpan.FromSeconds(5));
                configure?.Invoke(router);
            },
            "Router");
        return services.BuildServiceProvider();
    }
}
