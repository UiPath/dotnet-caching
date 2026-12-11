#if !NET11_0_OR_GREATER
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using UiPath.Caching.Config;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Redis;
using UiPath.Caching.Sample.MoveSample;

namespace UiPath.Caching.Migration.Tests;

// The sample's move wiring with no Redis: off by default, and each step registers its own move with the prefixes, flags and envelope it needs.
public class MoveSampleWiringTests
{
    private const string Unreachable = "127.0.0.1:1,abortConnect=false,connectTimeout=100";
    private static readonly TimeSpan ClockBound = TimeSpan.FromMilliseconds(1500);

    [Fact]
    public void Without_a_step_the_sample_adds_nothing()
    {
        var services = new ServiceCollection();

        services.AddMoveSample(Configuration(step: null));

        services.Should().BeEmpty();
    }

    [Fact]
    public async Task The_format_step_prefixes_the_app_connection_and_the_router_keys()
    {
        await using var provider = Provider(MoveSampleSetup.FormatStep);

        provider.GetRequiredService<IRedisConnector>().Should().BeOfType<PrefixedConnector>().Which.Prefix.Should().Be(MoveSampleSetup.ConnectionPrefix);
        provider.GetRequiredService<IOptions<RedisCacheOptions>>().Value.KeyPrefix.Should().Be(MoveSampleSetup.ConnectionPrefix);
        MoveSampleSetup.RouterConfiguration(Configuration(MoveSampleSetup.FormatStep), MoveSampleSetup.FormatStep)[MoveSampleSetup.RouterKeyPrefixKey].Should().Be(MoveSampleSetup.ConnectionPrefix);
    }

    [Fact]
    public async Task The_instance_step_keeps_the_app_connection_unprefixed()
    {
        await using var provider = Provider(MoveSampleSetup.InstanceStep);

        provider.GetRequiredService<IRedisConnector>().Should().NotBeOfType<PrefixedConnector>();
        MoveSampleSetup.RouterConfiguration(Configuration(MoveSampleSetup.InstanceStep), MoveSampleSetup.InstanceStep)[MoveSampleSetup.RouterKeyPrefixKey].Should().BeNull();
    }

    [Fact]
    public void The_format_step_routes_by_the_flags_and_moves_the_older_clients_keys()
    {
        var router = Router(MoveSampleSetup.FormatStep, out var sample);

        router.Envelope.Should().BeOfType<LegacyEnvelope>();
        router.BypassFlag.Should().NotBeNull();
        router.LibraryPredicate.Should().NotBeNull();
        router.CutoverPredicate.Should().NotBeNull();
        router.InstanceMove.Should().BeNull();
        var move = router.BuildKeyMove()!;
        move.Stages.Should().BeOfType<StringFlagStageSource>();
        move.Caches.Should().ContainSingle().Which.Should().Match<KeyMoveCache>(cache => cache.Name == MoveSampleSetup.CacheName && !cache.NoOrigin);
        AssertAlertsReach(move, sample);
    }

    [Fact]
    public void The_instance_step_reads_the_old_server_through_the_tagged_prefix()
    {
        var router = Router(MoveSampleSetup.InstanceStep, out var sample);

        var move = router.InstanceMove!;
        move.Groups.Should().Equal(MoveSampleSetup.Group);
        move.Source.Should().BeOfType<PrefixedConnector>().Which.Prefix.Should().Be(MoveSampleSetup.ConnectionPrefix);
        move.SlotIndependent.Should().BeTrue();
        move.ClockRegressionBound.Should().Be(ClockBound);
        move.StageSource.Should().BeOfType<StringFlagStageSource>();
        router.BypassFlag.Should().NotBeNull();
        router.CutoverPredicate.Should().NotBeNull();
        AssertAlertsReach(router.BuildKeyMove()!, sample);
    }

    [Fact]
    public async Task An_instance_move_group_stops_only_at_the_library_that_has_not_started()
    {
        await using var provider = Provider(MoveSampleSetup.InstanceStep);
        var operations = provider.GetRequiredService<IKeyMoveOperations>();
        var confirm = KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.EnableInstanceMove)!;

        var enable = () => operations.EnableInstanceMoveAsync(MoveSampleSetup.Group, confirm);

        await enable.Should().ThrowAsync<InvalidOperationException>().WithMessage("The library is not started*");
    }

    [Fact]
    public void The_instance_step_needs_a_clock_regression_bound()
    {
        var configuration = Configuration(MoveSampleSetup.InstanceStep, withClockBound: false);
        var sample = Sample(MoveSampleSetup.InstanceStep);

        var act = () => MoveSampleSetup.ConfigureRouter(new RouterBuilder(), sample, configuration);

        act.Should().Throw<InvalidOperationException>().WithMessage("*ClockRegressionBound*no default*");
    }

    [Fact]
    public void An_unknown_step_fails_the_registration()
    {
        var act = () => new ServiceCollection().AddMoveSample(Configuration("Copy"));

        act.Should().Throw<InvalidOperationException>().WithMessage("*Format or Instance*");
    }

    private static void AssertAlertsReach(KeyMoveSetup move, MoveSampleState sample)
    {
        move.Alert!(new KeyMoveAlert(MoveSampleSetup.Group, "probe", string.Empty));

        sample.Alerts.Should().ContainSingle().Which.Should().Contain("probe");
    }

    private static RouterBuilder Router(string step, out MoveSampleState sample)
    {
        var router = new RouterBuilder();
        sample = Sample(step);
        MoveSampleSetup.ConfigureRouter(router, sample, Configuration(step));
        return router;
    }

    private static MoveSampleState Sample(string step) =>
        new(step, StackExchange.Redis.ConnectionMultiplexer.Connect(Unreachable), new MoveSampleFlags(StackExchange.Redis.ConnectionMultiplexer.Connect(Unreachable)), new ItemOrigin(StackExchange.Redis.ConnectionMultiplexer.Connect(Unreachable)));

    private static ServiceProvider Provider(string step)
    {
        var configuration = Configuration(step);
        var services = new ServiceCollection().AddLogging();
        services.AddCaching(configuration, builder => builder.AddRedisConnection().AddRedis().AddBroadcast());
        services.AddMoveSample(configuration);
        return services.BuildServiceProvider();
    }

    private static IConfiguration Configuration(string? step, bool withClockBound = true) => new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
    {
        ["Caching:KeyNamespace"] = "app",
        ["Caching:DefaultCache"] = KnownCacheProviderNames.Redis,
        ["Caching:Connections:Redis:ConnectionString"] = Unreachable,
        ["Caching:Connections:Redis:WarmUpOnStart"] = "false",
        ["Caching:Connections:Redis:PlannedMaintenanceEnabled"] = "false",
        ["MoveSample:Step"] = step,
        ["MoveSample:SourceConnectionString"] = Unreachable,
        ["MoveSample:ClockRegressionBound"] = withClockBound ? ClockBound.ToString() : null,
        ["Caching:Connections:SecondaryRedis:ConnectionString"] = Unreachable,
        ["MoveSample:Router:KeyNamespace"] = "movesample",
        ["MoveSample:Router:KeyMove:ExpectedReplicasPerMaster"] = "0",
    }).Build();
}
#endif
