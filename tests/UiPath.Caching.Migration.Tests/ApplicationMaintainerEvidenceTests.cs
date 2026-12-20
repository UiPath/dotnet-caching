using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Migration.Tests;

// How the router tells whether the application's own stream maintainer is registered the one way it supports: by type.
public sealed class ApplicationMaintainerEvidenceTests
{
    [Fact]
    public void A_maintainer_registered_by_type_is_the_standard_one()
    {
        var services = new ServiceCollection().AddHostedService<RedisStreamHealthMaintainer>();

        ApplicationMaintainerEvidence.Classify(services).Should().Be((true, (string?)null));
    }

    [Fact]
    public void A_maintainer_registered_as_an_instance_is_unsupported()
    {
        var instance = (IHostedService)RuntimeHelpers.GetUninitializedObject(typeof(RedisStreamHealthMaintainer));
        var services = new ServiceCollection().AddSingleton(instance);

        var (standard, unsupported) = ApplicationMaintainerEvidence.Classify(services);

        standard.Should().BeFalse();
        unsupported.Should().Contain("instance");
    }

    [Fact]
    public void A_factory_that_names_the_maintainer_is_unsupported()
    {
        var services = new ServiceCollection().AddHostedService<RedisStreamHealthMaintainer>(_ => null!);

        ApplicationMaintainerEvidence.Classify(services).Unsupported.Should().Contain("builds the maintainer");
    }

    [Fact]
    public void A_factory_that_does_not_say_what_it_builds_is_unknown_and_neither_refused_nor_taken_for_the_standard_one()
    {
        var services = new ServiceCollection().AddSingleton<IHostedService>(_ => null!);
        var evidence = new ApplicationMaintainerEvidence(() => services);

        evidence.Unsupported.Should().BeNull("finding out would build every hosted service early; this is the documented limit");
        evidence.Registered.Should().BeFalse();
    }

    [Fact]
    public void Other_hosted_services_are_no_maintainer()
    {
        var services = new ServiceCollection().AddHostedService<OtherService>().AddHostedService(_ => new OtherService());

        ApplicationMaintainerEvidence.Classify(services).Should().Be((false, (string?)null));
    }

    [Fact]
    public void A_method_group_that_returns_the_maintainer_or_a_type_derived_from_it_is_unsupported()
    {
        var plain = new ServiceCollection().AddSingleton<IHostedService>(BuildMaintainer);
        var derived = new ServiceCollection().AddSingleton<IHostedService>(BuildDerived);

        ApplicationMaintainerEvidence.Classify(plain).Unsupported.Should().Contain("builds the maintainer");
        ApplicationMaintainerEvidence.Classify(derived).Unsupported.Should().Contain("builds the maintainer");
    }

    [Fact]
    public void A_method_group_that_returns_another_service_is_not_refused()
    {
        var services = new ServiceCollection().AddSingleton<IHostedService>(BuildOther);

        ApplicationMaintainerEvidence.Classify(services).Should().Be((false, (string?)null));
    }

    private static RedisStreamHealthMaintainer BuildMaintainer(IServiceProvider provider) => throw new InvalidOperationException("never invoked");

    private static DerivedMaintainer BuildDerived(IServiceProvider provider) => throw new InvalidOperationException("never invoked");

    private static OtherService BuildOther(IServiceProvider provider) => throw new InvalidOperationException("never invoked");
    private sealed class DerivedMaintainer(IRedisConnector connector, ICachingTelemetryProvider telemetry, IOptions<RedisStreamsTopicOptions> streams, IOptions<RedisCacheOptions> redis, IOptions<CacheOptions> cache, ILogger<RedisStreamHealthMaintainer> logger, TimeProvider time) : RedisStreamHealthMaintainer(connector, telemetry, streams, redis, cache, logger, time);

    private sealed class OtherService : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}
