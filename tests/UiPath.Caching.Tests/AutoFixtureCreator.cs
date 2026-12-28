using AutoFixture.Kernel;
using UiPath.Caching.Config;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests;

public static class AutoFixtureCreator
{
    public static IFixture NSubstitute() =>
        Create(new AutoNSubstituteCustomization { ConfigureMembers = true });

    private static IFixture Create(ICustomization customization)
    {
        var fixture = new Fixture()
            .Customize(customization);
        // A random limit above zero needs a write stamp, so the cache would refuse to build.
        // Pipelined and scripted merges stay off, as by default: a generated value would also shift the values the options after it get.
        fixture.Customize<RedisCacheOptions>(composer => composer
            .With(options => options.DisconnectedWriteReplayLimit, 0)
            .With(options => options.PipelinedHashMerges, false)
            .With(options => options.ScriptedHashMerges, false));
        fixture.Customizations.Add(new CollectionPropertyOmitter());
        fixture.Customizations.Add(new MultilayerCacheOptionsCustomization());
        fixture.Customizations.Add(new TelemetryProviderCustomization());
        fixture.Customizations.Add(new CachePolicyFactoryCustomization());
        fixture.Customizations.Add(new CacheOptionsCustomization());
        fixture.Customizations.Add(new TimeProviderCustomization());

        fixture.Behaviors.OfType<ThrowingRecursionBehavior>().ToList()
            .ForEach(b => fixture.Behaviors.Remove(b));
        fixture.Behaviors.Add(new OmitOnRecursionBehavior());
        fixture.Behaviors.Add(new GenerationDepthBehavior(10));

        return fixture;
    }
}

/// <summary>Shares a manual clock within each fixture unless a test injects its own.</summary>
public class TimeProviderCustomization : ISpecimenBuilder
{
    private readonly ManualTimeProvider _clock = new();

    public object Create(object request, ISpecimenContext context) =>
        request is Type type && type == typeof(TimeProvider) ? _clock : new NoSpecimen();
}

public class TelemetryProviderCustomization : ISpecimenBuilder
{
    public object Create(object request, ISpecimenContext context)
    {
        if (request is Type type && type == typeof(ICachingTelemetryProvider))
        {
            return NullTelemetryProvider.Instance;
        }
        return new NoSpecimen();
    }
}

public class CachePolicyFactoryCustomization : ISpecimenBuilder
{
    public object Create(object request, ISpecimenContext context)
    {
        if (request is Type type && type == typeof(ICachePolicyFactory))
        {
            var cacheOptions = (CacheOptions)context.Resolve(typeof(CacheOptions));
            return new DefaultCachePolicyFactory(cacheOptions.Policies, cacheOptions.DefaultCachePolicy);
        }
        return new NoSpecimen();
    }
}

public class CacheOptionsCustomization : ISpecimenBuilder
{
    // Pin to a fresh default so AutoFixture doesn't fill DefaultCachePolicy with random data.
    public object Create(object request, ISpecimenContext context)
    {
        if (request is Type type && type == typeof(CacheOptions))
        {
            return new CacheOptions { KeyNamespace = "test" };
        }
        return new NoSpecimen();
    }
}

public class MultilayerCacheOptionsCustomization : ISpecimenBuilder
{
    public object Create(object request, ISpecimenContext context)
    {
        if (request is Type type)
        {
            if (type == typeof(InMemoryRedisCacheOptions))
            {
                return new InMemoryRedisCacheOptions
                {
                    LocalMaxExpiration = TimeSpan.FromMinutes(3),
                    LocalMaxExpirationDisconnected = TimeSpan.FromSeconds(30),
                };
            }
            if (type == typeof(InMemoryCacheOptions))
            {
                return new InMemoryCacheOptions
                {
                    LocalMaxExpiration = TimeSpan.FromMinutes(3),
                    LocalMaxExpirationDisconnected = TimeSpan.FromSeconds(30),
                };
            }
            if (typeof(IMultilayerCacheOptions).IsAssignableFrom(type))
            {
                return new InMemoryRedisCacheOptions
                {
                    LocalMaxExpiration = TimeSpan.FromMinutes(3),
                    LocalMaxExpirationDisconnected = TimeSpan.FromSeconds(30),
                };
            }
        }

        if (request is System.Reflection.PropertyInfo propertyInfo)
        {
            if (propertyInfo.Name == nameof(IMultilayerCacheOptions.LocalMaxExpiration))
            {
                return TimeSpan.FromMinutes(3);
            }
            if (propertyInfo.Name == nameof(IMultilayerCacheOptions.LocalMaxExpirationDisconnected))
            {
                return TimeSpan.FromSeconds(30);
            }
            // Lock-related TimeSpan? fields: AutoFixture fills with sub-millisecond random values
            // which fail LockSettingsValidator.ValidateCross (must be >= DistributedLockPollInterval).
            // Leave them null so the validator treats them as unset.
            if (propertyInfo.Name is nameof(IMultilayerCacheOptions.DistributedLockTimeout)
                or nameof(IMultilayerCacheOptions.DistributedLockExpiry)
                or nameof(IMultilayerCacheOptions.LocalSingleFlightTimeout))
            {
                return new OmitSpecimen();
            }

            // A key format cannot be combined with a custom key strategy factory, which the fixture always supplies, so it stays unset unless a test sets it.
            if (propertyInfo.Name == nameof(RedisCacheOptions.KeyFormat) && propertyInfo.DeclaringType == typeof(RedisCacheOptions))
            {
                return new OmitSpecimen();
            }
        }

        return new NoSpecimen();
    }
}
