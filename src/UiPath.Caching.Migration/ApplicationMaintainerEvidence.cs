using Microsoft.Extensions.Hosting;
using UiPath.Caching.Broadcast.Redis;

namespace UiPath.Caching.Migration;

/// <summary>
/// How the application's service collection registers the stream maintainer as a hosted service, read when asked, once every registration is in.
/// Only the standard registration is supported while a move can run: by type, so the maintainer is built from the DI options that carry the move's hold and the key exemptions. An instance, a factory that declares the maintainer as its result or a type derived from it takes its connector, namespace, pattern and hold from elsewhere, so the router refuses to start beside one.
/// A factory that does not declare what it builds (a lambda over <see cref="IHostedService"/>) is unknown and is not refused: finding out would mean building every hosted service of the application early, with whatever their constructors do, so that is the limit of this check.
/// </summary>
internal sealed class ApplicationMaintainerEvidence(Func<IEnumerable<ServiceDescriptor>> descriptors)
{
    /// <summary>Whether the maintainer is registered by type, whatever its options say now: they may be configured after the registration, in either direction.</summary>
    public bool Registered => Classify(descriptors()).Standard;

    /// <summary>The kind of the first registration of the maintainer the router does not support, or null when there is none.</summary>
    public string? Unsupported => Classify(descriptors()).Unsupported;

    internal static (bool Standard, string? Unsupported) Classify(IEnumerable<ServiceDescriptor> registrations)
    {
        var standard = false;
        string? unsupported = null;
        foreach (var descriptor in registrations)
        {
            if (descriptor.ServiceType != typeof(IHostedService) || descriptor.IsKeyedService)
            {
                continue;
            }

            if (descriptor.ImplementationType == typeof(RedisStreamHealthMaintainer))
            {
                standard = true;
            }
            else if (descriptor.ImplementationType is { } type && typeof(RedisStreamHealthMaintainer).IsAssignableFrom(type))
            {
                unsupported ??= "a type derived from the maintainer";
            }
            else if (descriptor.ImplementationInstance is RedisStreamHealthMaintainer)
            {
                unsupported ??= "a ready-made instance";
            }
            else if (descriptor.ImplementationFactory is not null)
            {
                var factory = descriptor.ImplementationFactory;
                if (BuildsMaintainer(FactoryResultOf(factory)) || BuildsMaintainer(factory.Method.ReturnType))
                {
                    unsupported ??= "a factory that builds the maintainer";
                }
            }
        }

        return (standard, unsupported);
    }

    private static bool BuildsMaintainer(Type? built) => built is not null && typeof(RedisStreamHealthMaintainer).IsAssignableFrom(built);

    // A factory declared as Func<IServiceProvider, T> says T, and the method behind it (a method group) says its own declared return type; neither is invoked. A lambda over IHostedService or object says nothing, and is not refused.
    private static Type? FactoryResultOf(Func<IServiceProvider, object>? factory) =>
        factory?.GetType() is { IsGenericType: true } type && type.GenericTypeArguments.Length == 2 ? type.GenericTypeArguments[1] : null;
}
