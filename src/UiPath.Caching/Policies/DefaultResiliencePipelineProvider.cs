using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Policies;

/// <summary>Gives the predefined read and write names the built-in pipeline and every other name the empty one.</summary>
internal sealed class DefaultResiliencePipelineProvider : IResiliencePipelineProvider
{
    private readonly DefaultResiliencePipeline _read;
    private readonly DefaultResiliencePipeline _write;

    public DefaultResiliencePipelineProvider(ResilienceOptions options, TimeProvider clock, ILoggerFactory loggerFactory, ICachingTelemetryProvider telemetry, IDisruptionState? disruptionState)
    {
        var logger = loggerFactory.CreateLogger<DefaultResiliencePipeline>();
        _read = Create(ResiliencePipelineNames.Read);
        _write = Create(ResiliencePipelineNames.Write);

        DefaultResiliencePipeline Create(string name) =>
            new(name, options, clock, new ResilienceEvents(name, logger, options.TelemetryEnabled ? telemetry : null), disruptionState);
    }

    public IResiliencePipeline Get(string? name) => name switch
    {
        ResiliencePipelineNames.Read => _read,
        ResiliencePipelineNames.Write => _write,
        _ => EmptyResiliencePipeline.Instance,
    };

    /// <summary>Whether <paramref name="descriptor"/> is the library's own registration of <see cref="Create"/>, so neither the application nor the Polly package made one.</summary>
    internal static bool IsDefault(ServiceDescriptor descriptor) =>
        !descriptor.IsKeyedService && Equals(descriptor.ImplementationFactory, (Func<IServiceProvider, IResiliencePipelineProvider>)Create);

    /// <summary>The provider for the container's settings; the empty one when they turn resilience off, so the commands pay nothing for it.</summary>
    internal static IResiliencePipelineProvider Create(IServiceProvider services)
    {
        var options = services.GetRequiredService<IOptions<ResilienceOptions>>().Value;
        return options.Enabled
            ? new DefaultResiliencePipelineProvider(
                options,
                services.GetService<TimeProvider>() ?? TimeProvider.System,
                services.GetRequiredService<ILoggerFactory>(),
                services.GetRequiredService<ICachingTelemetryProvider>(),
                services.GetService<IDisruptionState>())
            : EmptyResiliencePipelineProvider.Instance;
    }
}
