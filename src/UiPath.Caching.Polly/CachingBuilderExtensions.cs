using Polly.Telemetry;
using UiPath.Caching.Policies;

namespace UiPath.Caching.Polly;

[ExcludeFromCodeCoverage]
public static class CachingBuilderExtensions
{
    private const string DefaultSectionName = "ResiliencePolicies";

    extension(ICachingBuilder builder)
    {
        public ICachingBuilder AddResilienceStrategies() =>
        builder.AddResilienceStrategies(DefaultSectionName);

        public ICachingBuilder AddResilienceStrategies(string sectionName) =>
            builder.AddResilienceStrategies(opt => builder.Configuration.GetSection(sectionName).Bind(opt));

        public ICachingBuilder AddResilienceStrategies(Action<ResiliencePoliciesOptions> configureOptions,
            Action<TelemetryOptions>? configureTelemetryOptions = null)
        {
            ResiliencePoliciesOptions options = new();
            configureOptions.Invoke(options);
            builder.Services.Configure(configureOptions);
            if (!builder.Enabled)
            {
                return builder;
            }

            // Turned off here means no pipeline, not the core library's default one.
            if (!options.Enabled)
            {
                return builder.AddCallback();
            }

            if (options.TelemetryEnabled && configureTelemetryOptions is not null)
            {
                builder.Services.Configure(configureTelemetryOptions);
            }

            builder.Services.AddSingleton(sp =>
            {
                var loggerFactory = sp.GetService<ILoggerFactory>() ?? NullLoggerFactory.Instance;
                var resilienceOptions = sp.GetRequiredService<IOptionsMonitor<ResiliencePoliciesOptions>>();
                TelemetryOptions? telemetryOptions = resilienceOptions.CurrentValue.TelemetryEnabled
                    ? sp.GetRequiredService<IOptions<TelemetryOptions>>().Value
                    : null;

                return new ResiliencePipelineFactory(loggerFactory, telemetryOptions, resilienceOptions, sp.GetService<IDisruptionState>());
            });

            // Predefined pipelines, seeded with the same base configuration.
            builder.AddResiliencePipeline(ResiliencePipelineNames.Read, configureOptions);
            builder.AddResiliencePipeline(ResiliencePipelineNames.Write, configureOptions);

            return builder.AddCallback();
        }

        /// <summary>Registers a named resilience pipeline, the scope passed to <see cref="IResiliencePipelineProvider.Get"/>; call it after <see cref="AddResilienceStrategies(ICachingBuilder, Action{ResiliencePoliciesOptions}, Action{TelemetryOptions})"/>. It can also retune the predefined <see cref="ResiliencePipelineNames.Read"/> and <see cref="ResiliencePipelineNames.Write"/> pipelines.</summary>
        public ICachingBuilder AddResiliencePipeline(string name, Action<ResiliencePoliciesOptions> configureOptions)
        {
            ArgumentNullException.ThrowIfNull(builder);
            ArgumentException.ThrowIfNullOrEmpty(name);
            ArgumentNullException.ThrowIfNull(configureOptions);

            GetOrAddRegistry(builder.Services).Add(name);
            builder.Services.Configure(name, configureOptions);
            return builder;
        }

        private ICachingBuilder AddCallback()
        {
            builder.RegisterOnCompleteCallback(typeof(CachingBuilderExtensions), b =>
                b.Services.TryAddSingleton<IResiliencePipelineProvider>(sp => sp.BuildResiliencePipelineProvider(b)));

            return builder;
        }
    }

    extension(IServiceProvider serviceProvider)
    {
        private IResiliencePipelineProvider BuildResiliencePipelineProvider(ICachingBuilder builder)
        {
            if (!builder.Enabled)
            {
                return EmptyResiliencePipelineProvider.Instance;
            }

            // Turned off, the strategies registered neither; an application's own factory then has no pipeline to build.
            if (serviceProvider.GetService<ResiliencePipelineFactory>() is not { } factory
                || serviceProvider.GetService<ResiliencePipelineRegistry>() is not { } registry)
            {
                return EmptyResiliencePipelineProvider.Instance;
            }

            // The settings hold every call in order, so strategies turned off after they were turned on are off.
            return new ResiliencePipelineProvider(factory, registry, serviceProvider.GetRequiredService<IOptionsMonitor<ResiliencePoliciesOptions>>().CurrentValue.Enabled);
        }
    }

    private static ResiliencePipelineRegistry GetOrAddRegistry(IServiceCollection services)
    {
        if (services.FirstOrDefault(d => d.ServiceType == typeof(ResiliencePipelineRegistry))?.ImplementationInstance is ResiliencePipelineRegistry existing)
        {
            return existing;
        }

        ResiliencePipelineRegistry registry = new();
        services.AddSingleton(registry);
        return registry;
    }
}
