using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection.Extensions;
using UiPath.Caching.Config;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.OpenTelemetry;

[ExcludeFromCodeCoverage]
public static class CachingBuilderExtensions
{
    private const string TelemetryEnabledKey = "TelemetryEnabled";

    extension(ICachingBuilder builder)
    {
        public ICachingBuilder AddOpenTelemetry() =>
        builder.AddOpenTelemetry(TelemetryEnabledKey);

        public ICachingBuilder AddOpenTelemetry(string fieldName) =>
            builder.AddOpenTelemetry(builder.Configuration.GetValue<bool?>(fieldName).GetValueOrDefault(true));

        public ICachingBuilder AddOpenTelemetry(bool enabled)
        {
            if (builder.Enabled && enabled)
            {
                builder.Services.TryAddSingleton<ICachingTelemetryProvider, CachingTelemetryProvider>();
            }
            else
            {
                builder.Services.TryAddSingleton<ICachingTelemetryProvider>(NullTelemetryProvider.Instance);
            }

            return builder;
        }
    }
}
