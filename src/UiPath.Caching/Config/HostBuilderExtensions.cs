using Microsoft.Extensions.Hosting;

namespace UiPath.Caching.Config;

[ExcludeFromCodeCoverage]
public static class HostBuilderExtensions
{
    /// <summary>Adds a delegate for configuring the <see cref="ICachingBuilder"/>. This may be called multiple times.</summary>
    public static IHostBuilder ConfigureCaching(this IHostBuilder hostBuilder, Action<ICachingBuilder> configureCaching) =>
        hostBuilder.ConfigureServices((context, collection) => collection.AddCaching(context.Configuration, builder => configureCaching(builder)));
}
