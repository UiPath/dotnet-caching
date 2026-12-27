using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Policies;

namespace UiPath.Caching.Tests.Fakes;

internal static class ResilienceServiceCollectionExtensions
{
    /// <summary>For a test of what lies under the pipeline: one that holds a reply past the default timeout, counts the commands of a failed call, or pins what the cache itself allocates.</summary>
    public static IServiceCollection WithoutResilience(this IServiceCollection services) =>
        services.Configure<ResilienceOptions>(static options => options.Enabled = false);
}
