namespace UiPath.Caching.Config;

/// <summary>Builds a flavor's named options from the alias's base options, then replays the base post-configures and pins an unset Topic to the flavor's own transport.</summary>
internal sealed class FlavorOptionsSetup<TOptions>(IServiceProvider services, IReadOnlyList<BroadcastFlavor> flavors) : IConfigureNamedOptions<TOptions>, IPostConfigureOptions<TOptions>
    where TOptions : class, IMultilayerCacheOptions
{
    public void Configure(TOptions options)
    {
    }

    public void Configure(string? name, TOptions options)
    {
        if (BroadcastFlavors.Find(flavors, name) is null)
        {
            return;
        }

        foreach (var setup in services.GetServices<IConfigureOptions<TOptions>>())
        {
            if (setup is IConfigureNamedOptions<TOptions> named)
            {
                named.Configure(Options.DefaultName, options);
            }
            else
            {
                setup.Configure(options);
            }
        }

        options.Topic = null;
    }

    public void PostConfigure(string? name, TOptions options)
    {
        if (BroadcastFlavors.Find(flavors, name) is not { } flavor)
        {
            return;
        }

        var own = options.Topic;
        foreach (var setup in services.GetServices<IPostConfigureOptions<TOptions>>())
        {
            setup.PostConfigure(Options.DefaultName, options);
        }

        options.Topic = string.IsNullOrWhiteSpace(own) ? flavor.Topic : own;
    }
}
