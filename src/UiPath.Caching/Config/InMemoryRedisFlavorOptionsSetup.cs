namespace UiPath.Caching.Config;

/// <summary>Builds a flavor's named options from the InMemoryRedis base, then pins an unset Topic to the flavor's own transport.</summary>
internal sealed class InMemoryRedisFlavorOptionsSetup(IServiceProvider services) : IConfigureNamedOptions<InMemoryRedisCacheOptions>, IPostConfigureOptions<InMemoryRedisCacheOptions>
{
    public void Configure(InMemoryRedisCacheOptions options)
    {
    }

    public void Configure(string? name, InMemoryRedisCacheOptions options)
    {
        if (InMemoryRedisFlavors.TopicOf(name) is null)
        {
            return;
        }

        foreach (var setup in services.GetServices<IConfigureOptions<InMemoryRedisCacheOptions>>())
        {
            if (setup is IConfigureNamedOptions<InMemoryRedisCacheOptions> named)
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

    public void PostConfigure(string? name, InMemoryRedisCacheOptions options)
    {
        if (InMemoryRedisFlavors.TopicOf(name) is { } transport && string.IsNullOrWhiteSpace(options.Topic))
        {
            options.Topic = transport;
        }
    }
}
