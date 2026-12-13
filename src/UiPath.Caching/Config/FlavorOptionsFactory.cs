namespace UiPath.Caching.Config;

/// <summary>Builds a flavor's named options as base Configure, base PostConfigure, the flavor's own Configure and section, then its own PostConfigure, and lets a flavor only narrow the base broadcast switch.</summary>
internal sealed class FlavorOptionsFactory<TOptions>(
    IServiceProvider services,
    IReadOnlyList<BroadcastFlavor> flavors,
    Func<TOptions, bool> broadcastOf,
    Action<TOptions, bool> setBroadcast) : IOptionsFactory<TOptions>
    where TOptions : class, IMultilayerCacheOptions, new()
{
    public TOptions Create(string name)
    {
        var setups = services.GetServices<IConfigureOptions<TOptions>>().ToList();
        var posts = services.GetServices<IPostConfigureOptions<TOptions>>().ToList();
        var validations = services.GetServices<IValidateOptions<TOptions>>().ToList();
        if (BroadcastFlavors.Find(flavors, name) is not { } flavor)
        {
            return new OptionsFactory<TOptions>(setups, posts, validations).Create(name);
        }

        var options = new TOptions();
        foreach (var setup in setups.Where(s => !IsFrameworkNamedFor(s, flavor.Name)))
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

        foreach (var post in posts.Where(p => !IsFrameworkNamedFor(p, flavor.Name)))
        {
            post.PostConfigure(Options.DefaultName, options);
        }

        var baseBroadcast = broadcastOf(options);
        options.Topic = null;
        foreach (var setup in setups.OfType<IConfigureNamedOptions<TOptions>>().Where(s => IsForFlavor(s, flavor.Name)))
        {
            setup.Configure(flavor.Name, options);
        }

        foreach (var post in posts.Where(p => IsForFlavor(p, flavor.Name)))
        {
            post.PostConfigure(flavor.Name, options);
        }

        setBroadcast(options, baseBroadcast && broadcastOf(options));
        options.Topic = string.IsNullOrWhiteSpace(options.Topic) ? flavor.Topic : options.Topic;
        Validate(name, options, validations);
        return options;
    }

    private static bool IsFrameworkNamedFor(IConfigureOptions<TOptions> setup, string flavorName) =>
        setup is ConfigureNamedOptions<TOptions> { Name: { } name } && string.Equals(name, flavorName, StringComparison.OrdinalIgnoreCase);

    private static bool IsFrameworkNamedFor(IPostConfigureOptions<TOptions> post, string flavorName) =>
        post is PostConfigureOptions<TOptions> { Name: { } name } && string.Equals(name, flavorName, StringComparison.OrdinalIgnoreCase);

    // A custom named setup decides by the name it is given, so it sees both the base and the flavor name.
    private static bool IsForFlavor(IConfigureNamedOptions<TOptions> setup, string flavorName) =>
        setup is not ConfigureNamedOptions<TOptions> || IsFrameworkNamedFor(setup, flavorName);

    private static bool IsForFlavor(IPostConfigureOptions<TOptions> post, string flavorName) =>
        post is not PostConfigureOptions<TOptions> || IsFrameworkNamedFor(post, flavorName);

    private static void Validate(string name, TOptions options, List<IValidateOptions<TOptions>> validations)
    {
        var failures = new List<string>();
        foreach (var validation in validations)
        {
            var result = validation.Validate(name, options);
            if (result.Failed)
            {
                failures.AddRange(result.Failures);
            }
        }

        if (failures.Count > 0)
        {
            throw new OptionsValidationException(name, typeof(TOptions), failures);
        }
    }
}
