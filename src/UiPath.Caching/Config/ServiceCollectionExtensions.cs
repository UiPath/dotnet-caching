namespace UiPath.Caching.Config;

[ExcludeFromCodeCoverage]
public static class ServiceCollectionExtensions
{
    private const string DefaultSectionName = "Caching";

    extension(IServiceCollection services)
    {
        public IServiceCollection AddCaching(IConfiguration configuration, string sectionName = DefaultSectionName) =>
        services.AddCaching(configuration, configure: null, sectionName);

        /// <summary>Binds <see cref="CacheOptions"/> from <paramref name="configuration"/>. The binder is passed by name: positionally it lands on the <c>configure</c> parameter, type-checks as <c>Action&lt;ICachingBuilder&gt;</c> and leaves the section unread.</summary>
        public IServiceCollection AddCaching(IConfigurationSection configuration)
        {
            RemovedConfigurationKeys.ThrowIfPresent(configuration, RemovedConfigurationKeys.Caching);
            KeyNamespaceConfiguration.ThrowIfKeysDiffer(configuration);
            return services.AddCaching(configuration, configure: null, configureOptions: opt => configuration.Bind(opt));
        }

        public IServiceCollection AddCaching(Action<ICachingBuilder> configure) =>
            services.AddCaching(null, configure);

        public IServiceCollection AddCaching(IConfiguration configuration, Action<ICachingBuilder>? configure = null, string sectionName = DefaultSectionName)
        {
            IConfigurationSection section = configuration.GetSection(sectionName);
            RemovedConfigurationKeys.ThrowIfPresent(section, RemovedConfigurationKeys.Caching);
            KeyNamespaceConfiguration.ThrowIfKeysDiffer(section);
            return services.AddCaching(section, configure, opt => section.Bind(opt));
        }

        public IServiceCollection AddCaching(Action<ICachingBuilder> configure, Action<CacheOptions> configureOptions) =>
            services.AddCaching(null, configure, configureOptions);

        public IServiceCollection AddCaching(IConfigurationSection? configuration = null, Action<ICachingBuilder>? configure = null, Action<CacheOptions>? configureOptions = null)
        {
            ArgumentNullException.ThrowIfNull(services);
            configuration ??= NullConfigurationSection.Instance;

            services.AddOptions();

            var options = new CacheOptions();
            if (configureOptions != null)
            {
                configureOptions(options);
                services.Configure(configureOptions);
            }

            SeedDefaultKeyCasing(options);

            if (options.Enabled)
            {
                services.TryAddSingleton<ICacheFactory>(sp => new CacheFactory(
                    sp.GetRequiredService<IOptions<CacheOptions>>(),
                    sp.GetServices<ICacheProvider>(),
                    sp.GetService<ICachePolicyFactory>()));
            }
            else
            {
                services.TryAddSingleton<ICacheFactory, NullCacheFactory>();
            }

            services.TryAddTransient<Func<ICacheFactory>>(ctx => () => ctx.GetRequiredService<ICacheFactory>());
            services.TryAddTransient(typeof(ICache<>), typeof(Cache<>));
            services.TryAddTransient(typeof(IHashCache<>), typeof(HashCache<>));

            services.TryAddTimeProvider();
            services.ReserveRedisKeyspace(RedisKeyspaces.String, "ICache");
            services.ReserveRedisKeyspace(RedisKeyspaces.Hash, "IHashCache");
            services.ReserveRedisKeyspace(RedisKeyspaces.PubSub, "broadcast pub/sub channels");
            services.ReserveRedisKeyspace(RedisKeyspaces.Streams, "broadcast streams");
            services.ReserveRedisKeyspace(RedisKeyspaces.Maintenance, "the planned-maintenance probe");
            var builder = new CachingBuilder(services, configuration)
            {
                Enabled = options.Enabled,
            };
            configure?.Invoke(builder);
            builder.Complete();
            if (builder.Enabled)
            {
                StartupPrecompile.Start();
            }

            return services;
        }

        /// <summary>The library's one clock: <see cref="TimeProvider.System"/> unless the container already has a <see cref="TimeProvider"/>.</summary>
        public IServiceCollection TryAddTimeProvider()
        {
            services.TryAddSingleton(TimeProvider.System);
            return services;
        }

        public IServiceCollection TryAddMemoryCacheFactory()
        {
            services.TryAddTimeProvider();
            services.TryAddSingleton<IMemoryCacheFactory>(sp =>
                new MemoryCacheFactory(sp.GetRequiredService<TimeProvider>(),
                sp.GetService<ILoggerFactory>() ?? NullLoggerFactory.Instance));
            return services;
        }

        public IServiceCollection TryConfigure<TOptions>(Action<TOptions> configureOptions)
             where TOptions : class
        {
            if (!services.Any(d => d.ServiceType == typeof(IConfigureOptions<TOptions>)))
            {
                services.Configure(configureOptions);
            }
            return services;
        }
    }

    /// <summary>Validates the casing and seeds <see cref="CacheKey.DefaultCasing"/>. Called eagerly from <c>AddCaching</c>, so a key built before options resolve uses the right casing, and again from PostConfigure for options registered later. Validation matters because configuration binding accepts an out-of-range enum numerically.</summary>
    internal static void SeedDefaultKeyCasing(CacheOptions options)
    {
        if (options.KeyCasing is not (CacheKeyCasing.Insensitive or CacheKeyCasing.Sensitive))
        {
            throw new InvalidOperationException(
                $"CacheOptions.KeyCasing has the unsupported value {(int)options.KeyCasing}. Use {nameof(CacheKeyCasing.Insensitive)} or {nameof(CacheKeyCasing.Sensitive)}.");
        }

        CacheKey.DefaultCasing = options.KeyCasing;
    }
}
