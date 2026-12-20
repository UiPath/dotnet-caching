using UiPath.Caching.Broadcast.Redis;
using UiPath.Caching.Config;

namespace UiPath.Caching.Migration;

/// <summary>What the application's own caches must be for the library cache definitions of an instance move to be moved: a move copies keys, and a factory cache is served by the application's own Redis tier, which the router does not route yet.</summary>
internal static class LibraryCacheTier
{
    /// <summary>Refuses a router whose library cache definitions the move could not carry.</summary>
    /// <exception cref="InvalidOperationException">The factory's Redis tier is not on the instance the move ends on, a definition's provider is not one the factory resolves to a Redis tier, or the application's streams cannot be named.</exception>
    public static void Require(IServiceProvider root, RouterBuilder builder, InstanceStreams? streams)
    {
        RequireDestination(RouterServiceCollectionExtensions.NamedDestination(root, builder.InstanceMove) is not null);
        RequireProviders(root.GetRequiredService<ICacheFactory>(), builder.LibraryDefinitions, root.GetRequiredService<IRedisConnector>(), root.GetRequiredService<IOptions<RedisCacheOptions>>().Value, root.GetService<IOptions<CacheOptions>>()?.Value);
        // The registration is asked, as the advertisement does: with no Streams provider registered the application writes no stream, whatever its options default to.
        HoldApplicationStreams(root, streams);
    }

    /// <summary>Names the stream keys of the application's own broadcast on the move's streams, when the application has a Streams provider registered.</summary>
    internal static void HoldApplicationStreams(IServiceProvider root, InstanceStreams? streams)
    {
        if (streams is not null && StreamsRegistered(root))
        {
            streams.ApplicationPrefix = ApplicationStreamPrefix(
                root.GetService<IOptions<CacheOptions>>()?.Value,
                root.GetService<IOptions<RedisStreamsTopicOptions>>()?.Value,
                root.GetService<PerTopicOptionsRegistry<RedisStreamsTopicOptions>>());
        }
    }

    internal static bool KeepsDataInRedis(string provider) =>
        provider.Equals(KnownCacheProviderNames.Redis, StringComparison.OrdinalIgnoreCase)
        || provider.Equals(KnownCacheProviderNames.InMemoryRedis, StringComparison.OrdinalIgnoreCase)
        || provider.Equals(KnownCacheProviderNames.InMemoryRedisStreams, StringComparison.OrdinalIgnoreCase)
        || provider.Equals(KnownCacheProviderNames.InMemoryRedisPubSub, StringComparison.OrdinalIgnoreCase);

    /// <summary>The application's factory caches are served by the application's connector. With no named destination that is the router's own connection, the instance the move ends on, so the factory reads what the move copied; with a named one it stays on the source, which the move retires.</summary>
    internal static void RequireDestination(bool namedDestination)
    {
        if (namedDestination)
        {
            throw new InvalidOperationException("A library cache cannot be moved to a named destination: the application's factory caches read the application's own connector, which stays on the source instance, so after the move retires the source's keys they would miss every key it copied. Serving a factory cache from the destination needs the routed tier of library caches, which comes in a later release. Leave InstanceMoveOptions.Destination unset so the application's own connection is the destination, or move the cache with a registered key map.");
        }
    }

    /// <summary>The provider the factory builds each definition's cache from, not the one it names, must keep its data in Redis: a disabled provider can fall back to another, which would leave the keys the move owns unread.</summary>
    internal static void RequireProviders(ICacheFactory factory, IEnumerable<LibraryCacheDefinition> definitions, IRedisConnector? connector = null, RedisCacheOptions? redisOptions = null, CacheOptions? cacheOptions = null)
    {
        if (factory is not CacheFactory resolving)
        {
            throw new InvalidOperationException($"The application's cache factory is a {factory.GetType().Name}, which cannot say which provider builds a library cache, so a library cache of an instance move is refused.");
        }

        var redis = resolving.ProviderFor(KnownCacheProviderNames.Redis);
        foreach (var definition in definitions)
        {
            var provider = resolving.ProviderFor(definition.Provider);
            RequireRedisProvider(definition, provider, redis);
            if (connector is not null)
            {
                RequireApplicationsOwn(definition, resolving, redis!, provider!, connector, redisOptions, cacheOptions);
            }

            RequireNoStreams(definition, provider!);
            RequireNoOutsideLocks(definition, provider!);
        }
    }
    /// <summary>The start of the stream keys the application's own broadcast writes, which the inventory counts as streams when the application's namespace is not the router's; null when the application writes none.</summary>
    internal static string? ApplicationStreamPrefix(CacheOptions? cache, RedisStreamsTopicOptions? streams, PerTopicOptionsRegistry<RedisStreamsTopicOptions>? topics = null)
    {
        if (cache is not { BroadcastEnabled: true } || streams is not { Enabled: true })
        {
            return null;
        }

        // A topic can name its streams by a strategy of its own while the global one stays unset.
        return streams.RedisStreamKeyStrategy is null && topics?.AnyOverride(streams.Clone, options => options.RedisStreamKeyStrategy is not null) != true
            ? new PrefixStrategy(RedisKeyspaces.Streams, cache).GetRedisKey(string.Empty).ToString()
            : throw new InvalidOperationException("The application's broadcast streams are named by a custom RedisStreamKeyStrategy, globally or for a topic, so the move cannot tell which keys under its prefix are those streams: a library cache is refused.");
    }

    private static void RequireRedisProvider(LibraryCacheDefinition definition, ICacheProvider? provider, ICacheProvider? redis)
    {
        if (provider is null || !KeepsDataInRedis(provider.Name))
        {
            throw new InvalidOperationException($"The factory builds the library cache '{definition.Name}' from the provider '{provider?.Name ?? "none"}', not from '{definition.Provider}' it names, and that keeps no data in Redis, so it has no keys to move.");
        }

        // A layered provider keeps its data in the Redis provider, which can be off and fall back as well.
        if (redis is null || !string.Equals(redis.Name, KnownCacheProviderNames.Redis, StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException($"The library cache '{definition.Name}' keeps its data in the Redis provider, which the factory resolves to '{redis?.Name ?? "none"}': it is disabled or replaced by the fallback, so the keys the move owns would not be read.");
        }

        // A name proves nothing: CacheFactory.AddProvider can register any provider under a name of the library's, and only the library's own Redis-backed providers write the keys the move owns.
        if (!IsRedisBacked(provider) || !IsRedisBacked(redis))
        {
            var custom = IsRedisBacked(provider) ? redis : provider;
            throw new InvalidOperationException($"The provider '{custom.Name}' that serves the library cache '{definition.Name}' is a {custom.GetType().Name}, not a Redis-backed provider of the library, so the keys it writes may not be the keys the move owns. Only the library's own Redis, InMemoryRedis, InMemoryRedisStreams and InMemoryRedisPubSub providers are supported.");
        }

        // A layered provider composes its own key strategy after the definition's, which the move does not know, so the keys it writes would not be the keys it owns.
        if (provider is IProviderKeyStrategy { ProviderKeyStrategy: not null })
        {
            throw new InvalidOperationException($"The provider '{provider.Name}' that builds the library cache '{definition.Name}' has a key strategy of its own (a provider-level CacheKeyStrategy), which the cache applies before the key reaches Redis and the move does not, so the keys the move owns would not be the keys the cache writes. Leave the provider's CacheKeyStrategy unset and give the definition the key strategy.");
        }
    }

    // Only providers the application's own container built are accepted: one a caller built or registered by hand with another connector, options, factory or key strategy factory writes where, and under names, the move does not read.
    private static void RequireApplicationsOwn(LibraryCacheDefinition definition, CacheFactory factory, ICacheProvider redis, ICacheProvider provider, IRedisConnector connector, RedisCacheOptions? redisOptions, CacheOptions? cacheOptions)
    {
        if (redis is not RedisCacheProvider own
            || !ReferenceEquals(own.Connector, connector)
            || !ReferenceEquals(own.RedisOptions, redisOptions)
            || (cacheOptions is not null && !ReferenceEquals(own.CacheOptionsInUse, cacheOptions)))
        {
            throw new InvalidOperationException($"The Redis provider that serves the library cache '{definition.Name}' does not use the application's own Redis connector and options (it was built or registered with its own), so the keys it writes may not be the keys, or on the instance, the move reads.");
        }

        if (redisOptions?.RedisKeyStrategyFactory is not null and not DefaultRedisKeyStrategyFactory)
        {
            throw new InvalidOperationException($"The library cache '{definition.Name}' is served with a custom IRedisKeyStrategyFactory, which may name its keys differently on each call, so the keys it writes may not be the keys the move owns. Leave RedisCacheOptions.RedisKeyStrategyFactory unset.");
        }

        if (Served(provider) is InMemoryRedisCacheProvider layered
            && (!ReferenceEquals(layered.FactoryInUse, factory) || (cacheOptions is not null && !ReferenceEquals(layered.CacheOptionsInUse, cacheOptions))))
        {
            throw new InvalidOperationException($"The provider '{layered.Name}' that serves the library cache '{definition.Name}' builds its Redis tier from another cache factory or other cache options than the application's own (it was built or registered with its own), so the keys it writes may not be the keys the move reads.");
        }
    }

    // The provider that serves the cache is the one an alias resolves to, which the named options of its flavor decide: only Streams are refused, which Pub/Sub, a plain tier and no broadcast do not use.
    private static void RequireNoStreams(LibraryCacheDefinition definition, ICacheProvider provider)
    {
        if (Served(provider) is InMemoryRedisCacheProvider { BroadcastsOverStreams: true })
        {
            throw new InvalidOperationException($"The library cache '{definition.Name}' broadcasts over Redis Streams; instance move support for it comes with routed broadcast. Use the Redis provider, InMemoryRedis over Pub/Sub, or turn broadcast off for it.");
        }
    }

    // The lock keys a layered cache takes, for a distributed lock and for a rehydration, are named outside the key namespace, and so sit outside the keyspace the move counts: they would read as foreign keys on the destination. The definition's own setting decides when it gives one, as it does for the cache. A rehydration setting counts only in a policy the definition supplies whole, since the cache uses a supplied policy as it is and does not merge the default into it; with no policy the default decides. A lock setting a policy leaves unset falls to the provider's or the policy factory's default. A policy a call passes for itself cannot be seen here, so a caller that turns a lock or a rehydration on per call is outside this check.
    private static void RequireNoOutsideLocks(LibraryCacheDefinition definition, ICacheProvider provider)
    {
        var layered = Served(provider) as InMemoryRedisCacheProvider;
        if (layered is not null && (definition.Policy is { } own ? own.RehydrateEnabled == true : layered.RehydratesByDefault))
        {
            throw new InvalidOperationException($"The library cache '{definition.Name}' rehydrates entries, and a rehydration takes Redis locks named 'rehydrate:' outside the key namespace, which are not keys the move owns, so they would count as foreign keys on the destination. Turn RehydrateEnabled off for it.");
        }

        if (definition.Policy?.Lock?.DistributedLockEnabled ?? (layered?.LocksByDefault == true))
        {
            throw new InvalidOperationException($"The library cache '{definition.Name}' takes a distributed lock, whose lock keys are named outside the key namespace and are not keys the move owns, so they would count as foreign keys on the destination. Turn DistributedLockEnabled off for it.");
        }
    }
    private static bool StreamsRegistered(IServiceProvider root) =>
        root.GetService<IServiceProviderIsService>() is not { } services || services.IsService(typeof(RedisStreamsTopicProvider));

    private static ICacheProvider? Served(ICacheProvider provider) => provider is FlavorAliasProvider alias ? alias.Resolved() : provider;
    private static bool IsRedisBacked(ICacheProvider provider) => provider switch
    {
        RedisCacheProvider or InMemoryRedisCacheProvider => true,
        FlavorAliasProvider alias => alias.Resolved() is { } inner && inner is not FlavorAliasProvider && IsRedisBacked(inner),
        _ => false,
    };
}
