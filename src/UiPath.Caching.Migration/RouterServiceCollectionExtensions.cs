using System.Globalization;
using System.Text;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Broadcast.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.FeatureFlags;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Negotiation;

namespace UiPath.Caching.Migration;

public static partial class RouterServiceCollectionExtensions
{
    internal const string StackName = "UiPath.Caching.Migration";
    internal const string SourceStackName = "UiPath.Caching.Migration.Source";
    private const string KeyMoveSection = "KeyMove";
    private const string MoverSection = "Mover";
    private const string PauseSection = "Pause";
    private const string FormatNegotiationSection = "Redis:FormatNegotiation";

    private const string ReplayLimitSetting = "Redis:DisconnectedWriteReplayLimit";
    private const string StreamMaxLengthSetting = "Broadcast:RedisStreams:MaxLength";

    // The router's streams carry key names, and a node behind the trimmed window only clears its local tier, so they keep far fewer entries than the library default.
    private const long DefaultStreamMaxLength = 2_048;
    private static readonly CompositeFormat StepIntervalNotBelowReuse = CompositeFormat.Parse("{0}:StepInterval ({1}) must be below the inventory reuse window ({2}), or every step finds its inventory stale and scans again.");

    /// <summary>Routes the registered caches between the application source and a Redis-only library stack on the application own connector. <c>AddCaching</c> with <c>AddRedisConnection</c> must be registered too.</summary>
    public static IServiceCollection AddCachingRouter(
        this IServiceCollection services,
        IConfiguration configuration,
        Action<RouterBuilder> configure,
        string sectionName = "Caching")
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentNullException.ThrowIfNull(configure);

        // The check runs before the JIT compiles a method that names an internal type of another package version.
        LibraryVersions.Verify();
        return AddCachingRouterCore(services, configuration, configure, sectionName);
    }

    /// <summary>The envelope in the stack's container, marked header-free so the stack reads it beside a registered format.</summary>
    internal static void AddEnvelope(IServiceCollection stack, ISerializerProxy<byte[]> envelope) => stack.AddSingleton(HeaderFreeEnvelope.Wrap(envelope));

    // A router with no write format setting uses the stack’s default.
    internal static Func<string, WriteLease> InPlacePolicy(RouterCore core) =>
        group => core.WriteFormats is { } formats && core.CutoverFor(group) is { } cutover ? formats.CurrentPolicy(cutover) : default;

    /// <summary>The router's own connector: an instance move's destination when it names one, otherwise the application's connector.</summary>
    internal static IRedisConnector RouterConnector(IServiceProvider root, RouterBuilder builder) =>
        builder.InstanceMove?.Destination ?? root.GetRequiredService<IRedisConnector>();

    internal static Func<TimeSpan> LibrarySettleWithin(IServiceProvider root, TimeSpan? explicitBound, IRedisConnector? connector = null)
    {
        if (explicitBound is { } bound)
        {
            return () => bound;
        }

        connector ??= root.GetRequiredService<IRedisConnector>();
        ThrowIfSettleBeyondHorizon(root);

        // A primary is listed only for a finished connection, so this never waits for one; once seen, the configuration is kept.
        return new LibrarySettleSnapshot(() => LibrarySettleBound.Pipeline, () => connector.GetPrimaries().FirstOrDefault()?.Multiplexer.Configuration).Current;
    }

    internal static void ThrowIfSettleBeyondHorizon(IServiceProvider root)
    {
        var connection = root.GetService<IOptions<RedisConnectionOptions>>()?.Value;
        LibrarySettleBound.ThrowIfBeyondHorizon(connection);
    }

    /// <summary>Both sides of a key move need a cache that can encode: the application's for the standard format and the router's own for the in-place one.</summary>
    internal static void ValidateCodecCaches(ICacheFactory application, ICacheFactory router)
    {
        _ = CodecCacheOf(application) ?? throw MissingStandardCodecCache();
        _ = CodecCacheOf(router) ?? throw MissingRouterCodecCache();
    }

    // The plain path fills a hash through the shared tier, so a hash cache with a local tier on top cannot serve it: the library start fails, and the router stays on the source.
    internal static (IMigrationHashCache? Store, IHashCache? Cache, ISharedHashTier? Tier) LibraryHashCacheOf(IServiceProvider root, IReadOnlySet<string> names)
    {
        var cache = root.GetRequiredKeyedService<ICacheFactory>(StackName).CreateHashCache(KnownCacheProviderNames.Redis);
        if (cache is IMigrationHashCache store && cache is ISharedHashTier tier)
        {
            return (store, cache, tier);
        }

        throw new InvalidOperationException($"The router's hash caches ({string.Join(", ", names.Order(StringComparer.Ordinal))}) need the library's Redis hash cache with no local tier, and the stack's hash cache is a {cache.GetType().Name}: enable the Redis cache provider for the router's stack and leave its local tier off.");
    }

    /// <summary>The key the stack's node list store uses: the same name, with braces escaped, through the stack's key strategy.</summary>
    internal static RedisKey NodeListKey(CacheOptions cacheOptions, RedisCacheOptions redisOptions)
    {
        var name = string.Join(cacheOptions.Separator, "Caching", "Nodes")
            .Replace("%", "%25", StringComparison.Ordinal)
            .Replace("{", "%7B", StringComparison.Ordinal)
            .Replace("}", "%7D", StringComparison.Ordinal);
        return (redisOptions.RedisKeyStrategyFactory ?? new DefaultRedisKeyStrategyFactory()).Create(cacheOptions, RedisKeyspaces.String).GetRedisKey(name);
    }

    /// <summary>The identity the router's adverts and bridge messages carry: the stack's source identity, from the router's section as the stack binds it.</summary>
    internal static string RouterIdentity(IConfigurationSection section, string processId)
    {
        var options = new CacheOptions();
        section.Bind(options);
        return StackIdentity(options.SourceUri ?? CacheOptions.MachineUri, processId).ToString().ToLowerInvariant();
    }

    /// <summary>The router stack's source identity: the named stack's <c>?stack=</c> form, then the process part.</summary>
    internal static Uri StackIdentity(Uri source, string processId) =>
        WithProcess(new Uri($"{source.AbsoluteUri.Split('?')[0]}?stack={Uri.EscapeDataString(StackName)}"), processId);

    internal static Uri WithProcess(Uri source, string processId)
    {
        var text = source.AbsoluteUri;
        var query = text.IndexOf('?', StringComparison.Ordinal);
        return query < 0 ? new Uri($"{text}-p{processId}") : new Uri($"{text[..query]}-p{processId}{text[query..]}");
    }

    /// <summary>The router's own connector and stack topics are the destination; the source stack's topics run on the move's connector.</summary>
    internal static InstanceHostOptions InstanceHostOptionsOf(IServiceProvider root, InstanceMoveSpec move, IRedisConnector connector, string app) => new(
        move,
        connector,
        root.GetService<IOptions<RedisCacheOptions>>()?.Value.ReadFrom ?? RedisReadFrom.Master,
        app,
        root.GetRequiredKeyedService<ITopicFactory>(StackName).Get(),
        root.GetRequiredKeyedService<ITopicFactory>(SourceStackName).Get(),
        root.GetService<ILoggerFactory>()?.CreateLogger(StackName) ?? NullLogger.Instance)
    {
        DestinationPrefix = root.GetService<IOptions<RedisCacheOptions>>()?.Value.KeyPrefix ?? string.Empty,
        DestinationStreamPattern = root.GetRequiredKeyedService<StackServices>(StackName).MaintainerSearchPattern,
        DestinationClearsOnGap = ClearsOnGap(root),
    };

    /// <summary>Removes this node's topic and consumer group on the router's connection and, with an instance move, on its source too.</summary>
    internal static Func<TopicKey, CancellationToken, Task> LibraryTopicRelease(IServiceProvider root, InstanceMoveSpec? move, IRedisConnector connector)
    {
        var destination = TopicRelease(root, StackName, connector);
        if (move is null)
        {
            return destination;
        }

        var source = TopicRelease(root, SourceStackName, move.Source);
        return (key, cancellationToken) => Task.WhenAll(destination(key, cancellationToken), source(key, cancellationToken));
    }

    /// <summary>The stack's Redis options: set here only, never bound from configuration, so the validator can check them without building the stack.</summary>
    internal static void ConfigureStackRedis(RedisCacheOptions options, int replayLimit = 0, bool groupsCanCutOver = false)
    {
        options.RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance;
        options.RemoveUnreadable = false;

        // Each registration opts into treating a cached null as a hit.
        options.CacheNullValues = true;

        // Frames, stamps and tombstones are decided per call from the group's policy, never for the whole stack.
        options.DisconnectedWriteReplayLimit = replayLimit;
        if (replayLimit > 0 && groupsCanCutOver)
        {
            options.LibraryFrames = LibraryFraming.Rule;
        }
    }

    internal static int ReadReplayLimit(IConfigurationSection router) => router.GetValue<int?>(ReplayLimitSetting) ?? 0;

    /// <summary>The topic is removed first, so its reader is gone before the group is, and cannot make it again.</summary>
    internal static async Task ReleaseTopicAsync(ITopicProvider topics, IRedisConnector connector, RedisKey stream, string group, TopicKey key, CancellationToken cancellationToken)
    {
        topics.Remove(key);
        try
        {
            await connector.ConnectAsync(cancellationToken).ConfigureAwait(false);
            await connector.Database.ExecuteAsync("XGROUP", "DESTROY", stream, group).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (RedisServerException)
        {
            // No such stream or group: nothing of ours is left.
        }
    }

    internal static StageDriverOptions ReadKeyMoveDriver(StageDriverOptions driver, IConfigurationSection router, TimeSpan? advertLifetime)
    {
        var section = router.GetSection(KeyMoveSection);
        var capacity = section.GetValue<long?>(nameof(StageDriverOptions.MemoryCapacityBytes));
        var stable = section.GetValue<TimeSpan?>(nameof(StageDriverOptions.NodeListStableWindow));
        if (capacity is <= 0)
        {
            throw new InvalidOperationException($"{section.Path}:MemoryCapacityBytes must be positive.");
        }

        if (stable is { } window && window <= TimeSpan.Zero)
        {
            throw new InvalidOperationException($"{section.Path}:NodeListStableWindow must be positive.");
        }

        if (driver.StepInterval >= StageDriverOptions.InventoryReuse)
        {
            throw new InvalidOperationException(string.Format(CultureInfo.InvariantCulture, StepIntervalNotBelowReuse, section.Path, driver.StepInterval, StageDriverOptions.InventoryReuse));
        }

        return driver with
        {
            AdvertFresh = advertLifetime ?? driver.AdvertFresh,
            NodeListStableWindow = stable ?? driver.NodeListStableWindow,
            MemoryCapacityBytes = capacity ?? driver.MemoryCapacityBytes,
        };
    }

    /// <summary>The server facts set under the router's <c>KeyMove</c> section over <paramref name="state"/>; an unset one keeps the value the setup holds.</summary>
    internal static KeyMoveStateOptions ReadKeyMoveState(KeyMoveStateOptions state, IConfigurationSection router)
    {
        var section = router.GetSection(KeyMoveSection);
        RegistrationValidator.ThrowIfInvalidKeyMove(section);
        RegistrationValidator.TryReadReplicas(section, out var replicas);
        RegistrationValidator.TryReadClockSkewBound(section, out var skew);
        return state with
        {
            ClockSkewBound = skew ?? state.ClockSkewBound,
            ExpectedReplicasPerMaster = replicas ?? state.ExpectedReplicasPerMaster,
            ExpectedReplicasFromSettings = replicas is not null || state.ExpectedReplicasFromSettings,
            EvictionPolicy = RegistrationValidator.ReadEvictionPolicy(section) ?? state.EvictionPolicy,
        };
    }

    internal static KeyMoveOptions ReadKeyMoveOptions(IConfigurationSection router)
    {
        var section = router.GetSection(KeyMoveSection);
        var tick = TimeSpan.FromTicks(1);

        return new KeyMoveOptions
        {
            AckStableWindow = ReadDuration(section, nameof(KeyMoveOptions.AckStableWindow), tick),
            CloseDelay = ReadDuration(section, nameof(KeyMoveOptions.CloseDelay), tick),
            CloseConfirm = ReadDuration(section, nameof(KeyMoveOptions.CloseConfirm), tick),
            MoverPassInterval = ReadMoverDuration(section, nameof(KeyMoveOptions.MoverPassInterval)),
            MoverPollInterval = ReadMoverDuration(section, nameof(KeyMoveOptions.MoverPollInterval)),
            PromotionTimeout = ReadDuration(section, nameof(KeyMoveOptions.PromotionTimeout), tick) ?? KeyMoveOptions.DefaultPromotionTimeout,
        };
    }

    // The old library is out only when no cache of the move's groups keeps a source; a set cache never has one.
    internal static bool UsesLibraryOnly(RouterBuilder builder) =>
        builder.Routed
            .Where(entry => builder.InstanceMoveGroups.Contains(entry.Value.Group))
            .All(entry => entry.Value.Sourceless || builder.SetNames.Contains(entry.Key));

    /// <summary>The cutover record names of the given groups, each with its Redis type, so a key of another type under such a name is not taken for a record.</summary>
    internal static Dictionary<string, RedisType> RouterRecordsOf(IEnumerable<string> groups, string? scope) =>
        groups.Distinct(StringComparer.Ordinal)
            .SelectMany(group => RedisCutoverStore.RecordTypes(scope, group))
            .ToDictionary(StringComparer.Ordinal);

    /// <summary>The router's groups outside the instance move. With a move their cutover records go through the library connection too, so only the destination's inventory meets them.</summary>
    internal static IEnumerable<string> GroupsOutsideMove(RouterBuilder builder) =>
        builder.ListGroups().Except(builder.InstanceMove?.Groups ?? [], StringComparer.Ordinal);

    internal static bool ClearsOnGap(IServiceProvider root)
    {
        var providers = root.GetServices<ICacheProvider>().ToList();
        var layered = providers.Exists(provider => provider is InMemoryRedisCacheProvider { Enabled: true } or FlavorAliasProvider { Name: KnownCacheProviderNames.InMemoryRedis, BaseEnabled: true });
        var memoryOnly = providers.Exists(provider => provider is InMemoryCacheProvider { Enabled: true } or FlavorAliasProvider { Name: KnownCacheProviderNames.InMemory, BaseEnabled: true });
        var cache = root.GetService<IOptions<CacheOptions>>()?.Value ?? new CacheOptions();
        return ServingOptions(root, providers).All(options => InstanceMoveHost.ClearsOnGap(layered, memoryOnly, options, cache));
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static IServiceCollection AddCachingRouterCore(IServiceCollection services, IConfiguration configuration, Action<RouterBuilder> configure, string sectionName)
    {
        var builder = new RouterBuilder();
        configure(builder);
        _ = builder.LibraryPredicate ?? throw new InvalidOperationException("The router needs UseLibraryWhen: the predicate that picks the path of a group.");
        if (builder.Registrations.Count == 0)
        {
            throw new InvalidOperationException("The router has no registered cache.");
        }

        if (builder.Bridge is not null && builder.Envelope is null)
        {
            throw new InvalidOperationException("UseChannelBridge needs UseEnvelope: the bridge carries the older client's invalidations, and without an envelope the in-place keys hold the library's own format.");
        }

        if (builder.WriteFormatPredicate is not null && builder.CutoverPredicate is null)
        {
            throw new InvalidOperationException("UseWriteFormatWhen needs UseCutoverWhen. A group writes MessagePack only after cutover and a recorded switch.");
        }

        if (builder.WriteFormatPredicate is not null && builder.ValueSerializers is null)
        {
            throw new InvalidOperationException("UseWriteFormatWhen needs UseValueSerializers: the router's stack must register the format its groups write.");
        }

        builder.BuildKeyMove();
        if (builder.KeyMove is { Groups.Count: > 0 })
        {
            // The mover scans the router's connection, the one the key move node runs on.
            services.TryAddSingleton<IScanUnits>(root => new MultiplexerScanUnits(() => RouterConnector(root, builder).Database.Multiplexer));
            services.AddMoverRate(configuration.GetSection(sectionName).GetSection(KeyMoveSection).GetSection(MoverSection));
        }

        if (builder.InstanceMove is not null)
        {
            InstanceMovePauseOptions.Register(services, configuration.GetSection(sectionName).GetSection(KeyMoveSection).GetSection(PauseSection));
        }

        var processId = builder.NodeIdentity ?? $"{Environment.ProcessId}-{Guid.NewGuid().ToString("N")[..8]}";
        var gate = builder.CutoverPredicate is null ? null : new CutoverFormatGate();
        RegisterLibraryStack(services, configuration, sectionName, builder, processId, gate);

        var section = configuration.GetSection(sectionName);
        var streams = builder.InstanceMove is { } instanceMove ? InstanceStreamsOf(instanceMove, builder, section) : null;
        if (streams is not null)
        {
            // The application's stream maintainer, the one on the router's own connection, leaves the streams of a moving group alone; the stacks on a shared connection run none.
            services.PostConfigure<RedisStreamsTopicOptions>(options => options.GroupHold = streams.Hold);
        }

        services.AddSingleton<IRouter>(root => CreateRouter(root, builder, processId, gate, section, streams));
        if (builder.KeyMove is { Groups.Count: > 0 } keyMove)
        {
            services.AddSingleton<IKeyMoveOperations>(root => new KeyMoveOperations((Router)root.GetRequiredService<IRouter>(), keyMove));
        }

        services.AddHostedService<RouterHostedService>();
        return services;
    }

    // The options of every layered instance that can serve: the plain one when the alias does not delegate, and each enabled flavor, whose section may override the base.
    private static List<InMemoryRedisCacheOptions> ServingOptions(IServiceProvider root, List<ICacheProvider> providers)
    {
        var options = new List<InMemoryRedisCacheOptions>();
        var alias = providers.OfType<FlavorAliasProvider>().FirstOrDefault(provider => provider.Name == KnownCacheProviderNames.InMemoryRedis);
        if (alias is not { DelegatesToFlavor: true })
        {
            options.Add(root.GetRequiredService<IOptions<InMemoryRedisCacheOptions>>().Value);
        }

        var monitor = root.GetRequiredService<IOptionsMonitor<InMemoryRedisCacheOptions>>();
        options.AddRange(BroadcastFlavors.InMemoryRedis
            .Where(flavor => providers.Exists(provider => provider.Enabled && string.Equals(provider.Name, flavor.Name, StringComparison.OrdinalIgnoreCase)))
            .Select(flavor => monitor.Get(flavor.Name)));
        return options;
    }

    // The topic and consumer group of a stack's node: the group is the stack's source identity.
    private static Func<TopicKey, CancellationToken, Task> TopicRelease(IServiceProvider root, string stackName, IRedisConnector connector)
    {
        var options = root.GetRequiredKeyedService<IOptions<CacheOptions>>(stackName).Value;
        var topics = root.GetRequiredKeyedService<ITopicFactory>(stackName).Get();
        var streams = new PrefixStrategy(RedisKeyspaces.Streams, options);
        var group = (options.SourceUri ?? CacheOptions.MachineUri).ToString().ToLowerInvariant();
        return (key, cancellationToken) => ReleaseTopicAsync(topics, connector, streams.GetRedisKey(key), group, key, cancellationToken);
    }

    private static TimeSpan? ReadMoverDuration(IConfigurationSection section, string name)
    {
        var duration = ReadDuration(section, name, TimeSpan.FromMilliseconds(1));
        if (duration > TimeSpan.FromMilliseconds(uint.MaxValue - 1))
        {
            throw new InvalidOperationException($"{section.Path}:{name} must be at most 4294967294 milliseconds.");
        }

        return duration;
    }

    private static TimeSpan? ReadDuration(IConfigurationSection section, string name, TimeSpan minimum)
    {
        var value = section.GetValue<TimeSpan?>(name);
        if (value < minimum)
        {
            throw new InvalidOperationException($"{section.Path}:{name} must be at least {minimum:c}.");
        }

        return value;
    }

    private static long? ReadStreamMaxLength(IConfigurationSection router)
    {
        var value = router.GetValue<long?>(StreamMaxLengthSetting);
        if (value < 1)
        {
            throw new InvalidOperationException($"{router.Path}:{StreamMaxLengthSetting} must be at least 1.");
        }

        return value;
    }

    private static void RegisterLibraryStack(IServiceCollection services, IConfiguration configuration, string sectionName, RouterBuilder builder, string processId, CutoverFormatGate? gate)
    {
        var registered = services.Count;
        services
            .AddNamedCachingOnPrimaryConnection(
                StackName,
                configuration,
                chain => ConfigureLibraryChain(chain, configuration, sectionName, builder),
                sectionName,
                (stack, root) =>
                {
                    ConfigureLibraryServices(stack, builder, gate);
                    stack.PostConfigure<CacheOptions>(options => UseApplicationNamespace(options, root));
                    if (builder.InstanceMove?.Destination is { } destination)
                    {
                        // After the forwarded application connector, so the stack resolves the destination.
                        stack.AddSingleton(destination);
                    }

                    // After the stack's own `?stack=` post-configure, so the process id lands in the host part of the identity.
                    stack.PostConfigure<CacheOptions>(options => options.SourceUri = WithProcess(options.SourceUri ?? CacheOptions.MachineUri, processId));
                })
            .Expose<ICacheEventFactory>()
            .Expose<IOptions<CacheOptions>>()
            .Expose<IOptions<RedisCacheOptions>>()
            .Expose<ISerializerProxy<byte[]>>()
            .Expose(stack => new StackServices([.. stack.GetServices<IHostedService>()])
            {
                MaintainerSearchPattern = stack.GetService<IOptions<RedisStreamsTopicOptions>>()?.Value.MaintainerSearchPattern,
                StreamMaxLength = stack.GetService<IOptions<RedisStreamsTopicOptions>>()?.Value.MaxLength,
            });

        if (builder.InstanceMove is { } move)
        {
            // The topics of an instance move's source, on its connector, under the node identity of the router's stack, so a node is one consumer on each instance.
            services
                .AddNamedCachingOnPrimaryConnection(
                    SourceStackName,
                    configuration,
                    chain => ConfigureLibraryChain(chain, configuration, sectionName, builder),
                    sectionName,
                    (stack, root) =>
                    {
                        ConfigureLibraryServices(stack, builder, gate);
                        stack.PostConfigure<CacheOptions>(options => UseApplicationNamespace(options, root));
                        stack.AddSingleton(move.Source);
                        stack.PostConfigure<CacheOptions>(options => options.SourceUri = StackIdentity(options.SourceUri ?? CacheOptions.MachineUri, processId));
                    })
                .Expose<IOptions<CacheOptions>>()
                .Expose(stack => new StackServices([.. stack.GetServices<IHostedService>()])
                {
                    StreamMaxLength = stack.GetService<IOptions<RedisStreamsTopicOptions>>()?.Value.MaxLength,
                });
        }

        RemoveStackHostedServices(services, registered);
    }

    // The router's section names the namespace; without one the application's own does, as for the router entry, so the stack's streams have a prefix.
    private static void UseApplicationNamespace(CacheOptions options, IServiceProvider root)
    {
        if (string.IsNullOrWhiteSpace(options.KeyNamespace) && root.GetService<IOptions<CacheOptions>>()?.Value.KeyNamespace is { } application)
        {
            options.KeyNamespace = application;
        }
    }

    private static void ConfigureLibraryChain(ICachingBuilder chain, IConfiguration configuration, string sectionName, RouterBuilder builder)
    {
        chain.AddRedis(options =>
        {
            ConfigureStackRedis(options, ReadReplayLimit(configuration.GetSection(sectionName)), builder.WriteFormatPredicate is not null);

            // With a write format setting, the stack's negotiation takes the timings the cutover was validated against, so the hold the cutover checks is the hold the stack applies; a router without one keeps the stack's own defaults.
            if (builder.WriteFormatPredicate is not null)
            {
                configuration.GetSection(sectionName).GetSection(FormatNegotiationSection).Bind(options.FormatNegotiation);
            }
        });
        builder.ValueSerializers?.Invoke(chain);
        chain.AddBroadcast();

        // After the stack's own binding of its streams section, so the builder, then the configured value, then the router's default decide the length.
        // With direct peer topics the stack also writes the streams the direct caches read, so the router's default would trim theirs; the stack's own value stays.
        // A length the builder sets replaces the configured one, so that one is not read, nor refused.
        var configuredLength = builder.StreamMaxLength is null ? ReadStreamMaxLength(configuration.GetSection(sectionName)) : null;
        chain.Services.PostConfigure<RedisStreamsTopicOptions>(options => options.MaxLength = builder.StreamMaxLength ?? configuredLength ?? (builder.DirectPeerTopics ? options.MaxLength : DefaultStreamMaxLength));
        chain.Services.TryAddSingleton<IEventFormatterProxy<ICacheEvent>, CacheEventFormatter>();
        chain.Services.TryAddSingleton<ICacheEventFactory, CacheEventFactory>();
    }

    private static void ConfigureLibraryServices(IServiceCollection stack, RouterBuilder builder, CutoverFormatGate? gate)
    {
        if (builder.Envelope is { } envelope)
        {
            AddEnvelope(stack, envelope);
        }

        if (gate is not null)
        {
            stack.AddSingleton<IFormatWriteGate>(gate);
        }
    }

    private static void RemoveStackHostedServices(IServiceCollection services, int registered)
    {
        // The router builds and starts its stack itself, behind its guarded start; a hosted service of the host would build it first and fail the host.
        for (var index = services.Count - 1; index >= registered; index--)
        {
            if (services[index].ServiceType == typeof(IHostedService))
            {
                services.RemoveAt(index);
            }
        }
    }

    private static Router CreateRouter(IServiceProvider root, RouterBuilder builder, string processId, CutoverFormatGate? gate, IConfigurationSection section, InstanceStreams? streams)
    {
        // A deterministic configuration error: it fails the host here, once, and never leaves a move cache on the source path.
        if (builder.KeyMove is { Caches.Count: > 0 })
        {
            ValidateCodecCaches(root.GetRequiredService<ICacheFactory>(), root.GetRequiredKeyedService<ICacheFactory>(StackName));
        }

        if (builder.InstanceMove is { } move)
        {
            ValidateInstanceMove(root, move);
            InstanceMoveGateConfiguration.Read(section);
        }

        // The stack reads it again when it starts, where a refusal would only be retried; read here, a stream length below 1 fails the host once.
        if (builder.StreamMaxLength is null)
        {
            _ = ReadStreamMaxLength(section);
        }

        var logger = root.GetService<ILoggerFactory>()?.CreateLogger("UiPath.Caching.Migration") ?? NullLogger.Instance;
        var clock = root.GetRequiredService<TimeProvider>();
        var core = new RouterCore(clock, new PolledGroups<bool>(builder.ListGroups(), builder.LibraryPredicate!, builder.LibraryPollInterval, clock), logger)
        {
            BypassFlag = builder.BypassFlag is { } flag ? new PolledFlag(flag, builder.BypassPollInterval, clock) : null,
            SourceTimeoutResolver = builder.SourceTimeout is { } explicitTimeout ? () => (explicitTimeout, SourceClientTimeout.FromBuilder) : () => SourceClientTimeout.Resolve(builder.SourceDatabase, logger),
            CleanupBound = builder.CleanupBound,
            SourceDatabase = builder.SourceDatabase is { } source ? _ => ValueTask.FromResult(source()) : SourceDatabaseAsync,
        };
        async ValueTask<StackExchange.Redis.IDatabase> SourceDatabaseAsync(CancellationToken token)
        {
            var connector = RouterConnector(root, builder);
            await connector.ConnectAsync(token).ConfigureAwait(false);
            return connector.Database;
        }

        try
        {
            builder.ResolveSets(root);
            ValidateLibraryOptions(root, builder, section, logger);
            var setup = AdvertisementSetup.TryCreate(root, builder, processId, section, logger);
            var timings = builder.KeyMove is { Groups.Count: > 0 } ? ReadKeyMoveOptions(section) : null;
            var listening = builder.InstanceMove?.Groups.ToDictionary(group => group, _ => new InstanceListening(), StringComparer.Ordinal);
            var keyMove = builder.KeyMove is { } phaseSetup
                ? CreateKeyMoveNode(root, builder, WithListening(phaseSetup, listening, streams), section, setup?.LivenessWindow, timings, core.Clock)
                : null;
            core.KeyMoveVersions = keyMove?.Versions;

            var gates = GatesOf(builder, section, setup, streams);

            // Everything that builds, starts or reaches the library is behind the factory: a throw or a hang there leaves the router on the source.
            var instanceStreams = streams is null ? null : InstanceStreamPartsOf(root, builder, section, streams);
            core.UseLibrary(token => StartLibraryAsync(root, builder, new LibraryMove(keyMove, listening, gates, instanceStreams), setup, core, timings, token));
            if (builder.Bridge is { } bridge)
            {
                core.Bridge = new BridgeHost(bridge, RouterIdentity(section, processId), core, logger) { MaxPending = builder.BridgeMaxPending };
            }

            ConfigureCutover(builder, core, gate, setup, section, keyMove, clock, logger);

            var advertiser = setup is null ? null : CreateAdvertiser(setup, core, keyMove, InstanceEvidenceOf(builder, core, keyMove), logger);
            if (advertiser is not null && core.Cutovers is { } attached)
            {
                attached.OwnField = advertiser.Field;
                attached.Fresh = advertiser.Fresh;
            }

            var router = new Router(core, builder.Registrations, builder.Excluded) { Advertiser = advertiser, Envelope = builder.Envelope, KeyMove = keyMove, InstanceListening = listening, InstanceStreams = streams, InstanceGates = gates, Connector = builder.InstanceMove?.Destination };

            RouterBanner.Log(logger, builder, processId, core);
            router.Start();
            return router;
        }
        catch
        {
            core.CancelBackground();
            core.DisposeResources();
            throw;
        }
    }

    // The checks that need no connection; the tagged source prefix is read at library start.
    // The settings were read once when the router was built, so a bad one already failed the host.
    private static InstanceHostGates? GatesOf(RouterBuilder builder, IConfigurationSection section, AdvertisementSetup? setup, InstanceStreams? streams) =>
        builder.InstanceMove is not null && setup?.SourceStore is { } source && streams is not null
            ? new InstanceHostGates(new RouterAdvertSource(source), source.Key.ToString(), InstanceMoveGateConfiguration.Read(section), InstanceMoveGateConfiguration.DestinationPubSubOptIn(section), streams)
            {
                RouterRecords = RouterRecordsOf(builder.InstanceMove.Groups, setup.Scope),
                DestinationOnlyRecords = RouterRecordsOf(GroupsOutsideMove(builder), setup.Scope),
            }
            : null;

    private static void ValidateInstanceMove(IServiceProvider root, InstanceMoveSpec move)
    {
        move.Validate(RedisReadFrom.Master, root.GetService<IOptions<RedisCacheOptions>>()?.Value.ReadFrom ?? RedisReadFrom.Master, keyMoveConfigured: false);
        if (move.Destination is null && ReferenceEquals(move.Source, root.GetService<IRedisConnector>()))
        {
            throw new InvalidOperationException("The source and destination of an instance move must use separate connectors.");
        }
    }

    private static void ValidateLibraryOptions(IServiceProvider root, RouterBuilder builder, IConfigurationSection section, ILogger logger)
    {
        // The one check that fails the host: a setting no library start could ever satisfy.
        if (builder.SettleBound is null)
        {
            ThrowIfSettleBeyondHorizon(root);
        }

        // The other check that fails the host: settings that would make the library write what the source cannot read.
        // Bound as the named stack binds them, without building it: a stack that cannot be built must not fail the host here.
        var stackCache = new CacheOptions();
        section.Bind(stackCache);
        var stackRedis = new RedisCacheOptions();
        ConfigureStackRedis(stackRedis, ReadReplayLimit(section), builder.WriteFormatPredicate is not null);
        RegistrationValidator.ThrowIfInvalid(stackCache, stackRedis);
        LogLibraryOptions(logger, RegistrationValidator.Describe(stackCache, stackRedis));
    }

    private static KeyMoveNode CreateKeyMoveNode(IServiceProvider root, RouterBuilder builder, KeyMoveSetup setup, IConfigurationSection section, TimeSpan? advertLifetime, KeyMoveOptions? timings, TimeProvider time)
    {
        var claimKey = setup.RouterClaimKey;
        if (setup.Claim is null && claimKey is null)
        {
            var app = root.GetService<IOptions<CacheOptions>>()?.Value.KeyNamespace;
            if (string.IsNullOrWhiteSpace(app))
            {
                throw new InvalidOperationException("UseKeyMove needs the application's KeyNamespace for its Redis claim.");
            }

            claimKey = new MoveKeyNames(string.Empty, setup.LibraryPrefix, false).Claim(app);
        }

        var driver = ReadKeyMoveDriver(setup.Driver, section, advertLifetime);
        var state = ReadKeyMoveState(setup.State, section);
        var pause = setup.Groups.Any(group => group.InstanceMove) ? InstanceMovePauseOptions.Reader(root.GetRequiredService<IOptionsMonitor<InstanceMovePauseOptions>>()) : setup.PauseSettings;
        return new KeyMoveNode(setup with { Driver = timings?.ApplyTo(driver) ?? driver, RouterClaimKey = claimKey, State = state, PauseSettings = pause, ScanPace = ScanPaceOf(root, builder, timings) }, time) { CountMoved = RouterTelemetry.CountMoverMoved };
    }

    // The node's scans wait the mover's least scan interval between pages, on the mover's clock.
    private static IntervalScanPace ScanPaceOf(IServiceProvider root, RouterBuilder builder, KeyMoveOptions? timings)
    {
        var options = timings?.ApplyTo(builder.MoverOptions) ?? builder.MoverOptions ?? new MoverOptions();
        return new IntervalScanPace(options.MinScanInterval, builder.MoverClock ?? root.GetRequiredService<TimeProvider>());
    }

    private static void ConfigureCutover(RouterBuilder builder, RouterCore core, CutoverFormatGate? gate, AdvertisementSetup? setup, IConfigurationSection section, KeyMoveNode? keyMove, TimeProvider clock, ILogger logger)
    {
        if (builder.CutoverPredicate is { } cutoverPredicate)
        {
            ValidateCutoverSetup(section, setup);
            if (builder.SourceDatabase is null && builder.InstanceMove is null && builder.HasSource)
            {
                LogCutoverWithoutSourceConnection(logger);
            }

            var moves = keyMove is { HasGroups: true } ? builder.KeyMove : null;
            var switchHold = keyMove is not null && moves is not null
                ? WriteFormatSelector.HoldFrom(keyMove.Monitor, moves.Groups.Select(g => g.Name).ToHashSet(StringComparer.Ordinal))
                : null;

            var cutoverWhen = new PolledGroups<bool>(builder.ListGroups(), cutoverPredicate, builder.CutoverPollInterval, clock);
            core.AddPolled(cutoverWhen);
            var writeFormatWhen = builder.WriteFormatPredicate is { } formatPredicate ? new PolledGroups<string?>(builder.ListGroups(), formatPredicate, builder.WriteFormatPollInterval, clock) : null;
            if (writeFormatWhen is not null)
            {
                core.AddPolled(writeFormatWhen);
            }

            // Before the caches, which take their group's cutover from it.
            var cutovers = new CutoverCoordinator(core, cutoverWhen, setup?.CutoverStore, setup?.Scope, setup?.RefreshInterval ?? TimeSpan.FromSeconds(15), setup?.MaxViewAge ?? TimeSpan.FromMinutes(2), logger)
            {
                WriteFormat = writeFormatWhen,
                SwitchHold = switchHold,
                StreamReaders = setup?.StreamReaders,
            };
            core.Cutovers = cutovers;
            if (writeFormatWhen is not null)
            {
                core.WriteFormats = new WriteFormatSelector(writeFormatWhen, cutovers, logger)
                {
                    MoveHold = switchHold,
                    Alert = moves?.Alert,
                };
            }
            gate!.Attach(cutovers);
        }
    }

    private static void ValidateCutoverSetup(IConfigurationSection section, AdvertisementSetup? setup)
    {
        var negotiation = new FormatNegotiationOptions();
        section.GetSection("Redis:FormatNegotiation").Bind(negotiation);
        if (negotiation.Mode == FormatNegotiationMode.Force)
        {
            throw new InvalidOperationException("UseCutoverWhen cannot be combined with Redis:FormatNegotiation:Mode Force. Force writes the format without asking the cutover gate. Use Auto.");
        }

        if (setup is null)
        {
            throw new InvalidOperationException("UseCutoverWhen needs the router's cutover store. See the warning about the failed node advertisement setup. The router cannot verify a group's cutover state without it.");
        }

        var needed = negotiation.LivenessWindow + (negotiation.AdvertiseInterval * 2);
        if (negotiation.UpgradeHold < needed)
        {
            throw new InvalidOperationException($"UseCutoverWhen needs Redis:FormatNegotiation:UpgradeHold of at least LivenessWindow + 2 x AdvertiseInterval ({needed}), so a node that joins while the switch is recorded is seen before a format is written; it is {negotiation.UpgradeHold}.");
        }

        if (setup.Scope is null)
        {
            throw new InvalidOperationException("UseCutoverWhen needs a KeyNamespace, in the router's section or the application's CacheOptions. Without it the cutover gate cannot tell this application's nodes from those of other applications that share the node hash, so it would never open.");
        }
    }
    private static RouterAdvertiser CreateAdvertiser(AdvertisementSetup setup, RouterCore core, KeyMoveNode? keyMove, InstanceEvidenceTokens? instance, ILogger logger)
    {
        var sources = new List<IAdvertisementTokens> { new BypassTokens(core), new ScopeTokens(setup.Scope), new ApplicationTokens(setup.ApplicationSource) };
        if (core.Cutovers is { } cutovers)
        {
            sources.Add(cutovers);
        }

        if (keyMove is { HasGroups: true })
        {
            sources.Add(new KeyMoveTokens(keyMove.Tokens, group =>
                core.WriteFormats is not { } formats || formats.FormatSettled(group)));
        }

        if (instance is not null)
        {
            sources.Add(instance);
        }

        return new RouterAdvertiser(setup.Store, setup.NodeId, setup.Build, sources, setup.RefreshInterval, setup.LivenessWindow, core.Clock, logger) { Mirror = setup.SourceStore };
    }

    private static InstanceEvidenceTokens? InstanceEvidenceOf(RouterBuilder builder, RouterCore core, KeyMoveNode? keyMove)
    {
        if (builder.InstanceMove is not { } move || keyMove is null)
        {
            return null;
        }

        return new InstanceEvidenceTokens(new InstanceMoveRegistrationEvidence(UsesLibraryOnly(builder), move.SlotIndependent), [.. move.Groups], keyMove.Monitor.RulesFor, core.ReceivesOnDestination);
    }

    private static List<MoverHost> MoverHosts(IServiceProvider root, KeyMoveSetup setup, KeyMoveNode node, IKeyMovePlane plane, MoveTargets movers, TimeProvider? moverClock, MoverOptions? moverOptions)
    {
        var prefix = root.GetService<IOptions<RedisCacheOptions>>()?.Value.KeyPrefix ?? string.Empty;
        var units = root.GetRequiredService<IScanUnits>();
        var rate = root.GetRequiredService<IMoveRate>();
        var time = root.GetRequiredService<TimeProvider>();
        return
        [
            .. setup.Groups.Select(g => new MoverHost(g.Name, plane, setup.KeySpace, movers.Of(g.Name), units, ct => node.ReadStateAsync(g.Name, ct), prefix, moverClock ?? time, rate, moverOptions)
            {
                PollClock = time,
                SweepWork = (state, ct) => node.SweepWorkAsync(g.Name, state, ct),
            }),
        ];
    }

    private static DryRunService DryRunServiceOf(IServiceProvider root, KeyMoveSetup setup, KeyMoveNode node, IKeyMovePlane plane, MoveTargets movers, MoverOptions? moverOptions)
    {
        var prefix = root.GetService<IOptions<RedisCacheOptions>>()?.Value.KeyPrefix ?? string.Empty;
        var units = root.GetRequiredService<IScanUnits>();
        var rate = root.GetRequiredService<IMoveRate>();
        var time = root.GetRequiredService<TimeProvider>();
        var rates = LastGoodOptions.Over(root.GetRequiredService<IOptionsMonitor<KeyMoveMoverOptions>>());
        var alerts = new ThrottledAlerts(setup.Alert, time, setup.State.PollInterval);
        return new DryRunService(
            setup,
            node,
            (group, side) => new DryRunner(group, plane, setup.KeySpace, movers.Of(group), units, prefix, rate, time, moverOptions, rates: rates.CurrentValue, side: side, alert: alerts.Raise),
            time);
    }

    private static LibraryParts CollectLibraryParts(IServiceProvider root, RouterBuilder builder, IRedisConnector connector, List<IHostedService> started, IKeyMovePlane? plane, MoveTargets? movers, DryRunService? dryRuns, RouterCore core, VersionKeySweep? sweep, KeyMoveOptions? timings)
    {
        var options = root.GetRequiredKeyedService<IOptions<CacheOptions>>(StackName).Value;
        var source = options.SourceUri ?? CacheOptions.MachineUri;
        var topics = root.GetRequiredKeyedService<ITopicFactory>(StackName).Get();
        var libraryCache = root.GetRequiredKeyedService<ICacheFactory>(StackName).CreateCache(KnownCacheProviderNames.Redis);
        var hash = builder.HashNames.Count > 0 ? LibraryHashCacheOf(root, builder.HashNames) : default;
        var binder = builder.KeyMove is { Caches.Count: > 0 } registered && (plane is not null || builder.InstanceMove is not null) ? KeyMoveBinderFor(root, libraryCache, registered, timings, builder.InPlaceKeepsSystemFields, InPlacePolicy(core)) : null;
        return new LibraryParts(
            libraryCache.AsMigrationCache(),
            connector,
            topics,
            root.GetRequiredKeyedService<ICacheEventFactory>(StackName),
            source,
            LibrarySettleWithin(root, builder.SettleBound, RouterConnector(root, builder)),
            started,
            LibraryTopicRelease(root, builder.InstanceMove, connector),
            plane,
            libraryCache,
            root.GetRequiredKeyedService<IOptions<RedisCacheOptions>>(StackName).Value.CacheNullValues,
            binder,
            movers,
            hash.Store,
            hash.Cache,
            hash.Tier,
            dryRuns,
            sweep,
            UsesSourceEnvelope: builder.Envelope is not null,
            DirectTopics: builder.DirectPeerTopics ? builder.DirectTopicKeys ?? new DefaultTopicKeyStrategy(options.Separator) : null);
    }

    // The in-place side is the router's own library cache, so the codec cannot differ from what the library path writes, with or without an envelope; the standard side is the application's Redis cache, with its serializers and effective format.
    // The hash codec caches are made the same way and are optional: a host that registers no hash cache in a key move group never asks for them, and binding a hash cache without them fails at startup.
    private static KeyMoveBinder KeyMoveBinderFor(IServiceProvider root, ICache routerCache, KeyMoveSetup setup, KeyMoveOptions? options, bool inPlaceKeepsSystemFields, Func<string, WriteLease> inPlacePolicy)
    {
        if (routerCache is not IByteCodecCache inPlace)
        {
            throw MissingRouterCodecCache();
        }

        // Only a group that holds hash caches asks for the hash codec caches.
        var hashes = setup.Caches.Any(c => c.Kind == KeyMoveKind.Hash);
        return new KeyMoveBinder(
            inPlace,
            StandardCodecCache(root) ?? throw MissingStandardCodecCache(),
            setup.Caches,
            options,
            classes: setup.Values as KeyMoveValueClasses,
            inPlaceHash: hashes ? HashCodecCacheOf(root.GetRequiredKeyedService<ICacheFactory>(StackName)) : null,
            standardHash: hashes ? HashCodecCacheOf(root.GetRequiredService<ICacheFactory>()) : null,
            inPlaceKeepsSystemFields: inPlaceKeepsSystemFields,
            inPlacePolicy: inPlacePolicy);
    }

    private static IByteHashCodecCache? HashCodecCacheOf(ICacheFactory factory) =>
        factory.CreateHashCache(KnownCacheProviderNames.Redis) as IByteHashCodecCache;

    // CreateCache falls back to the default cache, or a null cache, when there is no enabled Redis provider, so what comes back is checked by what it can do.
    private static IByteCodecCache? CodecCacheOf(ICacheFactory factory) =>
        factory.CreateCache(KnownCacheProviderNames.Redis) as IByteCodecCache;

    private static IByteCodecCache? StandardCodecCache(IServiceProvider root) => CodecCacheOf(root.GetRequiredService<ICacheFactory>());

    private static InvalidOperationException MissingStandardCodecCache() =>
        new("UseKeyMove needs the application's Redis cache for the standard format: add AddRedis to the application's caching and enable the Redis cache provider.");

    private static InvalidOperationException MissingRouterCodecCache() =>
        new("UseKeyMove needs the router's own Redis cache for the in-place format: enable the Redis cache provider in the router's caching section.");

    // The listening and the stream hold of an instance move group follow the identity the node acknowledges, after any acknowledgement hook the setup has.
    private static KeyMoveSetup WithListening(KeyMoveSetup setup, Dictionary<string, InstanceListening>? listening, InstanceStreams? streams)
    {
        if (listening is null || streams is null)
        {
            return setup;
        }

        var previous = setup.BeforeAck;
        return setup with { BeforeAck = (group, acting) => (previous?.Invoke(group, acting) ?? true) && Acknowledge(group, acting) };

        bool Acknowledge(string group, ActedState acting)
        {
            streams.Acknowledge(group, acting);
            return !listening.TryGetValue(group, out var own) || own.BeforeAck(acting);
        }
    }

    // Bound from the router's section as the stack binds it, so the stream keys are the stack's without building it here.
    private static InstanceStreams InstanceStreamsOf(InstanceMoveSpec move, RouterBuilder builder, IConfigurationSection section)
    {
        var options = new CacheOptions();
        section.Bind(options);
        return InstanceStreams.Of(move.Groups, builder.Routed, options);
    }

    /// <summary>Starts the source stack and opens the instance move host, which the router stops with the stack; null without an instance move.</summary>
    private static async Task<InstanceMoveHost?> OpenInstanceMoveAsync(IServiceProvider root, RouterBuilder builder, KeyMoveNode node, LibraryMove instance, IRedisConnector connector, List<IHostedService> started, CancellationToken cancellationToken)
    {
        if (builder.InstanceMove is not { } move || instance.Listening is not { } listening)
        {
            return null;
        }

        foreach (var service in root.GetRequiredKeyedService<StackServices>(SourceStackName).HostedServices)
        {
            await service.StartAsync(cancellationToken).ConfigureAwait(false);
            started.Add(service);
        }

        // The key move node already refused an application with no KeyNamespace.
        var app = root.GetService<IOptions<CacheOptions>>()?.Value.KeyNamespace ?? string.Empty;
        var options = InstanceHostOptionsOf(root, move, connector, app) with { Gates = instance.Gates };
        var host = await InstanceMoveHost.OpenAsync(options, node, listening, root.GetRequiredService<TimeProvider>(), cancellationToken).ConfigureAwait(false);
        started.Add(host);
        node.InstancePace = new MoveRatePace(root.GetRequiredService<IMoveRate>());
        node.InstanceParts = host.NodeParts with { Streams = instance.Streams };
        return host;
    }

    // The retire destroys the groups of nodes that left the stack's node list, read on the router's own connection with the stack's options, as the stack binds them.
    private static InstanceStreamParts InstanceStreamPartsOf(IServiceProvider root, RouterBuilder builder, IConfigurationSection section, InstanceStreams streams)
    {
        var cache = new CacheOptions();
        section.Bind(cache);
        var redis = new RedisCacheOptions();
        ConfigureStackRedis(redis);
        if (builder.WriteFormatPredicate is not null)
        {
            section.GetSection(FormatNegotiationSection).Bind(redis.FormatNegotiation);
        }

        var nodes = new NodeListStore(RouterConnector(root, builder), NodeListStore.KeyFor(cache, redis));
        var quarantine = new RedisStreamsTopicOptions().MaintainerQuarantineInterval;
        return new InstanceStreamParts(
            streams.KeysOf,
            async cancellationToken => (await DepartedOwners.ReadAsync(nodes, redis.FormatNegotiation, quarantine, cancellationToken).ConfigureAwait(false))?.DepartedNodes(),
            streams.Hold);
    }

    /// <summary>A cache with no source attaches only to a group that is Done and swept, so the node reads the stored state of such a group before the caches attach.</summary>
    private static async Task ReadSourcelessGroupsAsync(RouterBuilder builder, KeyMoveNode keyMove, CancellationToken cancellationToken)
    {
        var moved = keyMove.Setup.Groups.Select(group => group.Name).ToHashSet(StringComparer.Ordinal);
        foreach (var group in builder.SourcelessGroups.Where(moved.Contains))
        {
            await keyMove.Monitor.StepAsync(group, cancellationToken).ConfigureAwait(false);
        }
    }

    private static async Task<StartedMove> StartKeyMoveAsync(IServiceProvider root, RouterBuilder builder, LibraryMove move, KeyMoveNode keyMove, AdvertisementSetup? setup, IRedisConnector connector, KeyMoveOptions? timings, List<IHostedService> started, CancellationToken cancellationToken)
    {
        var instances = await OpenInstanceMoveAsync(root, builder, keyMove, move, connector, started, cancellationToken).ConfigureAwait(false);
        var moveSetup = keyMove.Setup;
        var moverOptions = timings?.ApplyTo(builder.MoverOptions) ?? builder.MoverOptions;

        // An instance group moves its keys through the instance client, so it gets no in-place plane, mover or dry run.
        var inPlace = instances is null ? InPlaceMoveOf(root, builder, keyMove, moverOptions) : null;

        // Without adverts the node still acknowledges and polls, and leads nothing.
        var prefix = root.GetService<IOptions<RedisCacheOptions>>()?.Value.KeyPrefix ?? string.Empty;
        var hosted = new KeyMoveHostedService(keyMove, connector, prefix, setup is null ? null : new RouterAdvertSource(setup.Store), setup?.Scope);
        await hosted.StartAsync(cancellationToken).ConfigureAwait(false);
        started.Add(hosted);

        if (inPlace is not null)
        {
            // After the node, so the router stops the movers first.
            var mover = new MoverHostedService(MoverHosts(root, moveSetup, keyMove, inPlace.Plane, inPlace.Movers, builder.MoverClock, moverOptions));
            await mover.StartAsync(cancellationToken).ConfigureAwait(false);
            started.Add(mover);
        }

        await ReadSourcelessGroupsAsync(builder, keyMove, cancellationToken).ConfigureAwait(false);
        return new StartedMove(inPlace?.Plane, inPlace?.Movers, inPlace?.DryRuns, instances);
    }

    private static InPlaceMove InPlaceMoveOf(IServiceProvider root, RouterBuilder builder, KeyMoveNode keyMove, MoverOptions? moverOptions)
    {
        var moveSetup = keyMove.Setup;
        var plane = new NodePlane(keyMove, root.GetRequiredService<TimeProvider>(), moveSetup.Alert);
        var movers = new MoveTargets { Schedule = builder.MoverSchedule };
        var dryRuns = DryRunServiceOf(root, moveSetup, keyMove, plane, movers, moverOptions);
        keyMove.StartDryRun = dryRuns.RunBeforeStartAsync;
        return new InPlaceMove(plane, movers, dryRuns);
    }

    private static async Task<LibraryParts> StartLibraryAsync(IServiceProvider root, RouterBuilder builder, LibraryMove move, AdvertisementSetup? setup, RouterCore core, KeyMoveOptions? timings, CancellationToken cancellationToken)
    {
        var keyMove = move.Node;
        var started = new List<IHostedService>();
        try
        {
            foreach (var service in root.GetRequiredKeyedService<StackServices>(StackName).HostedServices)
            {
                await service.StartAsync(cancellationToken).ConfigureAwait(false);
                started.Add(service);
            }

            var connector = RouterConnector(root, builder);
            var moved = keyMove is { HasGroups: true }
                ? await StartKeyMoveAsync(root, builder, move, keyMove, setup, connector, timings, started, cancellationToken).ConfigureAwait(false)
                : null;

            // Only a versioned cache with a key format sweeps other versions on Clear, so only then is the prefix resolved.
            var sweep = builder.Routed.Values.Any(r => r.Version is not null && r.Format is not null)
                ? await VersionKeySweep.CreateAsync(connector, root.GetService<IOptions<RedisCacheOptions>>()?.Value.KeyPrefix ?? string.Empty, core.Clock, cancellationToken).ConfigureAwait(false)
                : null;
            var parts = CollectLibraryParts(root, builder, connector, started, moved?.Plane, moved?.Movers, moved?.DryRuns, core, sweep, timings);
            return moved?.Instances is not { } instances ? parts : parts with { InstanceMoves = instances.For, InstanceTransports = instances.Transport };
        }
        catch
        {
            foreach (var service in Enumerable.Reverse(started))
            {
                try
                {
                    await BoundedStop.CompletesAsync(service.StopAsync(CancellationToken.None), builder.CleanupBound, core.Clock).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    // The start failure is the one worth reporting.
                    _ = ex;
                }
            }

            throw;
        }
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Caching router library options: {Options}")]
    private static partial void LogLibraryOptions(ILogger logger, string options);

    [LoggerMessage(Level = LogLevel.Warning, Message = "A cutover setting is registered without UseSourceConnection, so the router's node entry is written over the application's Redis connection only. If that connection is lost for longer than the node's liveness window, the entry goes stale and other nodes stop counting this node. For a router that has a source client, pass UseSourceConnection(() => sourceDatabase).")]
    private static partial void LogCutoverWithoutSourceConnection(ILogger logger);

    /// <summary>The key move node the library starts with, and the listening of each instance move group.</summary>
    private sealed record LibraryMove(KeyMoveNode? Node, Dictionary<string, InstanceListening>? Listening, InstanceHostGates? Gates, InstanceStreamParts? Streams = null);

    private sealed record StartedMove(IKeyMovePlane? Plane, MoveTargets? Movers, DryRunService? DryRuns, InstanceMoveHost? Instances);

    private sealed record InPlaceMove(IKeyMovePlane Plane, MoveTargets Movers, DryRunService DryRuns);

    /// <summary>Holds the frame rule apart, so the extension class initializer names no internal type of the library package.</summary>
    private static class LibraryFraming
    {
        /// <summary>How long a removal of a cut-over group's key leaves its stamped tombstone, and so the longest outage whose writes a replay may still send (less the command timeout).</summary>
        private static readonly TimeSpan ReplayGrace = TimeSpan.FromMinutes(10);

        /// <summary>Frames only the writes of a group that writes the library's own format: the others stay in the source's bytes.</summary>
        public static LibraryFrameRule Rule { get; } = new(static policy => policy?.Serializer?.Write is { } write && WriteFormats.WantsMessagePack(write), ReplayGrace);
    }
}
