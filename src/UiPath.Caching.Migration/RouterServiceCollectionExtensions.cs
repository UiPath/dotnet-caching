using System.Globalization;
using System.Text;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Broadcast.Redis;
using UiPath.Caching.Config;
using UiPath.Caching.FeatureFlags;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Negotiation;
using UiPath.Caching.Telemetry;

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
        NamedDestination(root, builder.InstanceMove) ?? root.GetRequiredService<IRedisConnector>();

    /// <summary>The move's destination connector when it is not the application's own: one that names the application's connector is the router's own connection, as no destination is.</summary>
    internal static IRedisConnector? NamedDestination(IServiceProvider root, InstanceMoveSpec? move) =>
        move?.Destination is { } destination && !ReferenceEquals(destination, root.GetService<IRedisConnector>()) ? destination : null;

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

    /// <summary>Why the stack's maintainer on a named destination cannot start with these options, or null: the streams a move holds are named by the default stream key strategy, so a custom one, global or set for a topic, would leave streams the maintainer scans unheld.</summary>
    internal static string? CustomStreamKeyStrategyRefusal(RedisStreamsTopicOptions streamOptions, PerTopicOptionsRegistry<RedisStreamsTopicOptions>? topics = null) =>
        streamOptions.RedisStreamKeyStrategy is null && topics?.AnyOverride(streamOptions.Clone, options => options.RedisStreamKeyStrategy is not null) != true
            ? null
            : "The router's stack runs a stream maintainer on the named destination, and the streams its move holds are the ones the default stream key strategy names: a custom RedisStreamKeyStrategy would leave streams the maintainer scans unheld, so it is refused.";

    /// <summary>Accepts only the streams of the stack's own topics, named as the router names them: each routed cache's topic, and the topic of each version the stack registers for a cache. A stream under the same namespace that belongs to another application, or that a nested namespace puts there, is not the stack's to trim or delete, whatever its name looks like.</summary>
    internal static Func<string, bool> OwnStreams(IEnumerable<string> routed, IEnumerable<(string Name, string Version)> versions, CacheOptions options)
    {
        var keys = new PrefixStrategy(RedisKeyspaces.Streams, options);
        var own = new HashSet<string>(routed.Select(name => keys.GetRedisKey(RouterTopics.Of(name)).ToString()), StringComparer.Ordinal);
        own.UnionWith(versions.Select(pair => keys.GetRedisKey(RouterTopics.Of(RouterTopics.EventName(pair.Name, pair.Version))).ToString()));
        return own.Contains;
    }
    // The caches that use a stream: a hash or a set cache has no topic, so a stream of its name is another writer's, whatever the registration says.
    internal static IEnumerable<string> StreamCacheNames(RouterBuilder builder) =>
        builder.Routed.Keys.Where(name => !builder.HashNames.Contains(name) && !builder.SetNames.Contains(name));

    // The caches that read the bare topic of their name: one with a version subscribes to its version topics only.
    internal static IEnumerable<string> UnversionedStreamCaches(RouterBuilder builder) =>
        StreamCacheNames(builder).Where(name => builder.Routed[name].Version is null);

    // The versions the stack registers for its caches that use a stream, current and previous: the only version topics it knows to be its own.
    internal static IEnumerable<(string Name, string Version)> StreamCacheVersions(RouterBuilder builder) =>
        StreamCacheNames(builder).SelectMany(name => new[] { builder.Routed[name].Version, builder.Routed[name].PreviousVersion }.OfType<string>().Select(version => (name, version)));

    /// <summary>The pattern the maintainer will scan, resolved as the maintainer resolves it, when it reaches beyond the stream namespace of the moved groups; null when it stays inside.</summary>
    internal static string? StreamPatternOutsideNamespace(RedisStreamsTopicOptions streamOptions, CacheOptions cache, string connectorPrefix, InstanceStreams streams, IEnumerable<string> groups)
    {
        var (resolved, derived) = RedisStreamHealthMaintainer.StreamsSearchPattern(streamOptions, cache);
        var pattern = derived ? resolved : InstanceMoveHost.Unprefixed(resolved, connectorPrefix);

        // Containment is the hard line; whether the pattern covers each group's streams stays with the move's own gate.
        return groups.SelectMany(streams.KeysOf).Any() && !(streams.Prefix.Length > 0 && pattern.StartsWith(MasterScanner.EscapeGlob(streams.Prefix), StringComparison.Ordinal)) ? resolved : null;
    }

    /// <summary>The keys of the maintainer the router's stack runs on a named destination: its lock is keyed by the stack's namespace, and its quarantine hashes follow the stack's key strategy.</summary>
    internal static MaintainerKeys? StackMaintainerKeys(IServiceProvider root, InstanceStreams streams)
    {
        // Read from the stack's options, without building its hosted services: the same condition the stack registers the maintainer under.
        var facts = root.GetRequiredKeyedService<StackMaintainerFacts>(StackName);
        if (!facts.Registered)
        {
            return null;
        }

        var written = facts.SearchPattern;
        return MaintainerKeysOf(root.GetRequiredKeyedService<IOptions<RedisCacheOptions>>(StackName).Value, root.GetRequiredKeyedService<IOptions<CacheOptions>>(StackName).Value, scopeToNamespace: true, (connectionPrefix, stream) => stream.StartsWith(streams.Prefix, StringComparison.Ordinal) && (facts.Owns?.Invoke(stream) ?? true) && (string.IsNullOrWhiteSpace(written) || GlobPatterns.Matches(written, connectionPrefix + stream)));
    }

    /// <summary>The keys of the application's own maintainer, from the application's options; null when it registers none.</summary>
    internal static MaintainerKeys? ApplicationMaintainerKeys(IServiceProvider root) =>
        ApplicationMaintainerRegistered(root) && root.GetService<IOptions<RedisCacheOptions>>()?.Value is { } redis && root.GetService<IOptions<CacheOptions>>()?.Value is { } cache ? MaintainerKeysOf(redis, cache, scopeToNamespace: false, ApplicationStreamScope(root, cache)) : null;

    /// <summary>The keys of the maintainer that actually sweeps the source, or null when none is known: the application's own, when a named destination leaves the application's connector as the source. A maintainer the move declares through <see cref="InstanceMoveSpec.SourceMaintainerSearchPattern"/> has keys the router cannot know, so it exempts none.</summary>
    internal static MaintainerKeys? SourceMaintainerKeys(IServiceProvider root, InstanceMoveSpec? move)
    {
        if (move is null)
        {
            return null;
        }

        if (NamedDestination(root, move) is not null && ReferenceEquals(move.Source, root.GetService<IRedisConnector>()))
        {
            return ApplicationMaintainerKeys(root);
        }

        // A maintainer the move only declares by its scan pattern runs with the namespace and key strategy of the source's application, which the router cannot see: its lock and quarantine names are not known, so nothing is exempt, as before the maintainers had a class of their own.
        return null;
    }

    internal static MaintainerKeys MaintainerKeysOf(RedisCacheOptions redis, CacheOptions cache, bool scopeToNamespace, Func<string, string, bool>? inScope = null)
    {
        var hash = RedisStreamHealthMaintainer.QuarantineStrategyFor(redis, cache, scopeToNamespace);
        var marker = LibraryKeyNames.QuarantineMarker(cache.Separator);
        return new MaintainerKeys(RedisStreamHealthMaintainer.LockKeyFor(redis, cache, scopeToNamespace).ToString(), stream => hash.GetRedisKey(new CacheKey(KeyEscaping.EscapeBraces(marker + stream) + "$", CacheKeyCasing.Sensitive)).ToString(), inScope) { RequiresOwnerMarker = scopeToNamespace };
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
        RouterReadFrom(root, move),
        app,
        root.GetRequiredKeyedService<ITopicFactory>(StackName).Get(),
        root.GetRequiredKeyedService<ITopicFactory>(SourceStackName).Get(),
        root.GetService<ILoggerFactory>()?.CreateLogger(StackName) ?? NullLogger.Instance)
    {
        // A named destination applies its own prefix, which the host reads from the connector when none is configured.
        DestinationPrefix = NamedDestination(root, move) is null ? root.GetService<IOptions<RedisCacheOptions>>()?.Value.KeyPrefix ?? string.Empty : string.Empty,
        DestinationStreamPattern = root.GetRequiredKeyedService<StackServices>(StackName).MaintainerSearchPattern,

        // With a named destination the application's caches stay on the source, so the router stack's own providers decide.
        DestinationClearsOnGap = NamedDestination(root, move) is null ? ClearsOnGap(root) : root.GetRequiredKeyedService<StackServices>(StackName).ClearsOnGap ?? false,
    };

    /// <summary>What the router's own connector reads from: the primary for a named destination, whose settings the application's options do not describe; otherwise the application's setting.</summary>
    internal static RedisReadFrom RouterReadFrom(IServiceProvider root, InstanceMoveSpec move) =>
        NamedDestination(root, move) is null ? root.GetService<IOptions<RedisCacheOptions>>()?.Value.ReadFrom ?? RedisReadFrom.Master : RedisReadFrom.Master;

    /// <summary>The key prefix of the router's own connector: the application's configured one, or for a named destination the one its connector applies.</summary>
    internal static async ValueTask<string> RouterKeyPrefixAsync(IServiceProvider root, RouterBuilder builder, CancellationToken cancellationToken)
    {
        if (NamedDestination(root, builder.InstanceMove) is not { } destination)
        {
            return root.GetService<IOptions<RedisCacheOptions>>()?.Value.KeyPrefix ?? string.Empty;
        }

        await destination.ConnectAsync(cancellationToken).ConfigureAwait(false);
        var logger = root.GetService<ILoggerFactory>()?.CreateLogger(StackName) ?? NullLogger.Instance;

        // The move host holds the prefix to the bytes the database puts on the wire; a prefix that cannot be read fails the start here too, never an empty one.
        return await MoveViews.VerifiedPrefixAsync(destination, string.Empty, "destination", logger, cancellationToken).ConfigureAwait(false);
    }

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

    /// <summary>Whether a subscription gap on a named destination clears what the router's caches keep: their local state clears on every sign of missed events. A Pub/Sub topic reports its own subscription gap from the connector's events, whatever the monitor setting; for any other transport it is whether the connection monitor reports one.</summary>
    internal static bool DestinationClearsOnGap(IServiceProvider stack) =>
        stack.GetService<IServiceProviderIsService>()?.IsService(typeof(RedisPubSubTopicProvider)) == true
        || (stack.GetService<IOptions<RedisPubSubTopicOptions>>()?.Value.ConnectionMonitorEnabled ?? (stack.GetService<IOptions<CacheOptions>>()?.Value ?? new CacheOptions()).ConnectionMonitorEnabled);

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static IServiceCollection AddCachingRouterCore(IServiceCollection services, IConfiguration configuration, Action<RouterBuilder> configure, string sectionName)
    {
        var builder = new RouterBuilder();
        configure(builder);
        RequireComplete(builder);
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
        var section = configuration.GetSection(sectionName);
        var streams = builder.InstanceMove is { } instanceMove ? InstanceStreamsOf(instanceMove, builder, section) : null;
        RegisterLibraryStack(services, configuration, sectionName, builder, processId, gate, streams);
        if (streams is not null)
        {
            HoldApplicationStreams(services, builder, streams);
        }

        services.AddSingleton(new ApplicationMaintainerEvidence(() => services.Any(descriptor => descriptor.ServiceType == typeof(IHostedService) && descriptor.ImplementationType == typeof(RedisStreamHealthMaintainer))));
        services.AddSingleton<IRouter>(root => CreateRouter(root, builder, processId, gate, section, streams));
        if (builder.KeyMove is { Groups.Count: > 0 } keyMove)
        {
            services.AddSingleton<IKeyMoveOperations>(root => new KeyMoveOperations((Router)root.GetRequiredService<IRouter>(), keyMove));
        }

        services.AddHostedService<RouterHostedService>();
        return services;
    }

    private static void RequireComplete(RouterBuilder builder)
    {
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
    }

    // The application's stream maintainer, the one on the router's own connection, leaves the streams of a moving group alone; the stacks on a shared connection run none.
    // With a named destination its connection may serve neither side, and then holding its streams would only stop its cleanup: it holds only while its connection is one the move uses.
    private static void HoldApplicationStreams(IServiceCollection services, RouterBuilder builder, InstanceStreams streams) =>
        services.AddOptions<RedisStreamsTopicOptions>().PostConfigure<IServiceProvider>((options, root) =>
        {
            if (NamedDestination(root, builder.InstanceMove) is null)
            {
                options.GroupHold = streams.Hold;
                return;
            }

            var match = ApplicationServerMatch(root, builder.InstanceMove!);
            options.GroupHold = new ApplicationStreamHold(streams.Hold, () => match.Serves, match.RefreshAsync);
        });

    // The one condition a maintainer is registered under, for the application's and for the stack's: the stream provider is on, its maintainer is not turned off, a provider is registered for it to look after, and the topic factory selects it: a stack that publishes over Pub/Sub writes no stream, so a maintainer there would only look after streams of other writers.
    private static bool MaintainerRegistered(IServiceProvider services) =>
        services.GetService<IOptions<RedisStreamsTopicOptions>>()?.Value is { Enabled: true, MaintainerEnabled: true }
        && MaintainerHasProvider(services)
        && services.GetService<ITopicFactory>()?.Get() is null or RedisStreamsTopicProvider;

    // The application's maintainer is the hosted service its collection registers, whatever the final options say: they may be configured after the registration, in either direction.
    private static bool ApplicationMaintainerRegistered(IServiceProvider services) =>
        services.GetService<ApplicationMaintainerEvidence>() is { } evidence ? evidence.Registered && MaintainerHasProvider(services) : MaintainerRegistered(services);

    private static bool MaintainerHasProvider(IServiceProvider services) =>
        services.GetService<IOptions<CacheOptions>>()?.Value is not { BroadcastEnabled: false }
        && services.GetService<IServiceProviderIsService>()?.IsService(typeof(RedisStreamsTopicProvider)) != false;

    // A quarantine hash is the maintainer's own only for a stream the maintainer scans: the application's pattern, as its stream key strategy renders it. A written pattern is read against the physical keys, so the stream is matched with its side's connection prefix.
    private static Func<string, string, bool> ApplicationStreamScope(IServiceProvider root, CacheOptions cache)
    {
        var streamOptions = root.GetRequiredService<IOptions<RedisStreamsTopicOptions>>().Value;
        var (pattern, derived) = RedisStreamHealthMaintainer.StreamsSearchPattern(streamOptions, cache);
        return derived ? (_, stream) => GlobPatterns.Matches(pattern, stream) : (connectionPrefix, stream) => GlobPatterns.Matches(pattern, connectionPrefix + stream);
    }

    // The maintainer that runs on the destination: the application's own, or with a named destination the stack's.
    private static MaintainerKeys? DestinationMaintainerKeys(IServiceProvider root, RouterBuilder builder, InstanceStreams streams)
    {
        if (NamedDestination(root, builder.InstanceMove) is null)
        {
            return ApplicationMaintainerKeys(root);
        }

        return StackMaintainerKeys(root, streams);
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

    private static void RegisterLibraryStack(IServiceCollection services, IConfiguration configuration, string sectionName, RouterBuilder builder, string processId, CutoverFormatGate? gate, InstanceStreams? streams)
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
                    if (NamedDestination(root, builder.InstanceMove) is { } destination)
                    {
                        // After the forwarded application connector, so the stack resolves the destination.
                        stack.AddSingleton(destination);
                        stack.AddSingleton(new NamedDestinationMarker(destination));

                        // The maintainer follows the application's switch.
                        if (root.GetService<IOptions<RedisStreamsTopicOptions>>()?.Value is { } application)
                        {
                            stack.PostConfigure<RedisStreamsTopicOptions>(options => options.MaintainerEnabled &= application.MaintainerEnabled);
                        }
                    }

                    // After the stack's own `?stack=` post-configure, so the process id lands in the host part of the identity.
                    stack.PostConfigure<CacheOptions>(options => options.SourceUri = WithProcess(options.SourceUri ?? CacheOptions.MachineUri, processId));
                })
            .Expose<ICacheEventFactory>()
            .Expose<IOptions<CacheOptions>>()
            .Expose<IOptions<RedisCacheOptions>>()
            .Expose<ISerializerProxy<byte[]>>()
            .Expose(stack => MaintainerFacts(stack, builder, streams))
            .Expose(stack => new StackServices([.. stack.GetServices<IHostedService>(), .. DestinationMaintainer(stack, builder, streams)])
            {
                MaintainerSearchPattern = stack.GetService<IOptions<RedisStreamsTopicOptions>>()?.Value.MaintainerSearchPattern,
                StreamMaxLength = stack.GetService<IOptions<RedisStreamsTopicOptions>>()?.Value.MaxLength,
                ClearsOnGap = stack.GetService<NamedDestinationMarker>() is null ? null : DestinationClearsOnGap(stack),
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

    // What the router needs of the stack's maintainer before it starts: whether one is registered and, only then, which streams it owns and which of its checks to run first. A router with no maintainer needs none of it, and no namespace.
    private static StackMaintainerFacts MaintainerFacts(IServiceProvider stack, RouterBuilder builder, InstanceStreams? streams)
    {
        var registered = stack.GetService<NamedDestinationMarker>() is not null && MaintainerRegistered(stack);
        var owns = registered && stack.GetService<IOptions<CacheOptions>>()?.Value is { } cache ? OwnStreams(UnversionedStreamCaches(builder), StreamCacheVersions(builder), cache) : null;
        return new StackMaintainerFacts(registered, stack.GetService<IOptions<RedisStreamsTopicOptions>>()?.Value.MaintainerSearchPattern, owns, ValidateMaintainer(stack, builder, streams));
    }

    // The checks the destination maintainer makes when it is built, which the router runs first: a start they refuse must not have armed any hold on the source's streams.
    private static Func<CancellationToken, Task>? ValidateMaintainer(IServiceProvider stack, RouterBuilder builder, InstanceStreams? streams) =>
        stack.GetService<NamedDestinationMarker>() is { } marker && streams is not null && MaintainerRegistered(stack)
            ? cancellationToken => RequireOwnStreamPatternAsync(stack, builder, streams, marker.Destination, stack.GetRequiredService<ILogger<RedisStreamHealthMaintainer>>(), cancellationToken)
            : null;
    // A named destination is a connection the application's maintainer does not look after, so the stack runs one for its own streams, holding what the move holds.
    private static IEnumerable<IHostedService> DestinationMaintainer(IServiceProvider stack, RouterBuilder builder, InstanceStreams? streams)
    {
        if (stack.GetService<NamedDestinationMarker>() is not { } marker || streams is null || !MaintainerRegistered(stack))
        {
            yield break;
        }

        // A maintainer cannot start again once stopped, and the library starts again after a failed start or a stop, so each start takes a new one.
        yield return new RestartableHostedService(async cancellationToken =>
        {
            var connector = marker.Destination;
            var logger = stack.GetRequiredService<ILogger<RedisStreamHealthMaintainer>>();
            await RequireOwnStreamPatternAsync(stack, builder, streams, connector, logger, cancellationToken).ConfigureAwait(false);
            return new RedisStreamHealthMaintainer(
                connector,
                stack.GetRequiredService<ICachingTelemetryProvider>(),
                stack.GetRequiredService<IOptions<RedisStreamsTopicOptions>>(),
                stack.GetRequiredService<IOptions<RedisCacheOptions>>(),
                stack.GetRequiredService<IOptions<CacheOptions>>(),
                logger,
                stack.GetRequiredService<TimeProvider>())
            {
                GroupHold = streams.Hold,
                ScopeLockToNamespace = true,
                OwnsStream = OwnStreams(UnversionedStreamCaches(builder), StreamCacheVersions(builder), stack.GetRequiredService<IOptions<CacheOptions>>().Value),
                MayWriteKey = key => streams.Claims?.Invoke(key) != true,
            };
        });
    }

    // The stream keys of the stack's own topics, before any connection prefix: each routed cache's topic, and the start every topic of its versions shares.
    private static (HashSet<string> Exact, List<string> Versions) OwnStreamKeys(IEnumerable<string> bare, IEnumerable<string> routed, CacheOptions options)
    {
        var keys = new PrefixStrategy(RedisKeyspaces.Streams, options);
        var exact = new HashSet<string>(StringComparer.Ordinal);
        var versions = new List<string>();
        exact.UnionWith(bare.Select(name => keys.GetRedisKey(RouterTopics.Of(name)).ToString()));
        foreach (var name in routed)
        {
            versions.Add(keys.GetRedisKey(RouterTopics.VersionsOf(name)).ToString());
        }

        return (exact, versions);
    }

    // The maintainer of the stack writes a lock and a quarantine hash per stream, and deletes or expires them: a cache whose key format claims one of them would lose its data to it, so the stack does not start.
    private static async Task RequireMaintainerKeysUnclaimedAsync(IServiceProvider root, RouterBuilder builder, LibraryMove move, CancellationToken cancellationToken)
    {
        if (NamedDestination(root, builder.InstanceMove) is not { } destination)
        {
            return;
        }

        RequireMoveKeysUnclaimed(root, builder, move);

        // With a maintainer to protect: the key map of a moving cache is refused a key in the maintainer's keyspace, and a set no move touches, which the router never maps, must not be able to reach it. Both are settled here, once, and no call checks anything.
        if (root.GetRequiredKeyedService<StackMaintainerFacts>(StackName).Registered)
        {
            var reserved = RedisStreamHealthMaintainer.ReservedKeyPrefix(root.GetRequiredKeyedService<IOptions<CacheOptions>>(StackName).Value);
            var destinationPrefix = await RouterKeyPrefixAsync(root, builder, cancellationToken).ConfigureAwait(false);
            builder.ReserveKeys(reserved);
            var time = root.GetService<TimeProvider>() ?? TimeProvider.System;
            var logger = root.GetService<ILoggerFactory>()?.CreateLogger(StackName) ?? NullLogger.Instance;
            await SetKeyspaceCheck.RequireApartAsync(builder.NonMovingSets(), destination, destinationPrefix, reserved, time, ServerMatch.ReadIdentityAsync, logger, cancellationToken).ConfigureAwait(false);
            await RequireNoSecondMaintainerAsync(root, builder, destination, destinationPrefix, time, logger, cancellationToken).ConfigureAwait(false);
        }
    }

    // The application's own maintainer sweeps the streams its scan pattern matches on its connection. A destination connector that reaches the same database, with the same prefix, would let the stack's maintainer sweep the router's streams too, under a lock of its own and with the router's retention: the start refuses it, unless the servers are proved apart or the two scopes share no stream.
    private static async Task RequireNoSecondMaintainerAsync(IServiceProvider root, RouterBuilder builder, IRedisConnector destination, string destinationPrefix, TimeProvider time, ILogger logger, CancellationToken cancellationToken)
    {
        if (ApplicationMaintainerKeys(root)?.InScope is not { } applicationScope)
        {
            return;
        }

        var (exact, versions) = OwnStreamKeys(UnversionedStreamCaches(builder), StreamCacheNames(builder), root.GetRequiredKeyedService<IOptions<CacheOptions>>(StackName).Value);
        var application = root.GetRequiredService<IRedisConnector>();
        string? applicationPrefix;
        try
        {
            await application.ConnectAsync(cancellationToken).ConfigureAwait(false);
            applicationPrefix = await MoveViews.VerifiedPrefixAsync(application, string.Empty, "application", logger, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
        {
            // An application prefix that cannot be read may be the destination's.
            applicationPrefix = null;
        }

        var streams = exact.Concat(versions.Select(prefix => prefix + "v")).ToArray();
        if (!streams.Any(stream => applicationScope(applicationPrefix ?? destinationPrefix, stream))
            || (applicationPrefix is not null && !string.Equals(applicationPrefix, destinationPrefix, StringComparison.Ordinal))
            || !await ServerMatch.SharesBoundedAsync(application, destination, time, ServerMatch.ReadIdentityAsync, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        throw new InvalidOperationException("The destination connector reaches the same database as the application's connector, with the same key prefix, and the application's stream maintainer scans the streams of the router's stack there too: a second maintainer would trim them under another lock. Point Destination at a Redis server or database of its own, or pass the application's connector object, or give the stack another key namespace.");
    }

    private static void RequireMoveKeysUnclaimed(IServiceProvider root, RouterBuilder builder, LibraryMove move)
    {
        if (builder.InstanceMove is not { } spec || move.Held is not { } streams || move.Node is not { HasGroups: true } node)
        {
            return;
        }

        // Version topics appear at run time, so the maintainer asks this before it writes any key of its own.
        var setClaims = InstanceKeyRegistration.SetClaims(node.Setup.Caches, spec.Groups);
        streams.Claims = key => InstanceKeyRegistration.ClaimedByCache(node.Setup.KeySpace, spec.Groups, key, RedisType.String) || InstanceKeyRegistration.ClaimedByCache(node.Setup.KeySpace, spec.Groups, key, RedisType.Hash) || setClaims(key);
        if (StackMaintainerKeys(root, streams) is not { } keys)
        {
            return;
        }

        var (exact, versions) = OwnStreamKeys(UnversionedStreamCaches(builder), StreamCacheNames(builder), root.GetRequiredKeyedService<IOptions<CacheOptions>>(StackName).Value);
        var probes = new List<string> { keys.LockKey };
        probes.AddRange(exact.Select(keys.QuarantineKeyOf));
        probes.AddRange(versions.Select(prefix => keys.QuarantineKeyOf(prefix + "v")));
        var claimed = probes.FirstOrDefault(key => streams.Claims(key));
        if (claimed is not null)
        {
            throw new InvalidOperationException($"A registered cache's key format claims the key '{claimed}', which the stack's stream maintainer on the named destination writes, expires or deletes. Change the key format so no cache key falls under '<namespace>:caching:meta:', or disable the maintainer.");
        }
    }

    // The scan pattern, written or derived from the namespace, is taken as a glob, and a destination shared with other applications holds their streams too: the maintainer starts only if the pattern stays in the router's stream namespace, as the move's own gate asks.
    private static async Task RequireOwnStreamPatternAsync(IServiceProvider stack, RouterBuilder builder, InstanceStreams streams, IRedisConnector connector, ILogger logger, CancellationToken cancellationToken)
    {
        var streamOptions = stack.GetRequiredService<IOptions<RedisStreamsTopicOptions>>().Value;
        var cache = stack.GetRequiredService<IOptions<CacheOptions>>().Value;
        RedisStreamHealthMaintainer.RequireValidOptions(streamOptions, stack.GetRequiredService<IOptions<RedisCacheOptions>>().Value, cache, scopeToNamespace: true);
        if (CustomStreamKeyStrategyRefusal(streamOptions, stack.GetService<PerTopicOptionsRegistry<RedisStreamsTopicOptions>>()) is { } refusal)
        {
            throw new InvalidOperationException(refusal);
        }

        await connector.ConnectAsync(cancellationToken).ConfigureAwait(false);
        var prefix = await MoveViews.VerifiedPrefixAsync(connector, string.Empty, "destination", logger, cancellationToken).ConfigureAwait(false);
        if (StreamPatternOutsideNamespace(streamOptions, cache, prefix, streams, builder.InstanceMove?.Groups ?? []) is { } pattern)
        {
            throw new InvalidOperationException($"The stream maintainer's scan pattern '{pattern}' reaches outside the router's stream namespace on the destination, so it could trim or delete the streams of another application. Leave MaintainerSearchPattern unset or name only the router's own streams, and keep SCAN glob characters out of the key namespace.");
        }
    }
    // Whether the application's connection reaches a server the move reads or writes, by the servers' own identity: the same Redis can be named by another DNS name or address. A connection that cannot say yet, or at all, is taken to, so a hold is never dropped on a guess.
    private static ServerMatch ApplicationServerMatch(IServiceProvider root, InstanceMoveSpec move) => new(
        async cancellationToken =>
        {
            // Each connection is acquired under the probe's token before its database is read, which would otherwise block on a connection that is not up.
            var applicationConnector = root.GetRequiredService<IRedisConnector>();
            await applicationConnector.ConnectAsync(cancellationToken).AsTask().WaitAsync(cancellationToken).ConfigureAwait(false);
            await move.Source.ConnectAsync(cancellationToken).AsTask().WaitAsync(cancellationToken).ConfigureAwait(false);
            if (move.Destination is { } named)
            {
                await named.ConnectAsync(cancellationToken).AsTask().WaitAsync(cancellationToken).ConfigureAwait(false);
            }

            var application = applicationConnector.Database;
            IReadOnlyList<(IConnectionMultiplexer, int)> sides = [(move.Source.Database.Multiplexer, move.Source.Database.Database), .. move.Destination is { } destination ? new[] { (destination.Database.Multiplexer, destination.Database.Database) } : []];
            return await ServerMatch.SharesKeyspaceAsync((application.Multiplexer, application.Database), sides, ServerMatch.ReadIdentityAsync, cancellationToken).ConfigureAwait(false);
        },
        root.GetService<TimeProvider>() ?? TimeProvider.System,
        ServerMatch.DefaultApartFor,
        ServerMatch.DefaultRetryEvery,
        ServerMatch.DefaultProbeBound);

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

    // Deterministic configuration errors: they fail the host here, once, and never leave a move cache on the source path.
    private static void ValidateRouterSettings(IServiceProvider root, RouterBuilder builder, IConfigurationSection section)
    {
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
    }

    private static Router CreateRouter(IServiceProvider root, RouterBuilder builder, string processId, CutoverFormatGate? gate, IConfigurationSection section, InstanceStreams? streams)
    {
        ValidateRouterSettings(root, builder, section);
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
            if (streams is not null && keyMove is not null)
            {
                streams.ReadsOf = keyMove.Monitor.StateReads;
            }

            var gates = GatesOf(root, builder, section, setup, streams);

            // Everything that builds, starts or reaches the library is behind the factory: a throw or a hang there leaves the router on the source.
            var instanceStreams = streams is null ? null : InstanceStreamPartsOf(root, builder, section, streams);
            core.UseLibrary(token =>
            {
                return StartLibraryAsync(root, builder, new LibraryMove(keyMove, listening, gates, instanceStreams, streams), setup, core, timings, token);
            });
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
    private static InstanceHostGates? GatesOf(IServiceProvider root, RouterBuilder builder, IConfigurationSection section, AdvertisementSetup? setup, InstanceStreams? streams) =>
        builder.InstanceMove is not null && setup?.SourceStore is { } source && streams is not null
            ? new InstanceHostGates(new RouterAdvertSource(source), source.Key.ToString(), InstanceMoveGateConfiguration.Read(section), InstanceMoveGateConfiguration.DestinationPubSubOptIn(section), streams)
            {
                RouterRecords = RouterRecordsOf(builder.InstanceMove.Groups, setup.Scope),
                DestinationOnlyRecords = RouterRecordsOf(GroupsOutsideMove(builder), setup.Scope),
                SourceMaintainer = SourceMaintainerKeys(root, builder.InstanceMove),
                DestinationMaintainer = DestinationMaintainerKeys(root, builder, streams),
            }
            : null;

    private static void ValidateInstanceMove(IServiceProvider root, InstanceMoveSpec move)
    {
        move.Validate(RedisReadFrom.Master, RouterReadFrom(root, move), keyMoveConfigured: false);
        if (NamedDestination(root, move) is null && ReferenceEquals(move.Source, root.GetService<IRedisConnector>()))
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

    private static List<MoverHost> MoverHosts(IServiceProvider root, KeyMoveSetup setup, KeyMoveNode node, IKeyMovePlane plane, MoveTargets movers, TimeProvider? moverClock, MoverOptions? moverOptions, string prefix)
    {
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

    private static DryRunService DryRunServiceOf(IServiceProvider root, KeyMoveSetup setup, KeyMoveNode node, IKeyMovePlane plane, MoveTargets movers, MoverOptions? moverOptions, string prefix)
    {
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
        var noRecords = setup.NoMoveRecords;
        return setup with { BeforeAck = (group, acting) => (previous?.Invoke(group, acting) ?? true) && Acknowledge(group, acting), NoMoveRecords = (group, reads) => { noRecords?.Invoke(group, reads); streams.Release(group, reads); } };

        bool Acknowledge(string group, ActedState acting) =>
            streams.Acknowledge(group, acting) && (!listening.TryGetValue(group, out var own) || own.BeforeAck(acting));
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

    private static async Task<StartedMove> StartKeyMoveAsync(IServiceProvider root, RouterBuilder builder, LibraryMove move, KeyMoveNode keyMove, AdvertisementSetup? setup, IRedisConnector connector, string prefix, KeyMoveOptions? timings, List<IHostedService> started, CancellationToken cancellationToken)
    {
        var instances = await OpenInstanceMoveAsync(root, builder, keyMove, move, connector, started, cancellationToken).ConfigureAwait(false);
        var moveSetup = keyMove.Setup;
        var moverOptions = timings?.ApplyTo(builder.MoverOptions) ?? builder.MoverOptions;

        // An instance group moves its keys through the instance client, so it gets no in-place plane, mover or dry run.
        var inPlace = instances is null ? InPlaceMoveOf(root, builder, keyMove, moverOptions, prefix) : null;

        // Without adverts the node still acknowledges and polls, and leads nothing.
        var hosted = new KeyMoveHostedService(keyMove, connector, prefix, setup is null ? null : new RouterAdvertSource(setup.Store), setup?.Scope);
        await hosted.StartAsync(cancellationToken).ConfigureAwait(false);
        started.Add(hosted);

        if (inPlace is not null)
        {
            // After the node, so the router stops the movers first.
            var mover = new MoverHostedService(MoverHosts(root, moveSetup, keyMove, inPlace.Plane, inPlace.Movers, builder.MoverClock, moverOptions, prefix));
            await mover.StartAsync(cancellationToken).ConfigureAwait(false);
            started.Add(mover);
        }

        await ReadSourcelessGroupsAsync(builder, keyMove, cancellationToken).ConfigureAwait(false);
        return new StartedMove(inPlace?.Plane, inPlace?.Movers, inPlace?.DryRuns, instances);
    }

    private static InPlaceMove InPlaceMoveOf(IServiceProvider root, RouterBuilder builder, KeyMoveNode keyMove, MoverOptions? moverOptions, string prefix)
    {
        var moveSetup = keyMove.Setup;
        var plane = new NodePlane(keyMove, root.GetRequiredService<TimeProvider>(), moveSetup.Alert);
        var movers = new MoveTargets { Schedule = builder.MoverSchedule };
        var dryRuns = DryRunServiceOf(root, moveSetup, keyMove, plane, movers, moverOptions, prefix);
        keyMove.StartDryRun = dryRuns.RunBeforeStartAsync;
        return new InPlaceMove(plane, movers, dryRuns);
    }

    // The application's own connection was checked at registration; a named destination is checked once it is connected.
    private static async Task CheckDestinationAsync(IServiceProvider root, RouterBuilder builder, CancellationToken cancellationToken)
    {
        if (NamedDestination(root, builder.InstanceMove) is not { } destination)
        {
            return;
        }

        await destination.ConnectAsync(cancellationToken).ConfigureAwait(false);
        if (builder.SettleBound is null)
        {
            LibrarySettleBound.ThrowIfLiveBeyondHorizon(destination.Database.Multiplexer.Configuration);
        }
    }

    // Only a versioned cache with a key format sweeps other versions on Clear, so only then is the prefix resolved. The prefix the router verified stands in if the sweep's own probe fails, so a prefixed connector never sweeps unprefixed keys.
    private static async Task<VersionKeySweep?> VersionSweepAsync(RouterBuilder builder, IRedisConnector connector, string prefix, TimeProvider clock, CancellationToken cancellationToken)
    {
        if (!builder.Routed.Values.Any(r => r.Version is not null && r.Format is not null))
        {
            return null;
        }

        return await VersionKeySweep.CreateAsync(connector, prefix, clock, cancellationToken).ConfigureAwait(false);
    }

    private static async Task<LibraryParts> StartLibraryAsync(IServiceProvider root, RouterBuilder builder, LibraryMove move, AdvertisementSetup? setup, RouterCore core, KeyMoveOptions? timings, CancellationToken cancellationToken)
    {
        var keyMove = move.Node;
        var started = new List<IHostedService>();
        try
        {
            var connector = RouterConnector(root, builder);

            await CheckDestinationAsync(root, builder, cancellationToken).ConfigureAwait(false);
            await RequireMaintainerKeysUnclaimedAsync(root, builder, move, cancellationToken).ConfigureAwait(false);
            if (root.GetRequiredKeyedService<StackMaintainerFacts>(StackName).Validate is { } validateMaintainer)
            {
                await validateMaintainer(cancellationToken).ConfigureAwait(false);
            }

            // Every start waits for a fresh state before it lets a moved group's streams go, whatever an earlier attempt released. Armed only once the destination is connected and checked, so a start that fails before then holds nothing; one that fails later lets go again.
            move.Held?.Rearm();

            foreach (var service in root.GetRequiredKeyedService<StackServices>(StackName).HostedServices)
            {
                await service.StartAsync(cancellationToken).ConfigureAwait(false);
                started.Add(service);
            }

            var prefix = await RouterKeyPrefixAsync(root, builder, cancellationToken).ConfigureAwait(false);
            var moved = keyMove is { HasGroups: true }
                ? await StartKeyMoveAsync(root, builder, move, keyMove, setup, connector, prefix, timings, started, cancellationToken).ConfigureAwait(false)
                : null;

            var sweep = await VersionSweepAsync(builder, connector, prefix, core.Clock, cancellationToken).ConfigureAwait(false);
            var parts = CollectLibraryParts(root, builder, connector, started, moved?.Plane, moved?.Movers, moved?.DryRuns, core, sweep, timings);
            parts = parts with { DisarmHolds = move.Held is { } held ? held.Disarm : null };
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

            // The node is stopped first, so no acknowledgement can arm a hold after this; one that still arrives is refused.
            move.Held?.Disarm();
            throw;
        }
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "Caching router library options: {Options}")]
    private static partial void LogLibraryOptions(ILogger logger, string options);

    [LoggerMessage(Level = LogLevel.Warning, Message = "A cutover setting is registered without UseSourceConnection, so the router's node entry is written over the application's Redis connection only. If that connection is lost for longer than the node's liveness window, the entry goes stale and other nodes stop counting this node. For a router that has a source client, pass UseSourceConnection(() => sourceDatabase).")]
    private static partial void LogCutoverWithoutSourceConnection(ILogger logger);

    /// <summary>The key move node the library starts with, and the listening of each instance move group.</summary>
    private sealed record LibraryMove(KeyMoveNode? Node, Dictionary<string, InstanceListening>? Listening, InstanceHostGates? Gates, InstanceStreamParts? Streams = null, InstanceStreams? Held = null);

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
