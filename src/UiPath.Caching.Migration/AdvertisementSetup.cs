using System.Reflection;
using UiPath.Caching.Broadcast.Redis;

namespace UiPath.Caching.Migration;

/// <summary>The router's node entry and cutover state, built from its configuration section and never the library's container, so a failed library build cannot hold them.</summary>
internal sealed record AdvertisementSetup(
    RouterAdvertisementStore Store,
    ICutoverStore CutoverStore,
    string NodeId,
    string Build,
    string? Scope,
    TimeSpan RefreshInterval,
    TimeSpan LivenessWindow,
    TimeSpan MaxViewAge)
{
    /// <summary>The node hash on an instance move's source, which the advertiser also writes; null without an instance move.</summary>
    public RouterAdvertisementStore? SourceStore { get; init; }

    /// <summary>The application's own source identity as its library nodes form their node id and stream group, for the router entry's <c>as</c> token.</summary>
    public string? ApplicationSource { get; init; }

    /// <summary>The check for nodes that read the application's streams and advertise nothing; null when the cutover is not used, the application registers no Redis Streams transport or has it or broadcast off, it has no search pattern, no stream key strategy, no <c>KeyNamespace</c> and no topic with a stream key strategy of its own, or the check is switched off.</summary>
    public IStreamReaders? StreamReaders { get; init; }

    /// <summary>The build an entry names.</summary>
    internal static string BuildVersion => typeof(Router).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? string.Empty;

    /// <summary>Null, logged, when the options cannot be read: the router then runs without an entry, and its cutover has no store.</summary>
    public static AdvertisementSetup? TryCreate(IServiceProvider root, RouterBuilder builder, string processId, IConfigurationSection section, ILogger logger)
    {
        try
        {
            var cacheOptions = new CacheOptions();
            section.Bind(cacheOptions);
            var redisOptions = root.GetService<IOptions<RedisCacheOptions>>()?.Value;
            // The one timing source: the router's own section, which the stack does not bind for itself (its Redis options are set in code).
            var negotiation = new FormatNegotiationOptions();
            section.GetSection("Redis:FormatNegotiation").Bind(negotiation);
            if (negotiation.AdvertiseInterval <= TimeSpan.Zero || negotiation.LivenessWindow <= TimeSpan.Zero)
            {
                AdvertisementSetupLog.NoAdvertisementIntervals(logger);
                return null;
            }

            // With an instance move the source database lives on the move's source instance, and the node hash is the destination's, so the entry goes through the library's connection.
            Func<CancellationToken, ValueTask<IDatabase>> database = builder.SourceDatabase is { } source && builder.InstanceMove is null
                ? _ => ValueTask.FromResult(source())
                : async token =>
                {
                    var connector = RouterServiceCollectionExtensions.RouterConnector(root, builder);
                    await connector.ConnectAsync(token).ConfigureAwait(false);
                    return connector.Database;
                };
            // A source database adds no prefix of its own, so the keys carry it; the library's connection adds it itself.
            var prefix = builder.SourceDatabase is null || builder.InstanceMove is not null ? string.Empty : redisOptions?.KeyPrefix ?? string.Empty;

            // The node hash is the one the stack's library nodes write through the connector, so the router's entries and theirs are read together.
            var nodeList = NodeListOf(cacheOptions);
            var store = new RouterAdvertisementStore(database, prefix.Length == 0 ? nodeList : nodeList.Prepend(prefix));
            // The router's section names the scope; without one the application's own KeyNamespace does, so its entry is still attributed.
            var scope = ScopeTokens.For(cacheOptions.KeyNamespace) ?? ScopeTokens.For(root.GetService<IOptions<CacheOptions>>()?.Value.KeyNamespace);

            // The id the application's own nodes carry, which is not the router stack's identity: the application's source URI, else the router section's.
            var application = ApplicationTokens.For(root.GetService<IOptions<CacheOptions>>()?.Value.SourceUri ?? cacheOptions.SourceUri ?? CacheOptions.MachineUri);
            return new AdvertisementSetup(
                store,
                new RedisCutoverStore(store, prefix, scope),
                RouterServiceCollectionExtensions.RouterIdentity(section, processId),
                BuildVersion,
                scope,
                negotiation.AdvertiseInterval,
                negotiation.LivenessWindow,
                negotiation.MaxViewAge)
            {
                // The move's source connector adds its own prefix, so its node hash takes the name without this one.
                SourceStore = builder.InstanceMove is { } move ? new RouterAdvertisementStore(SourceDatabase(move.Source), nodeList) : null,
                ApplicationSource = application,
                StreamReaders = builder.CutoverPredicate is null ? null : StreamReadersOf(root, builder, section, database, negotiation, redisOptions?.KeyPrefix ?? string.Empty, logger),
            };
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            AdvertisementSetupLog.SetupFailed(logger, ex);
            return null;
        }
    }

    /// <summary>The name of the node hash with no connection prefix, from the router's section.</summary>
    internal static RedisKey NodeListOf(CacheOptions router) =>
        RouterServiceCollectionExtensions.NodeListKey(new CacheOptions { Separator = router.Separator }, new RedisCacheOptions { RedisKeyStrategyFactory = PassThroughKeyStrategyFactory.Instance });

    internal static Func<CancellationToken, ValueTask<IDatabase>> SourceDatabase(IRedisConnector source) => async token =>
    {
        await source.ConnectAsync(token).ConfigureAwait(false);
        return source.Database;
    };

    /// <summary>The application's streams are read through the connector they live on: the router's, or with a named destination the application's own, whose database and prefix are not the destination's.</summary>
    internal static StreamReaders? StreamReadersOf(IServiceProvider root, RouterBuilder builder, IConfigurationSection section, Func<CancellationToken, ValueTask<IDatabase>> routerDatabase, FormatNegotiationOptions negotiation, string configuredPrefix, ILogger logger)
    {
        if (RouterServiceCollectionExtensions.NamedDestination(root, builder.InstanceMove) is null)
        {
            return StreamReadersOf(root, section, routerDatabase, negotiation, configuredPrefix, logger, () => RouterServiceCollectionExtensions.RouterConnector(root, builder));
        }

        async ValueTask<IDatabase> Application(CancellationToken token)
        {
            var connector = root.GetRequiredService<IRedisConnector>();
            await connector.ConnectAsync(token).ConfigureAwait(false);
            return connector.Database;
        }

        return StreamReadersOf(root, section, Application, negotiation, configuredPrefix, logger);
    }

    /// <summary>Settings <c>Cutover:IgnoreStreamReaders</c> (true turns the check off) and <c>Cutover:IgnoredStreamReaders</c> (group names the check skips) are read from the router's section.</summary>
    internal static StreamReaders? StreamReadersOf(IServiceProvider root, IConfigurationSection section, Func<CancellationToken, ValueTask<IDatabase>> database, FormatNegotiationOptions negotiation, string configuredPrefix, ILogger logger, Func<IRedisConnector?>? connector = null)
    {
        var cutover = section.GetSection("Cutover");
        var ignore = false;
        if (cutover["IgnoreStreamReaders"] is { } attested && !bool.TryParse(attested, out ignore))
        {
            // A setting that cannot be read attests nothing: the check stays on, and the rest of the node entry is kept.
            AdvertisementSetupLog.InvalidIgnoreStreamReaders(logger, attested);
        }

        if (ignore)
        {
            AdvertisementSetupLog.StreamReadersIgnored(logger);
            return null;
        }

        // Without a Streams transport the application has no stream that a node of an older build reads.
        if (!UsesStreams(root))
        {
            AdvertisementSetupLog.NoStreamsTransport(logger);
            return null;
        }

        var streamOptions = root.GetService<IOptions<RedisStreamsTopicOptions>>()?.Value;
        var defaultKeys = DefaultStreamKeys(root, section);
        var strategy = streamOptions?.RedisStreamKeyStrategy ?? defaultKeys;
        var named = streamOptions?.MaintainerSearchPattern;
        var derived = string.IsNullOrWhiteSpace(named);

        // The maintainer's own default: the stream key strategy's key for "*", under the prefix the keys are stored with, and with the key's bytes, since a key that is not text is another key once it has been read as text. A strategy that no pattern names fails every listing.
        RedisValue pattern = derived ? NamePattern(strategy) : named;
        var unnamed = derived && strategy is not null && pattern.IsNull;
        var topics = TopicStreams(root, streamOptions, defaultKeys);
        if (pattern.IsNull && !unnamed && topics.Count == 0)
        {
            AdvertisementSetupLog.NoStreamPattern(logger);
            return null;
        }

        // The scan returns the keys as they are stored, and one that a given pattern matches may lie outside the connector's prefix, so they are scanned and read through a database that adds none.
        async ValueTask<IDatabase> Unprefixed(CancellationToken token) => StreamKeyScan.Unprefixed(await database(token).ConfigureAwait(false));

        var ignored = cutover.GetSection("IgnoredStreamReaders").Get<string[]>() ?? [];
        var clock = root.GetRequiredService<TimeProvider>();
        var scan = new StreamKeyScan(Unprefixed, pattern, new StoredKeyPrefix(connector ?? root.GetService<IRedisConnector>, configuredPrefix).GetAsync)
        {
            Derived = derived,
            Unnamed = unnamed,
            // A pattern derived from the application's KeyNamespace names its own streams only; one that is given, or a key strategy of its own, may name anyone's.
            OwnPattern = derived && streamOptions?.RedisStreamKeyStrategy is null,
            TopicKeys = topics,
        };
        var groups = new CutoverStreamGroups(Unprefixed, new UndeliveredWait(clock, negotiation.LivenessWindow), negotiation.LivenessWindow);
        return new StreamReaders(scan.ScanAsync, groups, negotiation, clock, negotiation.AdvertiseInterval, ignored, logger);
    }

    private static byte[]? NamePattern(IRedisStreamKeyStrategy? strategy) =>
        strategy is null ? null : StreamKeyScan.NamePattern(strategy.GetRedisKey(StreamKeyScan.AnyName), strategy.GetRedisKey(StreamKeyScan.OtherName));

    // The default stream key strategy, which stream options that name none fall back to: under the application's KeyNamespace, and under the router section's when the application's container names none, as for the scope. Null with neither; a strategy the options name needs no KeyNamespace.
    private static PrefixStrategy? DefaultStreamKeys(IServiceProvider root, IConfigurationSection section)
    {
        var options = root.GetService<IOptions<CacheOptions>>()?.Value;
        if (string.IsNullOrWhiteSpace(options?.KeyNamespace))
        {
            options = new CacheOptions();
            section.Bind(options);
        }

        return string.IsNullOrWhiteSpace(options.KeyNamespace) ? null : new PrefixStrategy(RedisKeyspaces.Streams, options);
    }

    // The stream of each topic whose options name a key strategy other than the application-wide one: the pattern is derived from that one, so it does not name them. Every topic with options of its own is resolved as the provider resolves it. A topic that goes back to the default strategy has a stream only under a KeyNamespace, and that stream is the application's own; one a strategy of the topic names may be anyone's.
    private static List<StreamKey> TopicStreams(IServiceProvider root, RedisStreamsTopicOptions? streamOptions, PrefixStrategy? defaultKeys)
    {
        List<StreamKey> streams = [];
        if (streamOptions is null || root.GetService<PerTopicOptionsRegistry<RedisStreamsTopicOptions>>() is not { } registry)
        {
            return streams;
        }

        foreach (var name in registry.TopicNames())
        {
            TopicKey topic = name;
            if (registry.Resolve(topic, streamOptions.Clone) is { } resolved
                && !ReferenceEquals(resolved.RedisStreamKeyStrategy, streamOptions.RedisStreamKeyStrategy)
                && (resolved.RedisStreamKeyStrategy ?? defaultKeys) is { } keys)
            {
                streams.Add(new StreamKey(keys.GetRedisKey(topic), Own: resolved.RedisStreamKeyStrategy is null));
            }
        }

        return streams;
    }

    // The registration is asked, never the provider, so nothing of the application is built here; a container that cannot answer is taken to have the transport. With broadcast off the topic factory hands out no provider, and it never hands out one that is not enabled, so the transport is never used.
    private static bool UsesStreams(IServiceProvider root) =>
        root.GetService<IOptions<CacheOptions>>()?.Value.BroadcastEnabled != false
        && root.GetService<IOptions<RedisStreamsTopicOptions>>()?.Value.Enabled != false
        && (root.GetService<IServiceProviderIsService>() is not { } services || services.IsService(typeof(RedisStreamsTopicProvider)));
}
