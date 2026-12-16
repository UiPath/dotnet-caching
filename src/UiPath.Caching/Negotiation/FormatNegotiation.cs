using System.Reflection;
using UiPath.Caching.Broadcast.Redis;
using UiPath.Caching.Serialization;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Negotiation;

/// <summary>Everything one stack needs to advertise what it reads and, in <see cref="FormatNegotiationMode.Auto"/>, to decide what it writes.</summary>
internal sealed partial class FormatNegotiation
{
    public static FormatNegotiation Inactive { get; } = new();

    /// <summary>Null in <see cref="FormatNegotiationMode.Force"/>, when the node advertises without consulting the node list.</summary>
    public FormatNegotiator? Negotiator { get; init; }

    public NodeAdvertisement? Advertisement { get; init; }

    public string NodeId { get; init; } = string.Empty;

    public NodeListStore Store { get; init; } = default!;

    public StreamNodeList NodeList { get; init; } = default!;

    /// <summary>The streams this node's topics read; <see langword="null"/> when the app has no Streams transport, so the node list is blind.</summary>
    public Func<IReadOnlyList<RedisKey>>? StreamKeys { get; init; }

    /// <summary>The channels this node's topics listen on, and which are confirmed; <see langword="null"/> when the app has no Pub/Sub transport.</summary>
    public IPubSubSubscriptions? PubSub { get; init; }

    public PubSubNodeList? Subscribers { get; init; }

    public FormatNegotiationOptions Options { get; init; } = new();

    public TimeProvider Clock { get; init; } = TimeProvider.System;

    public ILogger Logger { get; init; } = NullLogger.Instance;

    public bool IsActive => Advertisement is not null;

    /// <summary>The node reads the node list off a transport it can see; otherwise only the operator's word can switch a format.</summary>
    public bool HasTransport => StreamKeys is not null || PubSub is not null;

    private IFormatWriteGate? WriteGate { get; init; }

    public static FormatNegotiation Create(IServiceProvider services)
    {
        var redisOptions = services.GetRequiredService<IOptions<RedisCacheOptions>>().Value;
        var options = redisOptions.FormatNegotiation;
        var registry = services.GetRequiredService<ValueSerializerRegistry>();
        var events = services.GetService<EventFormatRegistry>();
        if (registry.IsEmpty && events is null && !redisOptions.FramesInUse)
        {
            return Inactive;
        }

        var logger = services.GetRequiredService<ILoggerFactory>().CreateLogger<FormatNegotiationService>();
        if (redisOptions.FramesInUse && (options.Mode == FormatNegotiationMode.Force || options.AssumeAllNodesCanRead))
        {
            LogEntryFramesNeedReaders(logger);
        }

        if (services.GetService<IRedisConnector>() is not { } connector)
        {
            return events?.WriteToken is not null || redisOptions.FramesInUse
                ? WithoutNodeList(services, redisOptions, events?.WriteToken, logger)
                : Inactive;
        }

        return WithNodeList(services, redisOptions, options, registry, events, connector, logger);
    }

    /// <summary>Whether this node writes its event format: never when it is not set to, as configured in <see cref="FormatNegotiationMode.Force"/>, as the node list allows in <see cref="FormatNegotiationMode.Auto"/>, and with no node list to ask only on the operator's word.</summary>
    public IEventWrites EventWrites(EventFormatRegistry registry)
    {
        if (registry.Writer is null)
        {
            return FixedEventWrites.Never;
        }

        if (Negotiator is { } negotiator)
        {
            return negotiator;
        }

        return IsActive || Options.Mode == FormatNegotiationMode.Force ? FixedEventWrites.Always : FixedEventWrites.Never;
    }

    public IEntryFrameWrites FrameWrites(RedisCacheOptions options)
    {
        if (!options.FramesInUse)
        {
            return GatedFrameWrites.Never;
        }

        if (IsActive && Negotiator is { } negotiator)
        {
            return negotiator;
        }

        var negotiation = options.FormatNegotiation;
        var configured = negotiation.Mode == FormatNegotiationMode.Force || negotiation.AssumeAllNodesCanRead;
        return new GatedFrameWrites(configured, WriteGate, Logger);
    }

    private static FormatNegotiation WithNodeList(
        IServiceProvider services,
        RedisCacheOptions redisOptions,
        FormatNegotiationOptions options,
        ValueSerializerRegistry registry,
        EventFormatRegistry? events,
        IRedisConnector connector,
        ILogger logger)
    {
        options.Validate();
        var policies = services.GetRequiredService<ICachePolicyFactory>();
        var cacheOptions = services.GetRequiredService<IOptions<CacheOptions>>().Value;
        var loggers = services.GetRequiredService<ILoggerFactory>();
        var clock = services.GetRequiredService<TimeProvider>();
        var (streams, pubSub) = BroadcastTopics(services, cacheOptions.BroadcastEnabled);
        WarnForcedPolicies(options, policies, logger);

        IReadOnlyList<string>? eventTokens = events?.WriteToken is { } writeToken ? [writeToken] : null;
        IReadOnlyList<string>? frameTokens = redisOptions.FramesInUse ? [NodeAdvertisement.Frame1] : null;
        var decides = options.Mode != FormatNegotiationMode.Force &&
            (!registry.IsEmpty || eventTokens is not null || frameTokens is not null);
        IReadOnlyList<string>? preciseFrameTokens = decides && frameTokens is not null ? [NodeAdvertisement.PreciseFrame] : null;
        var (stamps, removalToken) = StampsOf(redisOptions, options, clock, decides && frameTokens is not null);
        IReadOnlyList<string>? stampFrameTokens = stamps is null ? null : [NodeAdvertisement.StampFrame];
        var writeGate = decides || frameTokens is not null ? services.GetService<IFormatWriteGate>() : null;
        var library = typeof(FormatNegotiation).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion ?? string.Empty;
        return new()
        {
            Negotiator = decides
                ? new FormatNegotiator(
                    NegotiationPlan.Desired(registry, policies),
                    options,
                    clock,
                    services.GetRequiredService<ICachingTelemetryProvider>(),
                    loggers.CreateLogger<FormatNegotiator>(),
                    eventTokens: eventTokens,
                    writeGate: writeGate,
                    frameTokens: frameTokens,
                    preciseFrameTokens: preciseFrameTokens,
                    stampFrameTokens: stampFrameTokens,
                    stampClock: stamps,
                    removalToken: removalToken)
                : null,
            Advertisement = NegotiationPlan.Advertisement(
                registry,
                policies,
                new ValueReader(services.GetRequiredService<ISerializerProxy<byte[]>>(), registry),
                library,
                eventTokens: events?.ReadTokens(),
                entryMetadataEnabled: redisOptions.FramesInUse,
                removalToken: removalToken),
            NodeId = (cacheOptions.SourceUri ?? CacheOptions.MachineUri).ToString().ToLowerInvariant(),
            Store = new NodeListStore(connector, NodeListStore.KeyFor(cacheOptions, redisOptions)) { StampClock = stamps },
            NodeList = new StreamNodeList(new RedisStreamGroupSource(connector), options),
            StreamKeys = streams is null ? null : streams.StreamKeys,
            PubSub = pubSub,
            Subscribers = pubSub is null ? null : new PubSubNodeList(new RedisSubscriberSource(connector, clock, loggers.CreateLogger<RedisSubscriberSource>(), pubSub.DefaultChannelStrategy)),
            Options = options,
            Clock = clock,
            Logger = logger,
            WriteGate = writeGate,
        };
    }

    // The clock that stamps writes and the token that says how long a removal's tombstone lives, only for a node that negotiates frames and has the option on.
    private static (WriteStampClock? Stamps, string? RemovalToken) StampsOf(RedisCacheOptions redisOptions, FormatNegotiationOptions options, TimeProvider clock, bool negotiatesFrames)
    {
        if (!negotiatesFrames || (!redisOptions.WriteStamp && redisOptions.LibraryFrames is null))
        {
            return (null, null);
        }

        var removalToken = (redisOptions.RemoveTombstone ?? redisOptions.LibraryFrames?.RemovalGrace) is { } grace ? NodeAdvertisement.RemovalStamp(Math.Max(1, (long)Math.Ceiling(grace.TotalMilliseconds))) : null;
        return (new WriteStampClock(clock, options.AdvertiseInterval * 2), removalToken);
    }

    private static (RedisStreamsTopicProvider? Streams, RedisPubSubTopicProvider? PubSub) BroadcastTopics(IServiceProvider services, bool enabled)
    {
        if (!enabled)
        {
            return (null, null);
        }

        var streams = services.GetServices<ITopicProvider>().OfType<RedisStreamsTopicProvider>().FirstOrDefault(p => p.Enabled);
        // Topics follow the selected Pub/Sub provider, or the fallback that Streams switches to.
        var pubSub = services.GetServices<ITopicProvider>().OfType<RedisPubSubTopicProvider>().FirstOrDefault(p => p.Enabled)
            ?? streams?.PubSubFallback as RedisPubSubTopicProvider;
        return (streams, pubSub);
    }

    private static void WarnForcedPolicies(FormatNegotiationOptions options, ICachePolicyFactory policies, ILogger logger)
    {
        if (options.Mode == FormatNegotiationMode.Force && NegotiationPlan.ReadingNoJson(policies) is { Count: > 0 } readingNoJson)
        {
            LogForcedPoliciesWithoutJson(logger, string.Join(", ", readingNoJson.Select(name => $"'{name}'")));
        }
    }

    private static FormatNegotiation WithoutNodeList(
        IServiceProvider services,
        RedisCacheOptions redisOptions,
        string? writeToken,
        ILogger logger)
    {
        var options = redisOptions.FormatNegotiation;
        options.Validate();
        var clock = services.GetRequiredService<TimeProvider>();
        var loggers = services.GetRequiredService<ILoggerFactory>();
        var writeGate = redisOptions.FramesInUse ? services.GetService<IFormatWriteGate>() : null;
        return new()
        {
            Negotiator = options.Mode == FormatNegotiationMode.Force || writeToken is null
                ? null
                : new FormatNegotiator([], options, clock, services.GetRequiredService<ICachingTelemetryProvider>(), loggers.CreateLogger<FormatNegotiator>(), eventTokens: [writeToken]),
            Options = options,
            Clock = clock,
            Logger = logger,
            WriteGate = writeGate,
        };
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "EntryMetadataEnabled with Force or AssumeAllNodesCanRead relies on every reader supporting entry frames. A 3.1.x reader on the same key space misses every frame with the default JSON proxy and can return the frame bytes as the value with RawByteSerializerProxy or a custom serializer.")]
    private static partial void LogEntryFramesNeedReaders(ILogger logger);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Serializer.Read of {Policies} leaves out json, and FormatNegotiation.Mode is Force. A node still in Auto writes JSON until every node reads its format, and this node reads those values as misses. Keep every node on the shared keys in Force, or add json to Read.")]
    private static partial void LogForcedPoliciesWithoutJson(ILogger logger, string policies);
}
