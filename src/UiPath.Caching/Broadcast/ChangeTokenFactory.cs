using System.Collections.Concurrent;
using UiPath.Caching.Config;
using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Broadcast;

public sealed partial class ChangeTokenFactory<T>(IOptions<CacheOptions> optionsAccessor, ISerializerProxy<T> serializer, ILoggerFactory loggerFactory, ICachingTelemetryProvider telemetryProvider, IKeyMaskingPolicy? keyMaskingPolicy) : IChangeTokenFactory, IMaskedChangeTokenFactory
{
#pragma warning disable IDE1006, SX1309 // reads as a constant, so it keeps its PascalCase name
    private readonly ISet<string> MemoryAcceptedEvents = new HashSet<string>([KnownEventTypes.CacheRemoved, KnownEventTypes.CacheRefreshed], StringComparer.OrdinalIgnoreCase);
    private readonly ISerializerProxy<T> _serializer = serializer;
#pragma warning restore IDE1006, SX1309

    private readonly ILogger<ChangeTokenFactory<T>> _logger = loggerFactory.CreateLogger<ChangeTokenFactory<T>>();
    private readonly Uri? _sourceUri = optionsAccessor.Value.SourceUri ?? CacheOptions.MachineUri;
    private readonly ICachingTelemetryProvider _telemetryProvider = telemetryProvider;
    private readonly IKeyMaskingPolicy? _keyMaskingPolicy = keyMaskingPolicy;
    private readonly ConcurrentDictionary<string, ChangeToken<T>.Context> _contexts = new(StringComparer.Ordinal);

    public ChangeTokenFactory(IOptions<CacheOptions> optionsAccessor, ISerializerProxy<T> serializer, ILoggerFactory loggerFactory, ICachingTelemetryProvider telemetryProvider)
        : this(optionsAccessor, serializer, loggerFactory, telemetryProvider, keyMaskingPolicy: null)
    {
    }

    // One logger for every token: resolving one builds its category name, per token otherwise. A property, since the log generator wants one logger field.
    [SuppressMessage("Minor Code Smell", "S6669:Logger field or property name should comply with a naming convention", Justification = "The factory's own logger is _logger; this one is handed to every token it creates.")]
    private ILogger<ChangeToken<T>> TokenLogger { get; } = loggerFactory.CreateLogger<ChangeToken<T>>();

    public ICacheChangeToken Create(string token, ITopic<ICacheEvent> topic, string cacheName, Type entryType) =>
        CreateCore(token, topic, entryType, callerKey: token, _contexts.GetOrAdd(cacheName, name => CreateContext(name, KeyMasker.For(_keyMaskingPolicy, BroadcastFlavors.MaskingName(name)))));

    /// <summary>A tier built with its own policy, such as a private cache behind the distributed adapter, passes the masker it was given.</summary>
    object IMaskedChangeTokenFactory.CreateContext(string cacheName, KeyMasker masker, bool ignoreSubscriptionGaps) =>
        CreateContext(cacheName, masker, ignoreSubscriptionGaps);

    ICacheChangeToken IMaskedChangeTokenFactory.Create(string token, ITopic<ICacheEvent> topic, Type entryType, CacheKey callerKey, object context, RefreshMetadataState? state, bool detached) =>
        CreateCore(token, topic, entryType, callerKey, context as ChangeToken<T>.Context ?? throw WrongContext(context), state, detached);

    private static ArgumentException WrongContext(object? context) =>
        new($"The context must be the {typeof(ChangeToken<T>.Context)} that CreateContext of this factory returned, not {context?.GetType().ToString() ?? "null"}.", nameof(context));

    private ChangeToken<T>.Context CreateContext(string cacheName, KeyMasker masker, bool ignoreSubscriptionGaps = false)
    {
        var acceptedEvents = BroadcastFlavors.IsMemoryOnly(cacheName) ? MemoryAcceptedEvents : null;
        return new(masker, _sourceUri, _serializer, TokenLogger, _telemetryProvider, acceptedEvents, ignoreSubscriptionGaps);
    }

    private ChangeToken<T> CreateCore(string token, ITopic<ICacheEvent> topic, Type entryType, CacheKey callerKey, ChangeToken<T>.Context context, RefreshMetadataState? state = null, bool detached = false)
    {
        if (_logger.IsEnabled(LogLevel.Trace))
        {
            LogCreateChangeToken(topic.TopicKey, LoggedKey.For(context.Masker, callerKey, token, entryType), _sourceUri);
        }

        return new ChangeToken<T>(token, topic, context, entryType, callerKey, state, detached);
    }

    [LoggerMessage(Level = LogLevel.Trace, Message = "Create change token. topic {TopicKey} token {Token} source {SourceUri}")]
    private partial void LogCreateChangeToken(TopicKey topicKey, LoggedKey token, Uri? sourceUri);
}
