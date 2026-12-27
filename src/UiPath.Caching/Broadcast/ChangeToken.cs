using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Broadcast;

public sealed partial class ChangeToken<T> : ICacheChangeToken, ITopicObserver<ICacheEvent>, IMissedEventsObserver, IPeerAwareToken, IDisposable
{
    private readonly ITopic<ICacheEvent> _sourceTopic;

    // What the token has in common with the others of its cache, held as one reference. A cache makes a token for every local entry.
    private readonly Context _shared;

    // The lock over the callbacks and the token's state. No change callback runs under it: a memory cache
    // registers while it holds its entry's lock, and the refresh callback waits for that lock to replace the entry.
    // The built-in setter gives every token its own private callback state before it subscribes.
    // It already holds the token's keys and type and is never locked by the setter.
    private readonly ITokenIdentity _gate;

    // Set for a token that did not join its topic: no memory cache holds it, so none stops serving its entry when it changes.
    private readonly bool _detached;

    // The topic when the token takes itself off it, which saves the subscription object of every local entry. The subscription for any other topic. Gone once released, and null in a token that never joined.
    private object? _unsubscriber;

    // A local entry registers two callbacks, its setter's and then its memory cache's: both are held here, so the token makes no list for them.
    private Action<object?>? _firstCallback;

    private object? _firstState;

    private Action<object?>? _secondCallback;

    private object? _secondState;

    // Made for a third callback.
    private List<(Action<object?> callback, object? state)>? _callbacks;

    // An event and a loss report can arrive on different threads; each notification takes its turn, callbacks included. No registration takes it.
    // Made by the first notification, since most entries never get one.
    private Notification? _notification;

    // Set once a removal, a loss or an error expired the entry: a refresh the dispatcher delivers after it would re-insert the old value.
    private bool _expired;

    private Func<PeerUpdate, bool>? _peerUpdateHandler;

    private bool _eventsLost;

    private Action<object?, bool>? _invalidating;

    private object? _invalidatingState;

    private Func<object?, bool>? _peerRefresh;

    private object? _peerRefreshState;

    // Released before anything changed it.
    private bool _leftUnchanged;

    // Set once the refresh hook took a peer's write: the entry stays, and a refresh event must not rebuild it.
    private bool _refreshPending;

    public ChangeToken(
        string key,
        ITopic<ICacheEvent> topic,
        Uri? source,
        ISerializerProxy<T> serializer,
        ILogger<ChangeToken<T>> logger,
        ICachingTelemetryProvider telemetryProvider,
        ISet<string>? acceptedEvents = null)
        : this(key, topic, source, serializer, logger, telemetryProvider, acceptedEvents, KeyMasker.Off, entryType: null, callerKey: key)
    {
    }

    internal ChangeToken(
        string key,
        ITopic<ICacheEvent> topic,
        Uri? source,
        ISerializerProxy<T> serializer,
        ILogger<ChangeToken<T>> logger,
        ICachingTelemetryProvider telemetryProvider,
        ISet<string>? acceptedEvents,
        KeyMasker masker,
        Type? entryType,
        CacheKey callerKey,
        bool ignoreSubscriptionGaps = false)
        : this(key, topic, new Context(masker, source, serializer, logger, telemetryProvider, acceptedEvents, ignoreSubscriptionGaps), entryType, callerKey)
    {
    }

    /// <summary>
    /// For the tokens a cache makes for its entries, which share one <paramref name="shared"/>.
    /// With <paramref name="detached"/> the token does not join the topic: the cache's own observer of the topic hands it the events of its key.
    /// </summary>
    internal ChangeToken(string key, ITopic<ICacheEvent> topic, Context shared, Type? entryType, CacheKey callerKey, RefreshMetadataState? state = null, bool detached = false)
    {
        _shared = shared;
        _gate = (ITokenIdentity?)state ?? new StandaloneIdentity(key, entryType, callerKey);
        _sourceTopic = topic;
        if (detached)
        {
            _detached = true;
            return;
        }

        LogWaitingForMessage(shared.Logger, Logged(), Topic);
        _unsubscriber = topic is IDetachableTopic<ICacheEvent> detachable && detachable.TryAttach(this) ? detachable : topic.Subscribe(this);
    }

    public bool HasChanged { get; private set; }

    public bool MetadataHasChanged { get; private set; }

    public bool ActiveChangeCallbacks => true;

    bool IPeerAwareToken.Released => ReferenceEquals(Volatile.Read(ref _unsubscriber), Gone);

    bool IPeerAwareToken.LeftUnchanged => Volatile.Read(ref _leftUnchanged);

    public DateTimeOffset? Expiration => _notification?.Expiration;

    public IDictionary<string, string?>? Metadata => _notification?.Metadata;

    public string? TransportId => _notification?.TransportId;

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S2292:Trivial properties should be auto-implemented", Justification = "An explicit implementation of an internal interface member cannot be an auto-property.")]
    Func<PeerUpdate, bool>? IPeerAwareToken.PeerUpdateHandler
    {
        get => _peerUpdateHandler;
        set => _peerUpdateHandler = value;
    }

    string? ITopicObserver<ICacheEvent>.Key => _gate.Key;

    // In place of the subscription once the token is released: null means it is still subscribing.
    private static object Gone => NullCacheChangeToken.Instance;

    // Read from the topic, which the token holds anyway, and not kept in a field of its own.
    private TopicKey Topic => _sourceTopic.TopicKey;

    public void OnCompleted() =>
        LogOnCompleted(_shared.Logger, Logged(), Topic);

    public void OnError(Exception error)
    {
        LogClearLocalCacheOnError(_shared.Logger, error, Logged(), Topic);
        Volatile.Write(ref _eventsLost, true);
        Notify();
    }

    public void OnNext(ICacheEvent cacheEvent)
    {
        var data = cacheEvent.Data;
        if (IsAcceptedEvent(cacheEvent))
        {
            GetNotification().TransportId = cacheEvent.TransportId;
            LogClearLocalCacheKey(_shared.Logger, Logged(), Topic, cacheEvent.Id, cacheEvent.Source);
            Notify(data, cacheEvent.Type);
            _shared.TelemetryProvider.TrackTopicReadMetric(Topic, TransportId, _sourceTopic.Transport);
        }
        else
        {
            // No key to name when the event carried no data; saying so beats logging an empty one.
            if (data?.Key is { } ignoredKey)
            {
                LogEventIgnoredWithKey(_shared.Logger, LoggedForeign(ignoredKey), Topic, cacheEvent.Id, cacheEvent.Source);
            }
            else
            {
                LogEventIgnored(_shared.Logger, Topic, cacheEvent.Id, cacheEvent.Source);
            }

            _shared.TelemetryProvider.TrackTopicReadMetric(Topic, cacheEvent.TransportId, _sourceTopic.Transport);
        }
    }

    void IMissedEventsObserver.OnEventsMissed(MissedEventsReason reason)
    {
        if (reason == MissedEventsReason.SubscriptionGap && _shared.IgnoreSubscriptionGaps)
        {
            return;
        }

        LogClearLocalCacheOnLoss(_shared.Logger, Logged(), Topic);
        Volatile.Write(ref _eventsLost, true);
        Notify();
    }



    void IPeerAwareToken.RegisterInvalidatingCallback(Action<object?, bool> callback, object? state)
    {
        lock (_gate)
        {
            // The state first: Notify reads the callback without the lock, and must see its state with it.
            _invalidatingState = state;
            Volatile.Write(ref _invalidating, callback);
            if (!HasChanged)
            {
                return;
            }
        }

        callback(state, Volatile.Read(ref _eventsLost));
    }

    void IPeerAwareToken.RegisterPeerRefresh(Func<object?, bool> refresh, object? state)
    {
        lock (_gate)
        {
            // The state first: Notify reads the hook without the lock, and must see its state with it.
            _peerRefreshState = state;
            Volatile.Write(ref _peerRefresh, refresh);
        }
    }

    public IDisposable RegisterChangeCallback(Action<object?> callback, object? state)
    {
        lock (_gate)
        {
            if (!HasChanged)
            {
                if (_firstCallback is null)
                {
                    _firstState = state;
                    _firstCallback = callback;
                }
                else if (_secondCallback is null)
                {
                    _secondState = state;
                    _secondCallback = callback;
                }
                else
                {
                    (_callbacks ??= []).Add(new(callback, state));
                }

                return this;
            }
        }

        // A token can change while it subscribes, before its holder registers: a late registration runs at once.
        callback(state);
        return this;
    }

    public void Dispose()
    {
        // Taken once, as a subscription removes its observer once. The topic is tested first, since a topic is disposable too.
        switch (Interlocked.Exchange(ref _unsubscriber, Gone))
        {
            case IDetachableTopic<ICacheEvent> detachable:
                detachable.Detach(this);
                break;
            case IDisposable subscription:
                subscription.Dispose();
                break;
        }
    }

    /// <summary>Properties that are not those of a refresh: what a write carries, or the cause alone.</summary>
    private static bool CarriesWriteFields(IDictionary<string, object?> properties) =>
        properties.ContainsKey(KnownFieldNames.VersionKey) || properties.ContainsKey(KnownFieldNames.PeerFieldsKey) || properties.ContainsKey(KnownFieldNames.CauseKey);

    [LoggerMessage(Level = LogLevel.Trace, Message = "Waiting for message {Key} on topic {Topic}")]
    private static partial void LogWaitingForMessage(ILogger logger, LoggedKey key, TopicKey topic);

    [LoggerMessage(Level = LogLevel.Trace, Message = "OnCompleted {Key},{Topic}")]
    private static partial void LogOnCompleted(ILogger logger, LoggedKey key, TopicKey topic);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Clear local cache {Key},{Topic}")]
    private static partial void LogClearLocalCacheOnError(ILogger logger, Exception error, LoggedKey key, TopicKey topic);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Clear local cache {Key}: topic {Topic} could not refresh it after a peer's write")]
    private static partial void LogPeerRefreshFailed(ILogger logger, Exception error, LoggedKey key, TopicKey topic);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Clear local cache {Key}: topic {Topic} lost invalidations")]
    private static partial void LogClearLocalCacheOnLoss(ILogger logger, LoggedKey key, TopicKey topic);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Clear local cache key {Key}. Topic:{Topic}, Id {EventId}, Source:{EventSource}")]
    private static partial void LogClearLocalCacheKey(ILogger logger, LoggedKey key, TopicKey topic, string? eventId, Uri? eventSource);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Event ignored. Key {Key}, Topic:{Topic}, Id {EventId}, Source:{EventSource}")]
    private static partial void LogEventIgnoredWithKey(ILogger logger, LoggedKey key, TopicKey topic, string? eventId, Uri? eventSource);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Event ignored. Topic:{Topic}, Id {EventId}, Source:{EventSource}")]
    private static partial void LogEventIgnored(ILogger logger, TopicKey topic, string? eventId, Uri? eventSource);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Event ignored. Type:{EventType} Topic:{Topic}, Id {EventId}, Source:{EventSource}")]
    private static partial void LogEventIgnoredWithType(ILogger logger, string? eventType, TopicKey topic, string? eventId, Uri? eventSource);

    /// <summary>This token's own key: the caller's, rendered inside the composed key it subscribes with.</summary>
    private LoggedKey Logged() => LoggedKey.For(_shared.Masker, _gate.CallerKey, _gate.Key, _gate.EntryType);

    /// <summary>A key off the wire has no caller key to judge, so it is masked whole when masking is on.</summary>
    private LoggedKey LoggedForeign(string key) => LoggedKey.Composed(_shared.Masker, key, _gate.EntryType);

    private void Notify(CacheEventData? data = default, string? type = null)
    {
        // Before the token changes: a changed token reads as expired, and a reader that refills the entry from the tier below must find the key guarded.
        var invalidating = Volatile.Read(ref _invalidating);
        invalidating?.Invoke(_invalidatingState, Volatile.Read(ref _eventsLost));

        var peerWrite = string.Equals(type, KnownEventTypes.CacheSet, StringComparison.OrdinalIgnoreCase)
            && (data?.Properties is null || CarriesWriteFields(data.Properties));
        var peerRefresh = Volatile.Read(ref _peerRefresh);
        var pending = Volatile.Read(ref _refreshPending);

        if (TryHandPeerWrite(data, peerWrite, peerRefresh, pending))
        {
            return;
        }

        var notification = GetNotification();
        lock (notification.Gate)
        {
            lock (_gate)
            {
                // Registered while this ran: told here, still before the token changes.
                if (invalidating is null && _invalidating is { } late)
                {
                    late(_invalidatingState, _eventsLost);
                }

                if (!HasChanged)
                {
                    Volatile.Write(ref _leftUnchanged, ReferenceEquals(Volatile.Read(ref _unsubscriber), Gone));
                    HasChanged = true;
                }

                if (_detached)
                {
                    // Where a memory cache that held the token would stop serving its entry.
                    _shared.Changed?.Invoke(_gate);
                }

                // A write that carried fields and was not applied is a removal to this copy, as every write was before fields were carried.
                // A pending token drops a refresh event too: it would rebuild the pre-write value with a fresh expiry.
                if (data?.Properties != null && !pending && !_expired && !CarriesWriteFields(data.Properties))
                {
                    ExtractExpiration(data.Properties, notification);
                    ExtractMetadata(data.Properties, notification);
                }
                else
                {
                    // A removal or a loss carries nothing to refresh with: what an earlier refresh left would re-insert the value.
                    _expired = true;
                    notification.Expiration = null;
                    notification.Metadata = null;
                    MetadataHasChanged = false;
                }
            }

            // A changed token adds no more callbacks, so they are read without their lock.
            _firstCallback?.Invoke(_firstState);
            _secondCallback?.Invoke(_secondState);
            if (_callbacks is { } more)
            {
                foreach (var (callback, state) in more)
                {
                    callback(state);
                }
            }
        }
    }

    private Notification GetNotification() => LazyInitializer.EnsureInitialized(ref _notification, static () => new Notification());

    /// <summary>Whether the update was applied or the refresh took the write, so the token stays unchanged; anything else, or a declined write, drops the entry.</summary>
    private bool TryHandPeerWrite(CacheEventData? data, bool peerWrite, Func<object?, bool>? peerRefresh, bool pending)
    {
        if (pending)
        {
            // Marks the key dirty again.
            return peerWrite && HandToRefresh(peerRefresh!);
        }

        // Before the token changes, since a changed token reads as expired to the cache that holds its entry, and outside its locks: the
        // update takes the key's merge lock, and a merge holding that lock registers on the token.
        if (data?.Properties != null && !Volatile.Read(ref _expired) && _peerUpdateHandler is { } apply && ExtractPeerUpdate(data.Properties) is { } update && apply(update))
        {
            return true;
        }

        if (peerWrite && !Volatile.Read(ref _expired) && peerRefresh is not null && HandToRefresh(peerRefresh))
        {
            Volatile.Write(ref _refreshPending, true);
            return true;
        }

        return false;
    }

    /// <summary>A hook that throws declines: the entry is dropped, as a write that cannot be refreshed always was.</summary>
    private bool HandToRefresh(Func<object?, bool> refresh)
    {
        try
        {
            return refresh(_peerRefreshState);
        }
        catch (Exception ex)
        {
            LogPeerRefreshFailed(_shared.Logger, ex, Logged(), Topic);
            return false;
        }
    }

    private bool IsAcceptedEvent(ICacheEvent cacheEvent)
    {
        var data = cacheEvent.Data;

        if (!string.Equals(data?.Key, _gate.Key, StringComparison.Ordinal))
        {
            // No key to name when the event carried no data; saying so beats logging an empty one.
            if (data?.Key is { } ignoredKey)
            {
                LogEventIgnoredWithKey(_shared.Logger, LoggedForeign(ignoredKey), Topic, cacheEvent.Id, cacheEvent.Source);
            }
            else
            {
                LogEventIgnored(_shared.Logger, Topic, cacheEvent.Id, cacheEvent.Source);
            }

            return false;
        }

        if (Uri.Compare(_shared.Source, cacheEvent.Source, UriComponents.AbsoluteUri, UriFormat.SafeUnescaped, StringComparison.InvariantCultureIgnoreCase) == 0)
        {
            LogEventIgnored(_shared.Logger, Topic, cacheEvent.Id, cacheEvent.Source);
            return false;
        }

        if (_shared.AcceptedEvents is { } accepted && !accepted.Contains(cacheEvent.Type!))
        {
            LogEventIgnoredWithType(_shared.Logger, cacheEvent.Type, Topic, cacheEvent.Id, cacheEvent.Source);
            return false;
        }

        return true;
    }

    private void ExtractMetadata(IDictionary<string, object?> properties, Notification notification)
    {
        if (!properties.TryGetValue(KnownFieldNames.MetadataKey, out object? m) || m is null)
        {
            return;
        }

        if (m is IDictionary<string, string?> mt || _shared.Serializer.TryDeserialize(m, out mt!))
        {
            notification.Metadata = mt is null ? null : new Dictionary<string, string?>(mt);
            MetadataHasChanged = true;
        }
    }

    private PeerUpdate? ExtractPeerUpdate(IDictionary<string, object?> properties)
    {
        if (!properties.TryGetValue(KnownFieldNames.VersionKey, out object? v) || v is null
            || !properties.TryGetValue(KnownFieldNames.PeerFieldsKey, out object? f) || f is null)
        {
            return null;
        }

        if ((v is long version || _shared.Serializer.TryDeserialize(v, out version))
            && version > 0
            && TryReadPeerFields(f, out var fields)
            && fields is { Count: > 0 })
        {
            return new PeerUpdate(version, fields, PeerExpiration(properties), PeerMetadata(properties));
        }

        return null;
    }

    /// <summary>Anything else is asked of the serializer as the base64 string dictionary it was always asked for, so custom serializers keep working.</summary>
    private bool TryReadPeerFields(object value, out IReadOnlyDictionary<string, byte[]?>? fields)
    {
        if (value is IReadOnlyDictionary<string, byte[]?> decoded)
        {
            fields = decoded;
            return true;
        }

        if (value is IDictionary<string, string?> encoded || _shared.Serializer.TryDeserialize(value, out encoded!))
        {
            fields = encoded is null ? null : new LazyPeerFields(encoded);
            return fields is not null;
        }

        fields = null;
        return false;
    }

    private DateTimeOffset? PeerExpiration(IDictionary<string, object?> properties)
    {
        if (properties.TryGetValue(KnownFieldNames.PeerExpirationKey, out object? dt) && dt is not null
            && (dt is DateTimeOffset datetime || _shared.Serializer.TryDeserialize(dt, out datetime)))
        {
            return datetime;
        }

        return null;
    }

    private Dictionary<string, string?>? PeerMetadata(IDictionary<string, object?> properties)
    {
        if (properties.TryGetValue(KnownFieldNames.PeerMetadataKey, out object? m) && m is not null
            && (m is IDictionary<string, string?> metadata || _shared.Serializer.TryDeserialize(m, out metadata!)))
        {
            return metadata is null ? null : [with(metadata)];
        }

        return null;
    }

    private void ExtractExpiration(IDictionary<string, object?> properties, Notification notification)
    {
        if (!properties.TryGetValue(KnownFieldNames.ExpirationKey, out object? dt) || dt is null)
        {
            return;
        }

        if (dt is DateTimeOffset datetime || _shared.Serializer.TryDeserialize(dt, out datetime))
        {
            notification.Expiration = datetime;
            MetadataHasChanged = true;
        }
    }

    /// <summary>What the tokens of one cache have in common. Its setter asks the factory for one, and a token made on its own makes its own.</summary>
    internal sealed class Context(
        KeyMasker masker,
        Uri? source,
        ISerializerProxy<T> serializer,
        ILogger logger,
        ICachingTelemetryProvider telemetryProvider,
        ISet<string>? acceptedEvents,
        bool ignoreSubscriptionGaps) : ITokenContext
    {
        private readonly string? _sourceText = Text(source);

        // The text of the last sender that was not this node, so its next event is not compared again.
        private string? _foreignText;

        public KeyMasker Masker { get; } = masker;

        public Uri? Source { get; } = source;

        public ISerializerProxy<T> Serializer { get; } = serializer;

        /// <summary>The logger of the <see cref="ChangeToken{T}"/> category.</summary>
        public ILogger Logger { get; } = logger;

        public ICachingTelemetryProvider TelemetryProvider { get; } = telemetryProvider;

        public ISet<string>? AcceptedEvents { get; } = acceptedEvents;

        /// <summary>Set for a cache that turned ClearLocalOnReconnect off: it keeps entries over a subscription gap, but not over a known loss.</summary>
        public bool IgnoreSubscriptionGaps { get; } = ignoreSubscriptionGaps;

        /// <summary>Told the identity of a token that did not join its topic, as the token changes and under the token's lock.</summary>
        public Action<object>? Changed { get; set; }

        bool ITokenContext.TakesEveryType => AcceptedEvents is null;

        bool ITokenContext.TellsIgnored => Logger.IsEnabled(LogLevel.Debug) || TelemetryProvider.IsListening();

        /// <summary>Decides as a token does. The same text is the same source, and any other text is compared the token's way once per sender in a row.</summary>
        bool ITokenContext.IsOwn(ICacheEvent cacheEvent)
        {
            var sender = cacheEvent.Source;
            var text = Text(sender);
            if (string.Equals(text, _sourceText, StringComparison.Ordinal))
            {
                return true;
            }

            if (string.Equals(text, Volatile.Read(ref _foreignText), StringComparison.Ordinal))
            {
                return false;
            }

            if (Uri.Compare(Source, sender, UriComponents.AbsoluteUri, UriFormat.SafeUnescaped, StringComparison.InvariantCultureIgnoreCase) == 0)
            {
                return true;
            }

            Volatile.Write(ref _foreignText, text);
            return false;
        }

        /// <summary>What the token of a held entry logs and counts for an event of its own node.</summary>
        void ITokenContext.Ignored(ICacheEvent cacheEvent, ITopic<ICacheEvent> topic, Type? entryType)
        {
            var topicKey = topic.TopicKey;
            LogEventIgnored(Logger, topicKey, cacheEvent.Id, cacheEvent.Source);
            if (cacheEvent.Data?.Key is { } key)
            {
                LogEventIgnoredWithKey(Logger, LoggedKey.Composed(Masker, key, entryType), topicKey, cacheEvent.Id, cacheEvent.Source);
            }
            else
            {
                LogEventIgnored(Logger, topicKey, cacheEvent.Id, cacheEvent.Source);
            }

            TelemetryProvider.TrackTopicReadMetric(topicKey, cacheEvent.TransportId, topic.Transport);
        }

        private static string? Text(Uri? uri) => uri switch
        {
            null => null,
            { IsAbsoluteUri: true } => uri.AbsoluteUri,
            _ => uri.OriginalString,
        };
    }

    // Per-token, but only after its first event or loss. Later notifications share the same lock.
    private sealed class Notification
    {
        public Lock Gate { get; } = new();

        public DateTimeOffset? Expiration { get; set; }

        public IDictionary<string, string?>? Metadata { get; set; }

        public string? TransportId { get; set; }
    }

    private sealed class StandaloneIdentity(string key, Type? entryType, CacheKey callerKey) : ITokenIdentity
    {
        public string Key { get; } = key;

        public Type? EntryType { get; } = entryType;

        public CacheKey CallerKey { get; } = callerKey;
    }
}
