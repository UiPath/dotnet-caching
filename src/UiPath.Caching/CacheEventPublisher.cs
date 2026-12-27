namespace UiPath.Caching;

public sealed partial class CacheEventPublisher
{
    private readonly string _cacheName;
    private readonly ITopicProvider _topicProvider;
    private readonly ICacheEventFactory _cacheEventFactory;
    private readonly ILogger _logger;
    private readonly KeyMasker _masker;

    public CacheEventPublisher(
        string cacheName,
        ITopicProvider topicProvider,
        ICacheEventFactory cacheEventFactory,
        ILogger logger)
        : this(cacheName, topicProvider, cacheEventFactory, logger, KeyMasker.Off)
    {
    }

    internal CacheEventPublisher(
        string cacheName,
        ITopicProvider topicProvider,
        ICacheEventFactory cacheEventFactory,
        ILogger logger,
        KeyMasker masker)
    {
        _masker = masker;
        _cacheName = cacheName;
        _topicProvider = topicProvider;
        _cacheEventFactory = cacheEventFactory;
        _logger = logger;
    }

    public ValueTask<bool> MetadataUpdatedAsync(ICacheEntryOptions options) =>
        MetadataUpdatedAsync(options, entryType: null);

    /// <summary><paramref name="entryType"/> is what the cache holds, for a masking policy that decides by value type.</summary>
    public ValueTask<bool> MetadataUpdatedAsync(ICacheEntryOptions options, Type? entryType)
    {
        Dictionary<string, object?> properties = new()
        {
            [KnownFieldNames.MetadataKey] = EventMetadata(options.Metadata),
            [KnownFieldNames.ExpirationKey] = options.Expiration,
        };
        return RaiseEventAsync(options, KnownEventTypes.CacheRefreshed, entryType, properties);
    }

    public ValueTask<bool> CacheSetAsync(ICacheEntryOptions options) =>
        CacheSetAsync(options, entryType: null);

    /// <inheritdoc cref="MetadataUpdatedAsync(ICacheEntryOptions, Type?)"/>
    public ValueTask<bool> CacheSetAsync(ICacheEntryOptions options, Type? entryType) =>
        RaiseEventAsync(options, KnownEventTypes.CacheSet, entryType);

    public ValueTask<bool> CacheRefreshedAsync(ICacheEntryOptions options) =>
        CacheRefreshedAsync(options, entryType: null);

    /// <inheritdoc cref="MetadataUpdatedAsync(ICacheEntryOptions, Type?)"/>
    public ValueTask<bool> CacheRefreshedAsync(ICacheEntryOptions options, Type? entryType)
    {
        Dictionary<string, object?> properties = new()
        {
            [KnownFieldNames.ExpirationKey] = options.Expiration,
        };
        return RaiseEventAsync(options, KnownEventTypes.CacheRefreshed, entryType, properties);
    }

    public ValueTask<bool> CacheRemovedAsync(ICacheEntryOptions options) =>
        CacheRemovedAsync(options, entryType: null);

    /// <inheritdoc cref="MetadataUpdatedAsync(ICacheEntryOptions, Type?)"/>
    public ValueTask<bool> CacheRemovedAsync(ICacheEntryOptions options, Type? entryType) =>
        RaiseEventAsync(options, KnownEventTypes.CacheRemoved, entryType);

    public ValueTask<bool> TopicInvalidatedAsync(TopicKey topicKey) =>
        TopicInvalidatedAsync(topicKey, EventCause.None);

    internal ValueTask<bool> TopicInvalidatedAsync(TopicKey topicKey, EventCause cause) =>
        TopicInvalidatedAsync(topicKey, PropertiesOf(cause));

    /// <summary>Only the keys that start with <paramref name="prefix"/> were removed; a peer still drops its copies of the whole topic.</summary>
    internal ValueTask<bool> TopicInvalidatedAsync(TopicKey topicKey, string prefix) =>
        TopicInvalidatedAsync(topicKey, new Dictionary<string, object?>(StringComparer.Ordinal) { [KnownFieldNames.PrefixKey] = prefix });

    /// <summary>For the caches' own option structs, which come in as they are rather than boxed into the interface.</summary>
    internal ValueTask<bool> MetadataUpdatedAsync<TOptions>(TOptions options, Type? entryType)
        where TOptions : struct, ICacheEntryOptions
    {
        Dictionary<string, object?> properties = new()
        {
            [KnownFieldNames.MetadataKey] = EventMetadata(options.Metadata),
            [KnownFieldNames.ExpirationKey] = options.Expiration,
        };
        return RaiseEventAsync(options, KnownEventTypes.CacheRefreshed, entryType, properties);
    }

    /// <inheritdoc cref="MetadataUpdatedAsync{TOptions}(TOptions, Type?)"/>
    internal ValueTask<bool> CacheSetAsync<TOptions>(TOptions options, Type? entryType)
        where TOptions : struct, ICacheEntryOptions =>
        RaiseEventAsync(options, KnownEventTypes.CacheSet, entryType);

    internal ValueTask<bool> CacheSetAsync<TOptions>(TOptions options, Type? entryType, EventCause cause)
        where TOptions : struct, ICacheEntryOptions =>
        RaiseEventAsync(options, KnownEventTypes.CacheSet, entryType, PropertiesOf(cause));

    /// <summary>The write counted its hash's writes and carries the fields it wrote, for a peer to add to its copy.</summary>
    internal ValueTask<bool> CacheSetAsync<TOptions>(TOptions options, Type? entryType, long version, IReadOnlyDictionary<string, byte[]?> fields, EventCause cause)
        where TOptions : struct, ICacheEntryOptions
    {
        Dictionary<string, object?> properties = new()
        {
            [KnownFieldNames.VersionKey] = version,
            [KnownFieldNames.PeerFieldsKey] = fields,
            [KnownFieldNames.PeerExpirationKey] = options.Expiration,
        };
        if (EventMetadata(options.Metadata) is { } metadata)
        {
            properties[KnownFieldNames.PeerMetadataKey] = metadata;
        }

        if (PeerChanges.TextOf(cause) is { } text)
        {
            properties[KnownFieldNames.CauseKey] = text;
        }

        return RaiseEventAsync(options, KnownEventTypes.CacheSet, entryType, properties);
    }

    /// <inheritdoc cref="MetadataUpdatedAsync{TOptions}(TOptions, Type?)"/>
    internal ValueTask<bool> CacheRefreshedAsync<TOptions>(TOptions options, Type? entryType)
        where TOptions : struct, ICacheEntryOptions
    {
        Dictionary<string, object?> properties = new()
        {
            [KnownFieldNames.ExpirationKey] = options.Expiration,
        };
        return RaiseEventAsync(options, KnownEventTypes.CacheRefreshed, entryType, properties);
    }

    /// <inheritdoc cref="MetadataUpdatedAsync{TOptions}(TOptions, Type?)"/>
    internal ValueTask<bool> CacheRemovedAsync<TOptions>(TOptions options, Type? entryType)
        where TOptions : struct, ICacheEntryOptions =>
        RaiseEventAsync(options, KnownEventTypes.CacheRemoved, entryType);

    internal ValueTask<bool> CacheRemovedAsync<TOptions>(TOptions options, Type? entryType, EventCause cause)
        where TOptions : struct, ICacheEntryOptions =>
        RaiseEventAsync(options, KnownEventTypes.CacheRemoved, entryType, PropertiesOf(cause));

    private static IDictionary<string, string?>? EventMetadata(IDictionary<string, string?>? metadata) =>
        metadata is EntryValidators ? null : metadata;

    // With broadcast off no event is built, so none needs them.
    private IDictionary<string, object?>? PropertiesOf(EventCause cause) => _topicProvider is NullTopicProvider ? null : PeerChanges.PropertiesOf(cause);

    private ValueTask<bool> TopicInvalidatedAsync(TopicKey topicKey, IDictionary<string, object?>? properties)
    {
        try
        {
            if (_topicProvider is NullTopicProvider)
            {
                return new ValueTask<bool>(true);
            }

            var ev = _cacheEventFactory.Create(_cacheName, KnownEventTypes.TopicInvalidated, new CacheEventData(KnownFieldNames.AllKeys, properties));
            return _topicProvider.Create(topicKey).PublishAsync(ev, CancellationToken.None);
        }
        catch (Exception ex)
        {
            return ValueTask.FromException<bool>(ex);
        }
    }

    private ValueTask<bool> RaiseEventAsync<TOptions>(TOptions options, string eventType, Type? entryType, IDictionary<string, object?>? properties = null)
        where TOptions : ICacheEntryOptions
    {
        // Not async: nothing is awaited before the publish, whose task is handed back as it is; a failure before it is reported through the task, as the async method reported it.
        try
        {
            var topicKey = options.TopicKey;
            var cacheKey = options.CacheKey;
            LogRaiseEvent(eventType, topicKey, LoggedKey.For(_masker, options.CallerKey, cacheKey.Name, entryType));
            if (_topicProvider is NullTopicProvider)
            {
                // Broadcast is off: its topic takes anything and keeps nothing, so the event is not built.
                return new ValueTask<bool>(true);
            }

            var data = new CacheEventData(cacheKey)
            {
                Properties = properties,
            };
            var ev = _cacheEventFactory.Create(_cacheName, eventType, data);
            return _topicProvider.Create(topicKey).PublishAsync(ev, CancellationToken.None);
        }
        catch (Exception ex)
        {
            return ValueTask.FromException<bool>(ex);
        }
    }

    [LoggerMessage(Level = LogLevel.Debug, Message = "Raise {EventType} on topicKey {TopicKey} for key {CacheKey}")]
    private partial void LogRaiseEvent(string eventType, TopicKey topicKey, LoggedKey cacheKey);
}
