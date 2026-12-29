using System.Collections.Concurrent;

namespace UiPath.Caching;

/// <summary>Moves the stripe of every key a peer changes, so a fill from an inner read begun before the change is refused, held key or not. With <paramref name="fillsOnly"/>, for a cache without a shared tier, only the generators in progress hear of a change.</summary>
internal sealed partial class PeerWriteGuard(BackgroundWrites background, ITopicProvider topics, Uri? source, TimeProvider clock, ILogger logger, bool fillsOnly = false) : IDisposable, ITopicWatcherOwner
{
    /// <summary>How long a topic that could not be watched waits before a read or a write tries again.</summary>
    internal static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(30);

    private readonly ILogger _logger = logger;
    // Compared as the change tokens compare it, without a Uri.Compare allocation per event.
    private readonly string? _source = Text(source);
    private readonly ConcurrentDictionary<TopicKey, TopicWatcher> _watched = new();
    private readonly Lock _gate = new();
    private bool _disposed;

    /// <summary>Hears the topic from now on, before a read's mark: a peer's write the read may miss is heard after it. Only the caller that attaches the topic waits for that; until it is done, nothing is kept for any topic. False while another caller still attaches it.</summary>
    public bool Watch(TopicKey topic)
    {
        if (_watched.TryGetValue(topic, out var watcher) && watcher.Covers(clock, RetryDelay))
        {
            return watcher.Settled;
        }

        TopicWatcher next;
        bool failedBefore;
        lock (_gate)
        {
            if (_disposed)
            {
                return true;
            }

            if (_watched.TryGetValue(topic, out watcher) && watcher.Covers(clock, RetryDelay))
            {
                return watcher.Settled;
            }

            failedBefore = watcher?.Failed == true;
            next = new TopicWatcher(this, topic);
            // Not without a shared tier: a write made meanwhile is the only copy, and is kept.
            if (!fillsOnly)
            {
                background.Track();
                // Told before the watcher is seen, so an operation that finds it here knows it may not hear yet.
                background.Attaching();
            }

            // Before the subscription: a topic that completes while it subscribes removes this one.
            _watched[topic] = next;
        }

        // Outside the gate: a slow topic must not hold back the first write of another.
        try
        {
            next.Attach(topics.Create(topic).Subscribe(next));
        }
        catch (Exception ex)
        {
            next.Fail(clock.GetTimestamp());
            if (failedBefore)
            {
                LogWatchStillFailing(ex, topic);
            }
            else
            {
                LogWatchFailed(ex, topic);
            }
        }
        finally
        {
            if (!fillsOnly)
            {
                background.Attached();
            }
        }

        return true;
    }

    public void Dispose()
    {
        lock (_gate)
        {
            _disposed = true;
        }

        foreach (var watcher in _watched.Values)
        {
            watcher.End();
        }

        _watched.Clear();
    }

    void ITopicWatcherOwner.Heard(ICacheEvent value)
    {
        if (string.Equals(_source, Text(value.Source), StringComparison.OrdinalIgnoreCase))
        {
            return;
        }

        var type = value.Type;
        if (Is(type, KnownEventTypes.TopicInvalidated))
        {
            HeardAll();
        }
        else if (value.Key is { } key && (Is(type, KnownEventTypes.CacheSet) || Is(type, KnownEventTypes.CacheRemoved) || ChangesMetadata(value) || (fillsOnly && EndsKey(value))))
        {
            if (fillsOnly)
            {
                background.NoteChangeInTurn(key);
                return;
            }

            background.Heard(key);
            background.HeardChange(key, PeerChanges.Of(value));
        }
    }

    void ITopicWatcherOwner.Invalidated(TopicKey topic, ICacheEvent value)
    {
        if (!string.Equals(_source, Text(value.Source), StringComparison.OrdinalIgnoreCase))
        {
            background.HeardChange(topic, PeerChanges.Of(value), PeerChanges.PrefixOf(value));
        }
    }

    void ITopicWatcherOwner.Lost() => HeardAll();

    /// <summary>The topic ended: events published on it again are heard only once a read watches it again.</summary>
    void ITopicWatcherOwner.Ended(TopicWatcher watcher)
    {
        _watched.TryRemove(new KeyValuePair<TopicKey, TopicWatcher>(watcher.Topic, watcher));
        watcher.End();
        HeardAll();
    }

    private static string? Text(Uri? uri) => uri switch
    {
        null => null,
        { IsAbsoluteUri: true } => uri.AbsoluteUri,
        _ => uri.OriginalString,
    };

    private static bool Is(string? type, string known) => string.Equals(type, known, StringComparison.OrdinalIgnoreCase);

    // A refresh that only renews the expiry leaves what a read found as it was; one that carries metadata changes it.
    private static bool ChangesMetadata(ICacheEvent value) =>
        Is(value.Type, KnownEventTypes.CacheRefreshed) && value.Data?.Properties?.ContainsKey(KnownFieldNames.MetadataKey) == true;

    // As the refresh ends an entry that holds the key.
    private bool EndsKey(ICacheEvent value) =>
        Is(value.Type, KnownEventTypes.CacheRefreshed)
        && value.Data?.Properties is { } properties
        && properties.TryGetValue(KnownFieldNames.ExpirationKey, out var deadline)
        && deadline is DateTimeOffset at
        && at <= clock.GetUtcNow();

    private void HeardAll()
    {
        if (fillsOnly)
        {
            background.FillsHeardAll();
        }
        else
        {
            background.HeardAll();
        }
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Could not watch topic {Topic} for peers' writes; a read racing one may keep the older value until it expires locally. Tried again on a read or a write after the retry delay.")]
    private partial void LogWatchFailed(Exception ex, TopicKey topic);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Could not watch topic {Topic} for peers' writes again.")]
    private partial void LogWatchStillFailing(Exception ex, TopicKey topic);
}
