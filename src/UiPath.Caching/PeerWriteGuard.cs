using System.Collections.Concurrent;

namespace UiPath.Caching;

/// <summary>Moves the stripe of every key a peer changes, so what a read or a write begun before the change found or wrote is not kept, held key or not.</summary>
internal sealed partial class PeerWriteGuard(BackgroundWrites background, ITopicProvider topics, Uri? source, TimeProvider clock, ILogger logger) : IDisposable
{
    /// <summary>How long a topic that could not be watched waits before a read or a write tries again.</summary>
    internal static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(30);

    // An event that changes nothing here.
    private const long Ignored = long.MinValue;

    private readonly ILogger _logger = logger;
    // Compared as the change tokens compare it, without a Uri.Compare allocation per event.
    private readonly string? _source = Text(source);
    private readonly ConcurrentDictionary<TopicKey, Watcher> _watched = new();
    private readonly Lock _gate = new();
    private bool _disposed;

    /// <summary>Runs the subscription a write starts, on another thread. The tests run it at once, so that a cache's first write is heard.</summary>
    internal static Action<Action> Elsewhere { get; set; } = static subscribe => ThreadPool.UnsafeQueueUserWorkItem(static s => s(), subscribe, preferLocal: false);

    /// <summary>Hears the topic from now on, before a read's mark: a peer's write the read may miss is heard after it. False while another caller subscribes: what the read finds is not kept.</summary>
    public bool Watch(TopicKey topic)
    {
        if (_watched.TryGetValue(topic, out var watcher) && watcher.Covers(clock))
        {
            return true;
        }

        watcher = Current(topic, out _);
        if (watcher is null)
        {
            return true;
        }

        Subscribe(watcher);
        return watcher.Covers(clock);
    }

    /// <summary>As <see cref="Watch"/> for a write, which never waits for the subscription: false until another thread made it, and the write keeps nothing.</summary>
    public bool Hears(TopicKey topic)
    {
        if (_watched.TryGetValue(topic, out var watcher) && watcher.Covers(clock))
        {
            return true;
        }

        watcher = Current(topic, out var added);
        if (added)
        {
            // Captured here, so only a write that starts a subscription allocates.
            var next = watcher!;
            Elsewhere(() => SubscribeContained(next));
        }

        return watcher?.Covers(clock) ?? true;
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

    /// <summary>The topic's watcher, made when it has none or its last one failed long enough ago; null once disposed.</summary>
    private Watcher? Current(TopicKey topic, out bool added)
    {
        lock (_gate)
        {
            added = false;
            if (_disposed)
            {
                return null;
            }

            if (_watched.TryGetValue(topic, out var watcher) && !watcher.Expired(clock))
            {
                return watcher;
            }

            background.Track();
            added = true;
            // Before the subscription: a topic that completes while it subscribes removes this one.
            return _watched[topic] = new Watcher(this, topic, again: watcher is not null);
        }
    }

    // Outside the gate, so a slow topic holds back no write and no other topic.
    private void Subscribe(Watcher watcher)
    {
        if (!watcher.TryStart())
        {
            return;
        }

        try
        {
            watcher.Attach(topics.Create(watcher.Topic).Subscribe(watcher));
        }
        catch (Exception ex)
        {
            watcher.Fail(clock.GetTimestamp());
            if (watcher.Again)
            {
                LogWatchStillFailing(ex, watcher.Topic);
            }
            else
            {
                LogWatchFailed(ex, watcher.Topic);
            }
        }
    }

    // On a pool thread, where what escapes ends the process.
    private void SubscribeContained(Watcher watcher)
    {
        try
        {
            Subscribe(watcher);
        }
        catch (Exception)
        {
            // The log threw, after the watcher was marked as failed: a read or a write tries again after the delay.
        }
    }

    private long Telling(ICacheEvent value)
    {
        if (string.Equals(_source, Text(value.Source), StringComparison.OrdinalIgnoreCase))
        {
            return Ignored;
        }

        var type = value.Type;
        if (Is(type, KnownEventTypes.TopicInvalidated))
        {
            background.HeardAll();
            return Ignored;
        }

        return value.Key is { } key
            ? background.Telling(key, changes: Is(type, KnownEventTypes.CacheSet) || Is(type, KnownEventTypes.CacheRemoved) || ChangesMetadata(value))
            : Ignored;
    }

    private void HeardAll() => background.HeardAll();

    private void Losing() => background.Losing();

    private void Lost() => background.Lost();

    private void Told(ICacheEvent value, long telling)
    {
        if (telling != Ignored && value.Key is { } key)
        {
            background.Told(key, telling);
        }
    }

    /// <summary>The topic ended: events published on it again are heard only once a read or a write watches it again.</summary>
    private void Ended(Watcher watcher)
    {
        _watched.TryRemove(new KeyValuePair<TopicKey, Watcher>(watcher.Topic, watcher));
        watcher.End();
        background.HeardAll();
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Could not watch topic {Topic} for peers' writes; a read or a write racing one may keep the older value until it expires locally. Tried again on a read or a write after the retry delay.")]
    private partial void LogWatchFailed(Exception ex, TopicKey topic);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Could not watch topic {Topic} for peers' writes again.")]
    private partial void LogWatchStillFailing(Exception ex, TopicKey topic);

    /// <summary>The guard's subscription to one topic.</summary>
    /// <param name="again">The topic could not be watched before.</param>
    private sealed class Watcher(PeerWriteGuard guard, TopicKey topic, bool again) : IFirstObserver<ICacheEvent>, IMissedEventsObserver
    {
        private IDisposable? _subscription;
        private int _started;
        private int _ended;
        private long _failedAt;
        private volatile bool _failed;
        private volatile bool _attached;

        public TopicKey Topic => topic;

        public bool Again => again;

        /// <summary>Subscribed, or failed too recently to try again; not while it subscribes.</summary>
        public bool Covers(TimeProvider clock) => _attached || (_failed && !Expired(clock));

        /// <summary>Failed long enough ago to try again.</summary>
        public bool Expired(TimeProvider clock) => _failed && clock.GetElapsedTime(Volatile.Read(ref _failedAt)) >= RetryDelay;

        /// <summary>True for the one caller that is to subscribe it.</summary>
        public bool TryStart() => Interlocked.Exchange(ref _started, 1) == 0;

        public void Fail(long at)
        {
            Volatile.Write(ref _failedAt, at);
            _failed = true;
        }

        public void Attach(IDisposable subscription)
        {
            // A full fence, as in End: one of the two sees the other's write.
            Interlocked.Exchange(ref _subscription, subscription);
            if (Volatile.Read(ref _ended) != 0)
            {
                Interlocked.Exchange(ref _subscription, null)?.Dispose();
                return;
            }

            _attached = true;
        }

        public void End()
        {
            // A subscription still queued is not made.
            Interlocked.Exchange(ref _started, 1);
            Interlocked.Exchange(ref _ended, 1);
            Interlocked.Exchange(ref _subscription, null)?.Dispose();
        }

        // From a topic that tells its observers once, in any order.
        public void OnNext(ICacheEvent value) => guard.Telling(value);

        public void OnEventsMissed(MissedEventsReason reason) => guard.HeardAll();

        public long Telling(ICacheEvent value) => guard.Telling(value);

        public void Told(ICacheEvent value, long telling) => guard.Told(value, telling);

        public void Losing(MissedEventsReason reason) => guard.Losing();

        public void Lost() => guard.Lost();

        public void OnError(Exception error) => guard.Ended(this);

        public void OnCompleted() => guard.Ended(this);
    }
}
