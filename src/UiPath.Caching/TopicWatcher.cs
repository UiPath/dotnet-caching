namespace UiPath.Caching;

/// <summary>An owner's subscription to one topic.</summary>
internal sealed class TopicWatcher(ITopicWatcherOwner owner, TopicKey topic) : ITopicObserver<ICacheEvent>, IMissedEventsObserver, IInvalidationEventObserver
{
    private IDisposable? _subscription;
    private int _ended;
    private long _failedAt;
    private volatile bool _failed;

    public TopicKey Topic => topic;

    public ITopicWatcherOwner Owner => owner;

    public string? Key => null;

    public bool Failed => _failed;

    /// <summary>The subscription was made, or could not be: no caller is still attaching it.</summary>
    public bool Settled => _failed || Volatile.Read(ref _subscription) is not null || Volatile.Read(ref _ended) != 0;

    /// <summary>Subscribed, or failed too recently to try again.</summary>
    public bool Covers(TimeProvider clock, TimeSpan retryDelay) => !_failed || clock.GetElapsedTime(Volatile.Read(ref _failedAt)) < retryDelay;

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
        }
    }

    public void End()
    {
        Interlocked.Exchange(ref _ended, 1);
        Interlocked.Exchange(ref _subscription, null)?.Dispose();
    }

    public void OnNext(ICacheEvent value)
    {
        if (string.Equals(value.Type, KnownEventTypes.TopicInvalidated, StringComparison.OrdinalIgnoreCase))
        {
            owner.Lost();
            owner.Invalidated(topic, value);
        }
        else
        {
            owner.Heard(value);
        }
    }

    public void OnEventsMissed(MissedEventsReason reason) => owner.Lost();

    public void OnError(Exception error) => owner.Ended(this);

    public void OnCompleted() => owner.Ended(this);
}
