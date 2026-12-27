using Microsoft.Extensions.Logging.Abstractions;

namespace UiPath.Caching.Tests.Fakes;

/// <summary>A topic over the library's own subject, which tells its observers in the order the built-in topics promise. Events are handed to <see cref="Subject"/>.</summary>
internal sealed class OrderedTopic(string name = "topic") : ITopic<ICacheEvent>, IDetachableTopic<ICacheEvent>
{
    private readonly List<IObserver<ICacheEvent>> _joined = [];
    private readonly List<IObserver<ICacheEvent>> _left = [];

    public KeyedSubject<ICacheEvent> Subject { get; } = new(NullLogger.Instance);

    public TopicKey TopicKey { get; } = new(name);

    public EventHandler? OnDisposed { get; set; }

    /// <summary>When set, an observer is told a loss as it joins, as a topic tells one that joins while a loss is reported.</summary>
    public bool LosesWhileJoining { get; set; }

    /// <summary>Runs as the observer of all the entries joins, before the topic has it or refuses it.</summary>
    public Action? Joining { get; set; }

    /// <summary>Runs once the topic has the observer of all the entries, before the cache is told that it joined.</summary>
    public Action? Joined { get; set; }

    /// <summary>When set, the topic refuses the observer of all the entries, as one with a subject of another kind does.</summary>
    public bool Unordered { get; set; }

    /// <summary>How many times the topic was asked to take an observer of all the entries.</summary>
    public int Asked { get; private set; }

    /// <summary>The observers with no place that joined and have not left: the cache's one observer of all its entries is one.</summary>
    public IReadOnlyList<IObserver<ICacheEvent>> Sharing
    {
        get
        {
            lock (_joined)
            {
                return [.. _joined.Except(_left)];
            }
        }
    }

    /// <summary>How many change tokens are on the topic: each token joins it under its entry's key.</summary>
    public int Tokens { get; private set; }

    public IDisposable Subscribe(IObserver<ICacheEvent> observer)
    {
        var subscription = Subject.Subscribe(observer);
        if (LosesWhileJoining && observer is IMissedEventsObserver missed)
        {
            missed.OnEventsMissed(MissedEventsReason.Lost);
        }

        return subscription;
    }

    public bool TryAttach(ITopicObserver<ICacheEvent> observer)
    {
        Subject.Attach(observer);
        lock (_joined)
        {
            Tokens++;
        }

        return true;
    }

    public void Detach(ITopicObserver<ICacheEvent> observer)
    {
        Subject.Detach(observer);
        lock (_joined)
        {
            Tokens--;
        }
    }

    public IDisposable? SubscribeAfterKeys(IObserver<ICacheEvent> observer)
    {
        Asked++;
        Joining?.Invoke();
        if (Unordered)
        {
            return null;
        }

        lock (_joined)
        {
            _joined.Add(observer);
        }

        var subscription = Subject.SubscribeAfterKeys(observer);
        Joined?.Invoke();
        if (LosesWhileJoining && observer is IMissedEventsObserver missed)
        {
            missed.OnEventsMissed(MissedEventsReason.Lost);
        }

        return new Left(this, observer, subscription);
    }

    public ValueTask<bool> PublishAsync(ICacheEvent @event, CancellationToken token = default) => new(true);

    public void Dispose() => Subject.Dispose();

    private sealed class Left(OrderedTopic topic, IObserver<ICacheEvent> observer, IDisposable subscription) : IDisposable
    {
        public void Dispose()
        {
            subscription.Dispose();
            lock (topic._joined)
            {
                topic._left.Add(observer);
            }
        }
    }
}
