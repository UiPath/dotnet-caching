using Microsoft.Extensions.Logging.Abstractions;

namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>An in-process event bus: each node sees every event the other nodes publish, as the real topics do.</summary>
internal sealed class FakeBus
{
    private readonly List<(string Topic, Uri Node, IObserver<ICacheEvent> Observer, KeyedSubject<ICacheEvent> Subject)> _subscribers = [];

    // Publishes held together are released together, so they reach the bus from several threads.
    private readonly Lock _log = new();
    private int _published;
    private int _attempts;
    private int _failNext;

    public bool FailPublish { get; set; }

    /// <summary>What the topics report through <see cref="ITopicSubscriptionState"/>.</summary>
    public bool Subscribed { get; set; } = true;

    /// <summary>The name of one topic that reports itself unsubscribed whatever <see cref="Subscribed"/> says; null for none.</summary>
    public string? UnsubscribedTopic { get; set; }

    /// <summary>When set, a publish throws it, as a timeout does.</summary>
    public Exception? FailWith { get; set; }

    /// <summary>When set, a publish waits for it before it goes out, as a hung broker would.</summary>
    public TaskCompletionSource? Hold { get; set; }

    public int Published => Volatile.Read(ref _published);

    /// <summary>Subscriptions that are in place.</summary>
    public int Subscriptions => Snapshot().Length;

    /// <summary>When set, creating a topic throws it.</summary>
    public Exception? FailCreate { get; set; }

    /// <summary>Limits <see cref="FailCreate"/> to topics whose name contains this text.</summary>
    public string FailCreateFor { get; set; } = string.Empty;

    /// <summary>Publishes that reached the broker call, whether they were held, failed or went out.</summary>
    public int Attempts => Volatile.Read(ref _attempts);

    public Action? OnAttempt { get; set; }

    /// <summary>The next this many publishes report failure.</summary>
    public int FailNext
    {
        get => Volatile.Read(ref _failNext);
        set => Volatile.Write(ref _failNext, value);
    }

    /// <summary>Limits <see cref="FailNext"/> to topics whose name contains this text.</summary>
    public string FailNextFor { get; set; } = string.Empty;

    /// <summary>Runs at the moment of every publish, after the failure check.</summary>
    public Action<ICacheEvent>? OnPublish { get; set; }

    /// <summary>When set, the nodes made from now on run with broadcast off.</summary>
    public bool Off { get; set; }

    /// <summary>When set, takes each event on its way to a node, to deliver it later; null delivers inside the publish.</summary>
    public Action<ICacheEvent, Uri, Action>? Carry { get; set; }

    public List<ICacheEvent> Events { get; } = [];

    /// <summary>The topic of each event in <see cref="Events"/>, in the same order.</summary>
    public List<string> Topics { get; } = [];

    public ITopicProvider For(Uri node) => Off ? NullTopicProvider.Instance : new Provider(this, node);

    public void Gap(Uri node, MissedEventsReason reason)
    {
        foreach (var (_, subscriberNode, observer, _) in Snapshot())
        {
            if (subscriberNode == node && observer is IMissedEventsObserver missed)
            {
                missed.OnEventsMissed(reason);
            }
        }
    }

    private (string Topic, Uri Node, IObserver<ICacheEvent> Observer, KeyedSubject<ICacheEvent> Subject)[] Snapshot()
    {
        lock (_subscribers)
        {
            return [.. _subscribers];
        }
    }

    /// <summary>Takes one of the failures <see cref="FailNext"/> asks for; the check and the decrement are one step, so two publishes never take the same one.</summary>
    private bool TakeFailure()
    {
        while (true)
        {
            var pending = Volatile.Read(ref _failNext);
            if (pending <= 0)
            {
                return false;
            }

            if (Interlocked.CompareExchange(ref _failNext, pending - 1, pending) == pending)
            {
                return true;
            }
        }
    }

    private bool Publish(string topic, Uri from, ICacheEvent ev)
    {
        if (FailPublish)
        {
            return false;
        }

        if (topic.Contains(FailNextFor, StringComparison.Ordinal) && TakeFailure())
        {
            return false;
        }

        lock (_log)
        {
            Interlocked.Increment(ref _published);
            Events.Add(ev);
            Topics.Add(topic);
        }

        OnPublish?.Invoke(ev);
        // The library's own subject of each subscription delivers it: what an observer hears of a topic invalidation depends on it, and a copy of its rules here would drift.
        foreach (var (subscribedTopic, node, _, subject) in Snapshot())
        {
            if (subscribedTopic == topic && node != from)
            {
                if (Carry is { } carry)
                {
                    carry(ev, node, () => subject.OnNext(ev));
                }
                else
                {
                    subject.OnNext(ev);
                }
            }
        }

        return true;
    }

    private sealed class Provider(FakeBus bus, Uri node) : ITopicProvider
    {
        public string Name => "fake";

        public bool Enabled => true;

        public ICollection<TopicKey> Keys => [];

        public ITopic<ICacheEvent> Create(TopicKey topicKey) => bus.FailCreate is { } failure && topicKey.Name.Contains(bus.FailCreateFor, StringComparison.Ordinal) ? throw failure : new Topic(bus, node, topicKey);

        public void Remove(TopicKey topicKey)
        {
        }

        public void Dispose()
        {
        }
    }

    private sealed class Topic(FakeBus bus, Uri node, TopicKey key) : ITopic<ICacheEvent>, ITopicSubscriptionState
    {
        public bool IsSubscribed => bus.Subscribed && bus.UnsubscribedTopic != key.Name;

        public TopicKey TopicKey => key;

        public EventHandler? OnDisposed { get; set; }

        public IDisposable Subscribe(IObserver<ICacheEvent> observer)
        {
            // One subject per subscription, made once: a publish allocates none. The subscription is not disposed with it, which would complete the observer.
            var subject = new KeyedSubject<ICacheEvent>(NullLogger.Instance);
            subject.Subscribe(observer);
            var entry = (key.Name, node, observer, subject);
            lock (bus._subscribers)
            {
                bus._subscribers.Add(entry);
            }

            return new Unsubscribe(bus, entry);
        }

        public async ValueTask<bool> PublishAsync(ICacheEvent @event, CancellationToken token = default)
        {
            Interlocked.Increment(ref bus._attempts);
            bus.OnAttempt?.Invoke();
            if (bus.Hold is { } hold)
            {
                await hold.Task;
            }

            if (bus.FailWith is { } failure)
            {
                throw failure;
            }

            return bus.Publish(key.Name, node, @event);
        }

        public void Dispose()
        {
        }
    }

    private sealed class Unsubscribe(FakeBus bus, (string Topic, Uri Node, IObserver<ICacheEvent> Observer, KeyedSubject<ICacheEvent> Subject) entry) : IDisposable
    {
        public void Dispose()
        {
            lock (bus._subscribers)
            {
                bus._subscribers.Remove(entry);
            }
        }
    }
}
