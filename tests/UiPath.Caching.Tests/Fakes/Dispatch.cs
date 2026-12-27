using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using UiPath.Caching.Tests.Broadcast;

namespace UiPath.Caching.Tests.Fakes;

/// <summary>Runs a test's code inside the real dispatch of a node's subject: once the observers of the event's key were looked up, before the first of them is told.</summary>
internal sealed class Dispatch(KeyedSubject<ICacheEvent> subject)
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);

    private readonly ConcurrentDictionary<string, byte> _keys = new(StringComparer.Ordinal);
    private Action? _telling;
    private Action? _subscribed;
    private ExceptionDispatchInfo? _failure;

    /// <summary>Runs once, on the dispatching thread, for an event of a key an entry of the node was held for, or for a loss.</summary>
    public Action? Telling
    {
        get => Volatile.Read(ref _telling);
        set => Volatile.Write(ref _telling, value);
    }

    /// <summary>A topic whose observers this dispatch tells.</summary>
    public ITopic<ICacheEvent> Topic()
    {
        var topic = Substitute.For<ITopic<ICacheEvent>>();
        topic.Subscribe(Arg.Any<IObserver<ICacheEvent>>()).Returns(call => Subscribe(call.Arg<IObserver<ICacheEvent>>()));
        return topic;
    }

    /// <summary>As an entry of the key held by a node: <see cref="Telling"/> runs for its events and for a loss.</summary>
    public void Hold(string key) => Subscribe(new Hook(key, static () => { }));

    public IDisposable Subscribe(IObserver<ICacheEvent> observer)
    {
        if (observer is not IKeyedObserver<ICacheEvent> keyed)
        {
            return subject.Subscribe(observer);
        }

        // Before the key's first token, so it is told before every token.
        if (_keys.TryAdd(keyed.Key, 0))
        {
            subject.Subscribe(new Hook(keyed.Key, () => Run(Interlocked.Exchange(ref _telling, null))));
        }

        var subscription = subject.Subscribe(observer);
        Run(Interlocked.Exchange(ref _subscribed, null));
        return subscription;
    }

    /// <summary>Asserts that <see cref="Telling"/> ran, and throws what it threw: the subject logs that and goes on.</summary>
    public void Ran()
    {
        Telling.Should().BeNull();
        _failure?.Throw();
    }

    /// <summary>Delivers an event of the node's one key while <paramref name="store"/> runs on another thread: the entry it makes subscribes its token after the lookup, and commits once the tokens looked up were told.</summary>
    /// <param name="before">Runs first, after the lookup too.</param>
    public async Task DeliverAsAnEntryCommits(Action store, Action deliver, Action? before = null)
    {
        using var subscribed = new ManualResetEventSlim();
        using var told = new ManualResetEventSlim();
        using var last = subject.Subscribe(new Hook(_keys.Keys.Single(), told.Set));
        Task? storing = null;
        Telling = () =>
        {
            before?.Invoke();
            Volatile.Write(ref _subscribed, () =>
            {
                subscribed.Set();
                told.Wait(Limit).Should().BeTrue();
            });
            storing = Task.Run(store);
            subscribed.Wait(Limit).Should().BeTrue();
        };

        deliver();

        Ran();
        await storing!;
        Ran();
    }

    private void Run(Action? hook)
    {
        try
        {
            hook?.Invoke();
        }
        catch (Exception ex)
        {
            _failure ??= ExceptionDispatchInfo.Capture(ex);
        }
    }

    private sealed class Hook(string key, Action run) : IKeyedObserver<ICacheEvent>, IMissedEventsObserver
    {
        public string Key => key;

        public void OnNext(ICacheEvent value) => run();

        public void OnEventsMissed(MissedEventsReason reason) => run();

        public void OnError(Exception error)
        {
        }

        public void OnCompleted()
        {
        }
    }
}
