using System.Collections.Concurrent;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Broadcast;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>A refresh event replaces the entry from inside the token's change callback, so a token that runs callbacks under the lock a registration takes deadlocks with a write committing the same key.</summary>
public class MemoryCacheSetterDeadlockTests
{
    private const string Key = "hot";

    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    private static readonly ManualTimeProvider Clock = new();

    private readonly MemoryCache _cache = new(new MemoryCacheOptions { Clock = new TimeProviderClock(Clock) });

    [Fact]
    public void A_refresh_event_for_an_entry_being_committed_does_not_deadlock_with_the_write()
    {
        var topic = new InlineTopic();
        var tokens = new HeldTokenFactory();
        var options = new InMemoryCacheOptions();
        var sut = new LocalMemorySetter(KnownCacheProviderNames.InMemoryRedis, tokens, new SingleTopicProvider(topic), _cache, NullLogger.Instance, Clock, options, options, NullTelemetryProvider.Instance);

        // Held inside the memory cache's registration, under the new entry's lock, until the event runs the refresh callback.
        var write = Start(() => Set(sut));
        tokens.Registering.Wait(Timeout, TestContext.Current.CancellationToken).Should().BeTrue();
        var dispatch = Start(() => topic.Publish(Refresh()));

        var finished = write.Join(Timeout) && dispatch.Join(Timeout);

        tokens.Notified.IsSet.Should().BeTrue("the event must reach the entry's token, or the test proves nothing");
        finished.Should().BeTrue("the write and the event must not wait for each other");
        _cache.TryGetValue(Key, out _).Should().BeTrue("the refresh keeps the value under its new expiry");
    }

    [Fact]
    public async Task A_refresh_event_before_the_setter_registers_leaves_no_entry()
    {
        var topic = new InlineTopic();
        var tokens = new RefreshedOnCreateTokenFactory(topic);
        var options = new InMemoryCacheOptions();
        var sut = new LocalMemorySetter(KnownCacheProviderNames.InMemoryRedis, tokens, new SingleTopicProvider(topic), _cache, NullLogger.Instance, Clock, options, options, NullTelemetryProvider.Instance);

        Set(sut);

        tokens.Created.Should().Be(2, "the late refresh rebuilds the entry, or the test proves nothing");
        _cache.TryGetValue(Key, out _).Should().BeFalse("the write that rebuilt it commits after, with a token already changed, and removes it");

        // The memory cache releases the token of an entry that left from a callback on the thread pool.
        var released = () => topic.Left.UntilAsync(() => topic.Live == 0, TestContext.Current.CancellationToken).WaitAsync(Timeout, TestContext.Current.CancellationToken);
        await released.Should().NotThrowAsync("neither token stays subscribed");
    }

    private static TestCacheEvent Refresh() => new()
    {
        Id = "1",
        Source = new Uri("urn:peer"),
        Type = "refresh",
        Data = new CacheEventData(Key, new Dictionary<string, object?> { ["_expiration_"] = Clock.GetUtcNow().AddMinutes(10) }),
    };

    private static Thread Start(Action action)
    {
        var thread = new Thread(() => action()) { IsBackground = true };
        thread.Start();
        return thread;
    }

    private static void Set(LocalMemorySetter sut) =>
        sut.Set(
            new CacheEntryOptions { CacheKey = Key, TopicKey = "t", Expiration = Clock.GetUtcNow().AddMinutes(5) },
            new TestCacheEntry<int> { Value = 1 },
            typeof(int),
            maxExpiration: null);

    /// <summary>Real tokens, the first of them stopped inside the memory cache's registration.</summary>
    private sealed class HeldTokenFactory : IChangeTokenFactory
    {
        private readonly ChangeTokenFactory<byte[]> _inner = new(Options.Create(new CacheOptions()), Substitute.For<ISerializerProxy<byte[]>>(), NullLoggerFactory.Instance, NullTelemetryProvider.Instance);

        private int _created;

        public ManualResetEventSlim Registering { get; } = new();

        public ManualResetEventSlim Notified { get; } = new();

        public ICacheChangeToken Create(string token, ITopic<ICacheEvent> topic, string cacheName, Type entryType)
        {
            var created = _inner.Create(token, topic, cacheName, entryType);
            return Interlocked.Increment(ref _created) == 1 ? new HeldToken(this, created) : created;
        }
    }

    /// <summary>The first token changes between its subscription and its registrations.</summary>
    private sealed class RefreshedOnCreateTokenFactory(InlineTopic events) : IChangeTokenFactory
    {
        private readonly ChangeTokenFactory<byte[]> _inner = new(Options.Create(new CacheOptions()), Substitute.For<ISerializerProxy<byte[]>>(), NullLoggerFactory.Instance, NullTelemetryProvider.Instance);

        public int Created { get; private set; }

        public ICacheChangeToken Create(string token, ITopic<ICacheEvent> topic, string cacheName, Type entryType)
        {
            var created = _inner.Create(token, topic, cacheName, entryType);
            if (++Created == 1)
            {
                events.Publish(Refresh());
            }

            return created;
        }
    }

    private sealed class HeldToken(HeldTokenFactory owner, ICacheChangeToken inner) : ICacheChangeToken, IDisposable
    {
        private int _registrations;

        public IDictionary<string, string?>? Metadata => inner.Metadata;

        public bool MetadataHasChanged => inner.MetadataHasChanged;

        public DateTimeOffset? Expiration => inner.Expiration;

        public string? TransportId => inner.TransportId;

        public bool HasChanged => inner.HasChanged;

        public bool ActiveChangeCallbacks => inner.ActiveChangeCallbacks;

        public IDisposable RegisterChangeCallback(Action<object?> callback, object? state)
        {
            // The setter registers first, to refresh the entry; the memory cache second, under the entry's lock.
            if (Interlocked.Increment(ref _registrations) == 1)
            {
                return inner.RegisterChangeCallback(
                    s =>
                    {
                        owner.Notified.Set();
                        callback(s);
                    },
                    state);
            }

            owner.Registering.Set();
            owner.Notified.Wait(Timeout);
            return inner.RegisterChangeCallback(callback, state);
        }

        public void Dispose() => (inner as IDisposable)?.Dispose();
    }

    private sealed class InlineTopic : ITopic<ICacheEvent>
    {
        private readonly ConcurrentDictionary<IObserver<ICacheEvent>, byte> _observers = new();

        public int Live => _observers.Count;

        /// <summary>Told after each subscription that ends.</summary>
        public TestSignal Left { get; } = new();

        public TopicKey TopicKey => "t";

        public EventHandler? OnDisposed { get; set; }

        public IDisposable Subscribe(IObserver<ICacheEvent> observer)
        {
            _observers[observer] = 0;
            return new Subscription(this, observer);
        }

        public void Publish(ICacheEvent @event)
        {
            foreach (var observer in _observers.Keys)
            {
                observer.OnNext(@event);
            }
        }

        public ValueTask<bool> PublishAsync(ICacheEvent @event, CancellationToken token = default) => new(true);

        public void Dispose()
        {
        }

        private sealed class Subscription(InlineTopic topic, IObserver<ICacheEvent> observer) : IDisposable
        {
            public void Dispose()
            {
                topic._observers.TryRemove(observer, out _);
                topic.Left.Pulse();
            }
        }
    }

    private sealed class SingleTopicProvider(ITopic<ICacheEvent> topic) : ITopicProvider
    {
        public string Name => "test";

        public bool Enabled => true;

        public ICollection<TopicKey> Keys => [topic.TopicKey];

        public ITopic<ICacheEvent> Create(TopicKey topicKey) => topic;

        public void Remove(TopicKey topicKey)
        {
        }

        public void Dispose()
        {
        }
    }
}
