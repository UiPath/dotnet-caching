using System.Collections.Concurrent;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Broadcast;

public class KeyedSubjectTests
{
    private readonly KeyedSubject<ICacheEvent> _sut = new(Microsoft.Extensions.Logging.Abstractions.NullLogger<KeyedSubject<ICacheEvent>>.Instance);

    [Fact]
    public void OnNext_dispatches_to_keyed_observer_matching_key()
    {
        var observer = new TestKeyedObserver("myKey");
        _sut.Subscribe(observer);

        var cacheEvent = CreateEvent("myKey");
        _sut.OnNext(cacheEvent);

        observer.Events.Should().ContainSingle().Which.Should().BeSameAs(cacheEvent);
    }

    [Fact]
    public void OnNext_does_not_dispatch_to_keyed_observer_with_different_key()
    {
        var observer = new TestKeyedObserver("keyA");
        _sut.Subscribe(observer);

        _sut.OnNext(CreateEvent("keyB"));

        observer.Events.Should().BeEmpty();
    }

    [Fact]
    public void OnNext_keyed_lookup_is_case_insensitive()
    {
        var observer = new TestKeyedObserver("MyKey");
        _sut.Subscribe(observer);

        var cacheEvent = CreateEvent("MYKEY");
        _sut.OnNext(cacheEvent);

        observer.Events.Should().ContainSingle();
    }

    [Fact]
    public void OnNext_dispatches_to_broadcast_observer_for_all_keys()
    {
        var broadcast = new TestBroadcastObserver();
        _sut.Subscribe(broadcast);

        var event1 = CreateEvent("key1");
        var event2 = CreateEvent("key2");
        _sut.OnNext(event1);
        _sut.OnNext(event2);

        broadcast.Events.Should().HaveCount(2);
    }

    [Fact]
    public void OnNext_dispatches_to_both_keyed_and_broadcast_observers()
    {
        var keyed = new TestKeyedObserver("key1");
        var broadcast = new TestBroadcastObserver();
        _sut.Subscribe(keyed);
        _sut.Subscribe(broadcast);

        var cacheEvent = CreateEvent("key1");
        _sut.OnNext(cacheEvent);

        keyed.Events.Should().ContainSingle();
        broadcast.Events.Should().ContainSingle();
    }

    [Fact]
    public void OnNext_with_null_key_dispatches_only_to_broadcast_observers()
    {
        var keyed = new TestKeyedObserver("key1");
        var broadcast = new TestBroadcastObserver();
        _sut.Subscribe(keyed);
        _sut.Subscribe(broadcast);

        var cacheEvent = CreateEvent(null);
        _sut.OnNext(cacheEvent);

        keyed.Events.Should().BeEmpty();
        broadcast.Events.Should().ContainSingle();
    }

    [Fact]
    public void OnNext_does_not_propagate_observer_exception()
    {
        _sut.Subscribe(new ThrowingKeyedObserver("key1"));

        Action act = () => _sut.OnNext(CreateEvent("key1"));

        act.Should().NotThrow();
    }

    [Fact]
    public void OnNext_continues_to_remaining_keyed_observers_when_one_throws()
    {
        var thrower = new ThrowingKeyedObserver("key1");
        var survivor = new TestKeyedObserver("key1");
        _sut.Subscribe(thrower);
        _sut.Subscribe(survivor);

        _sut.OnNext(CreateEvent("key1"));

        survivor.Events.Should().ContainSingle("sibling keyed observer must still receive the event when another throws");
    }

    [Fact]
    public void OnNext_continues_to_broadcast_observers_when_keyed_observer_throws()
    {
        var thrower = new ThrowingKeyedObserver("key1");
        var broadcast = new TestBroadcastObserver();
        _sut.Subscribe(thrower);
        _sut.Subscribe(broadcast);

        _sut.OnNext(CreateEvent("key1"));

        broadcast.Events.Should().ContainSingle("broadcast observer must still receive the event when a keyed observer throws");
    }

    [Fact]
    public void OnNext_continues_to_remaining_broadcast_observers_when_one_throws()
    {
        var thrower = new ThrowingBroadcastObserver();
        var survivor = new TestBroadcastObserver();
        _sut.Subscribe(thrower);
        _sut.Subscribe(survivor);

        _sut.OnNext(CreateEvent("key1"));

        survivor.Events.Should().ContainSingle("sibling broadcast observer must still receive the event when another throws");
    }

    [Fact]
    public void OnNext_logs_slow_observer_when_call_exceeds_threshold()
    {
        var logger = new RecordingLogger();
        var sut = new KeyedSubject<ICacheEvent>(logger, TimeSpan.FromMilliseconds(20));
        sut.Subscribe(new DelayingKeyedObserver("key1", TimeSpan.FromMilliseconds(80)));

        sut.OnNext(CreateEvent("key1"));

        logger.Records.Should().Contain(r => r.Contains("Slow observer") && r.Contains("OnNext"),
            "an observer slower than the threshold must trigger a slow-observer warning");
    }

    [Fact]
    public void OnNext_does_not_log_slow_observer_when_call_is_fast()
    {
        var logger = new RecordingLogger();
        var sut = new KeyedSubject<ICacheEvent>(logger, TimeSpan.FromMilliseconds(500));
        sut.Subscribe(new TestKeyedObserver("key1"));

        sut.OnNext(CreateEvent("key1"));

        logger.Records.Should().NotContain(r => r.Contains("Slow observer"),
            "a fast observer must not trigger the slow-observer warning");
    }

    [Fact]
    public void OnCompleted_completes_remaining_observers_when_one_throws()
    {
        var thrower = new ThrowingKeyedObserver("key1");
        var survivor = new TestKeyedObserver("key1");
        var broadcast = new TestBroadcastObserver();
        _sut.Subscribe(thrower);
        _sut.Subscribe(survivor);
        _sut.Subscribe(broadcast);

        Action act = () => _sut.OnCompleted();

        act.Should().NotThrow();
        survivor.Completed.Should().BeTrue();
        broadcast.Completed.Should().BeTrue();
    }

    [Fact]
    public void Unsubscribe_removes_keyed_observer()
    {
        var observer = new TestKeyedObserver("key1");
        var subscription = _sut.Subscribe(observer);

        subscription.Dispose();
        _sut.OnNext(CreateEvent("key1"));

        observer.Events.Should().BeEmpty();
    }

    [Fact]
    public void Unsubscribe_removes_broadcast_observer()
    {
        var observer = new TestBroadcastObserver();
        var subscription = _sut.Subscribe(observer);

        subscription.Dispose();
        _sut.OnNext(CreateEvent("key1"));

        observer.Events.Should().BeEmpty();
    }

    [Fact]
    public void OnCompleted_notifies_all_observers()
    {
        var keyed = new TestKeyedObserver("key1");
        var broadcast = new TestBroadcastObserver();
        _sut.Subscribe(keyed);
        _sut.Subscribe(broadcast);

        _sut.OnCompleted();

        keyed.Completed.Should().BeTrue();
        broadcast.Completed.Should().BeTrue();
    }

    [Fact]
    public void OnCompleted_prevents_further_dispatch()
    {
        var observer = new TestKeyedObserver("key1");
        _sut.Subscribe(observer);

        _sut.OnCompleted();
        _sut.OnNext(CreateEvent("key1"));

        observer.Events.Should().BeEmpty();
    }

    [Fact]
    public void Subscribe_after_completed_calls_OnCompleted_immediately()
    {
        _sut.OnCompleted();

        var observer = new TestKeyedObserver("key1");
        _sut.Subscribe(observer);

        observer.Completed.Should().BeTrue();
        observer.Events.Should().BeEmpty();
    }

    [Fact]
    public void Multiple_keyed_observers_with_same_key_all_receive_events()
    {
        var observer1 = new TestKeyedObserver("key1");
        var observer2 = new TestKeyedObserver("key1");
        _sut.Subscribe(observer1);
        _sut.Subscribe(observer2);

        _sut.OnNext(CreateEvent("key1"));

        observer1.Events.Should().ContainSingle();
        observer2.Events.Should().ContainSingle();
    }

    [Fact]
    public void Unsubscribe_one_keyed_observer_leaves_others_intact()
    {
        var observer1 = new TestKeyedObserver("key1");
        var observer2 = new TestKeyedObserver("key1");
        var sub1 = _sut.Subscribe(observer1);
        _sut.Subscribe(observer2);

        sub1.Dispose();
        _sut.OnNext(CreateEvent("key1"));

        observer1.Events.Should().BeEmpty();
        observer2.Events.Should().ContainSingle();
    }

    [Fact]
    public void A_key_s_observers_shrink_to_one_and_to_none()
    {
        var first = new TestKeyedObserver("key1");
        var second = new TestKeyedObserver("key1");
        var third = new TestKeyedObserver("key1");
        var sub1 = _sut.Subscribe(first);
        var sub2 = _sut.Subscribe(second);
        var sub3 = _sut.Subscribe(third);

        sub2.Dispose();
        sub1.Dispose();
        _sut.OnNext(CreateEvent("key1"));
        _sut.Invalidate(MissedEventsReason.Lost);
        sub3.Dispose();
        _sut.OnNext(CreateEvent("key1"));
        var again = new TestKeyedObserver("key1");
        _sut.Subscribe(again);
        _sut.OnNext(CreateEvent("key1"));

        first.Events.Should().BeEmpty();
        second.Events.Should().BeEmpty();
        third.Events.Should().ContainSingle();
        third.Invalidations.Should().Be(1);
        again.Events.Should().ContainSingle();
    }

    [Fact]
    public void Dispose_is_idempotent()
    {
        var observer = new TestKeyedObserver("key1");
        var subscription = _sut.Subscribe(observer);

        subscription.Dispose();
        subscription.Dispose(); // should not throw

        observer.Events.Should().BeEmpty();
    }

    [Fact]
    public async Task Concurrent_subscribe_unsubscribe_is_thread_safe()
    {
        const int iterations = 1000;
        var barrier = new Barrier(3);

        var ct = TestContext.Current.CancellationToken;
        var subscribeTask = OnDedicatedThread(() =>
        {
            barrier.SignalAndWait();
            var subs = new List<IDisposable>();
            for (var i = 0; i < iterations; i++)
            {
                subs.Add(_sut.Subscribe(new TestKeyedObserver($"key{i}")));
            }
            return subs;
        },
        ct);

        var dispatchTask = OnDedicatedThread(() =>
        {
            barrier.SignalAndWait();
            for (var i = 0; i < iterations; i++)
            {
                _sut.OnNext(CreateEvent($"key{i}"));
            }
        },
        ct);

        var unsubscribeTask = OnDedicatedThread(() =>
        {
            barrier.SignalAndWait();
            for (var i = 0; i < iterations; i++)
            {
                var sub = _sut.Subscribe(new TestKeyedObserver($"temp{i}"));
                sub.Dispose();
            }
        },
        ct);

        await Task.WhenAll(subscribeTask, dispatchTask, unsubscribeTask);

        (await subscribeTask).Should().HaveCount(iterations,
            "every concurrent Subscribe must return a live subscription, none lost to a racing dispatch or unsubscribe");
    }

    [Fact]
    public void Dispose_calls_OnCompleted()
    {
        var observer = new TestKeyedObserver("key1");
        _sut.Subscribe(observer);

        _sut.Dispose();

        observer.Completed.Should().BeTrue();
    }

    [Fact]
    public async Task Concurrent_subscribe_unsubscribe_on_same_key_does_not_lose_observers()
    {
        const int threadCount = 50;
        const int iterationsPerThread = 200;
        const string key = "contended-key";
        var barrier = new Barrier(threadCount);

        var survivors = new ConcurrentBag<(TestKeyedObserver observer, IDisposable subscription)>();

        var tasks = Enumerable.Range(0, threadCount).Select(_ => OnDedicatedThread(() =>
        {
            barrier.SignalAndWait();
            for (var i = 0; i < iterationsPerThread; i++)
            {
                var obs = new TestKeyedObserver(key);
                var sub = _sut.Subscribe(obs);
                sub.Dispose();
            }
            var final_obs = new TestKeyedObserver(key);
            var final_sub = _sut.Subscribe(final_obs);
            survivors.Add((final_obs, final_sub));
        },
        CancellationToken.None)).ToArray();

        await Task.WhenAll(tasks);

        var evt = CreateEvent(key);
        _sut.OnNext(evt);

        foreach (var (observer, subscription) in survivors)
        {
            observer.Events.Should().ContainSingle("every surviving observer must receive the event");
        }
    }

    [Fact]
    public async Task Unsubscribe_does_not_remove_other_observers_on_same_key()
    {
        const string key = "sentinel-key";
        const int churnIterations = 5000;

        var sentinel = new TestKeyedObserver(key);
        _sut.Subscribe(sentinel);

        var eventCount = 0;

        var ct = TestContext.Current.CancellationToken;
        var churnTask = Task.Run(() =>
        {
            for (var i = 0; i < churnIterations; i++)
            {
                var obs = new TestKeyedObserver(key);
                var sub = _sut.Subscribe(obs);
                sub.Dispose();
            }
        },
        ct);

        var dispatchTask = Task.Run(() =>
        {
            for (var i = 0; i < churnIterations; i++)
            {
                _sut.OnNext(CreateEvent(key));
                Interlocked.Increment(ref eventCount);
            }
        },
        ct);

        await Task.WhenAll(churnTask, dispatchTask);

        sentinel.Events.Should().HaveCount(eventCount,
            "sentinel observer must receive every event; " +
            "unsubscribe of other observers must not remove the shared inner dictionary");
    }

    [Fact]
    public async Task Concurrent_subscribe_and_dispatch_delivers_to_all_subscribed_observers()
    {
        const string key = "dispatch-key";
        const int preSubscribed = 100;
        const int eventCount = 500;

        var preObservers = Enumerable.Range(0, preSubscribed)
            .Select(_ =>
            {
                var obs = new TestKeyedObserver(key);
                _sut.Subscribe(obs);
                return obs;
            })
            .ToList();

        var barrier = new Barrier(2);

        var lateObservers = new ConcurrentBag<TestKeyedObserver>();
        var ct = TestContext.Current.CancellationToken;
        var lateTask = OnDedicatedThread(() =>
        {
            barrier.SignalAndWait();
            for (var i = 0; i < 50; i++)
            {
                var obs = new TestKeyedObserver(key);
                _sut.Subscribe(obs);
                lateObservers.Add(obs);
            }
        },
        ct);

        var dispatchTask = OnDedicatedThread(() =>
        {
            barrier.SignalAndWait();
            for (var i = 0; i < eventCount; i++)
            {
                _sut.OnNext(CreateEvent(key));
            }
        },
        ct);

        await Task.WhenAll(lateTask, dispatchTask);

        foreach (var obs in preObservers)
        {
            obs.Events.Should().HaveCount(eventCount,
                "pre-subscribed observers must receive every dispatched event");
        }
    }

    [Fact]
    public async Task High_volume_subscribe_unsubscribe_completes_without_error()
    {
        const int threadCount = 20;
        const int opsPerThread = 10_000;
        const int keyCount = 10;
        var barrier = new Barrier(threadCount);

        var tasks = Enumerable.Range(0, threadCount).Select(t => OnDedicatedThread(() =>
        {
            barrier.SignalAndWait();
            for (var i = 0; i < opsPerThread; i++)
            {
                var key = $"key{(t + i) % keyCount}";
                var obs = new NoOpKeyedObserver(key);
                var sub = _sut.Subscribe(obs);
                _sut.OnNext(CreateEvent(key));
                sub.Dispose();
            }
        },
        CancellationToken.None)).ToArray();

        await Task.WhenAll(tasks);

        tasks.Should().OnlyContain(t => t.IsCompletedSuccessfully,
            "no worker may fault under concurrent subscribe, dispatch and dispose");
    }

    [Fact]
    public void Invalidate_notifies_every_missed_events_observer_and_keeps_them_subscribed()
    {
        var keyed = new TestKeyedObserver("myKey");
        var broadcast = new TestBroadcastObserver();
        var plain = Substitute.For<IObserver<ICacheEvent>>();
        _sut.Subscribe(keyed);
        _sut.Subscribe(broadcast);
        _sut.Subscribe(plain);

        _sut.Invalidate(MissedEventsReason.Lost);
        _sut.OnNext(CreateEvent("myKey"));

        keyed.Invalidations.Should().Be(1);
        broadcast.Invalidations.Should().Be(1);
        plain.DidNotReceive().OnError(Arg.Any<Exception>());
        keyed.Events.Should().ContainSingle();
        keyed.Completed.Should().BeFalse();
    }

    [Fact]
    public void Invalidate_continues_past_an_observer_that_throws()
    {
        var keyed = new TestKeyedObserver("myKey");
        _sut.Subscribe(new ThrowingBroadcastObserver());
        _sut.Subscribe(keyed);

        _sut.Invalidate(MissedEventsReason.Lost);

        keyed.Invalidations.Should().Be(1);
    }

    [Fact]
    public async Task A_subscriber_racing_completion_is_completed_exactly_once()
    {
        for (var round = 0; round < 50; round++)
        {
            var sut = new KeyedSubject<ICacheEvent>(Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance);
            var observers = new ConcurrentBag<TestKeyedObserver>();
            using var start = new Barrier(5);
            void SubscribeMany()
            {
                start.SignalAndWait(TestContext.Current.CancellationToken);
                for (var i = 0; i < 20_000; i++)
                {
                    var observer = new TestKeyedObserver($"key{i % 16}");
                    observers.Add(observer);
                    sut.Subscribe(observer);
                }
            }

            var subscribers = Enumerable.Range(0, 4).Select(_ => OnDedicatedThread(SubscribeMany, TestContext.Current.CancellationToken)).ToArray();

            start.SignalAndWait(TestContext.Current.CancellationToken);
            Thread.SpinWait(20_000);
            sut.OnCompleted();
            await Task.WhenAll(subscribers);

            observers.Should().OnlyContain(o => o.Completions == 1, "round {0}: completion and a late subscriber may both see it, but only one completes it", round);
        }
    }

    [Fact]
    public void A_first_observer_hears_every_event_before_the_key_s_observers()
    {
        var order = new List<string>();
        _sut.Subscribe(new KeyedOrderObserver("keyed", order, "key1"));
        _sut.Subscribe(new OrderObserver("broadcast", order));
        _sut.Subscribe(new FirstObserver(order));

        _sut.OnNext(CreateEvent("key1"));
        _sut.OnNext(CreateEvent("key2"));

        order.Should().Equal("first", "keyed", "broadcast", "first", "broadcast");
    }

    [Fact]
    public void A_first_observer_hears_a_loss_before_the_key_s_observers()
    {
        var order = new List<string>();
        _sut.Subscribe(new KeyedOrderObserver("keyed", order, "key1"));
        _sut.Subscribe(new FirstObserver(order));

        _sut.Invalidate(MissedEventsReason.Lost);

        order.Should().Equal("first-missed", "keyed-missed");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_first_observer_is_told_again_after_the_others_whatever_they_throw(bool loss)
    {
        var order = new List<string>();
        _sut.Subscribe(new PairedObserver("a", order));
        _sut.Subscribe(new PairedObserver("b", order));
        _sut.Subscribe(new ThrowingKeyedObserver("key1"));
        _sut.Subscribe(new KeyedOrderObserver("keyed", order, "key1"));
        _sut.Subscribe(new OrderObserver("broadcast", order));

        Tell(loss);

        var told = loss ? "-missed" : string.Empty;
        order.Should().Equal("a+", "b+", "keyed" + told, "broadcast" + told, "a-", "b-");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_first_observer_is_told_again_when_what_another_threw_cannot_be_logged(bool loss)
    {
        var order = new List<string>();
        var sut = new KeyedSubject<ICacheEvent>(new ThrowingLogger());
        sut.Subscribe(new PairedObserver("a", order));
        sut.Subscribe(new ThrowingBroadcastObserver());

        var tell = () => Tell(loss, sut);

        tell.Should().Throw<InvalidOperationException>().WithMessage("boom on log");
        order.Should().Equal("a+", "a-");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_first_observer_that_throws_stops_no_other(bool loss)
    {
        var order = new List<string>();
        _sut.Subscribe(new PairedObserver("a", order) { Throws = true });
        _sut.Subscribe(new PairedObserver("b", order));
        _sut.Subscribe(new KeyedOrderObserver("keyed", order, "key1"));

        Tell(loss);

        order.Should().Equal("a+", "b+", loss ? "keyed-missed" : "keyed", loss ? "a-" : "a- unknown", "b-");
    }

    [Fact]
    public void A_first_observer_unsubscribed_or_completed_hears_nothing_more()
    {
        var order = new List<string>();
        var first = new FirstObserver(order);
        var subscription = _sut.Subscribe(first);
        var completed = new FirstObserver(order);
        _sut.Subscribe(completed);

        subscription.Dispose();
        _sut.OnNext(CreateEvent("key1"));
        order.Should().ContainSingle();
        _sut.OnCompleted();

        completed.Completions.Should().Be(1);
        first.Completions.Should().Be(0);
    }

    private static TestCacheEvent CreateEvent(string? key)
    {
        return new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:test"),
            Data = key != null ? new CacheEventData(key) : null,
        };
    }

    // Barrier participants on pool threads park the pool until it grows, starving every other test's timers and continuations.
    private static Task OnDedicatedThread(Action action, CancellationToken token) =>
        Task.Factory.StartNew(action, token, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private static Task<T> OnDedicatedThread<T>(Func<T> function, CancellationToken token) =>
        Task.Factory.StartNew(function, token, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private void Tell(bool loss, KeyedSubject<ICacheEvent>? to = null)
    {
        if (loss)
        {
            (to ?? _sut).Invalidate(MissedEventsReason.Lost);
        }
        else
        {
            (to ?? _sut).OnNext(CreateEvent("key1"));
        }
    }

    private sealed class TestKeyedObserver(string key) : IKeyedObserver<ICacheEvent>, IMissedEventsObserver
    {
        private int _completions;

        public string Key { get; } = key;
        public List<ICacheEvent> Events { get; } = [];
        public bool Completed { get; private set; }

        public int Invalidations { get; private set; }

        public int Completions => Volatile.Read(ref _completions);

        public void OnNext(ICacheEvent value) => Events.Add(value);
        public void OnError(Exception error) { }
        public void OnCompleted()
        {
            Completed = true;
            Interlocked.Increment(ref _completions);
        }

        public void OnEventsMissed(MissedEventsReason reason) => Invalidations++;
    }

    private sealed class TestBroadcastObserver : IObserver<ICacheEvent>, IMissedEventsObserver
    {
        public List<ICacheEvent> Events { get; } = [];
        public bool Completed { get; private set; }

        public int Invalidations { get; private set; }

        public void OnNext(ICacheEvent value) => Events.Add(value);
        public void OnError(Exception error) { }
        public void OnCompleted() => Completed = true;
        public void OnEventsMissed(MissedEventsReason reason) => Invalidations++;
    }

    private class OrderObserver(string name, List<string> order) : IObserver<ICacheEvent>, IMissedEventsObserver
    {
        private int _completions;

        public int Completions => _completions;

        public void OnNext(ICacheEvent value) => order.Add(name);
        public void OnError(Exception error) { }
        public void OnCompleted() => _completions++;
        public void OnEventsMissed(MissedEventsReason reason) => order.Add(name + "-missed");
    }

    private sealed class KeyedOrderObserver(string name, List<string> order, string key) : OrderObserver(name, order), IKeyedObserver<ICacheEvent>
    {
        public string Key => key;
    }

    private sealed class FirstObserver(List<string> order) : OrderObserver("first", order), IFirstObserver<ICacheEvent>
    {
    }

    private sealed class PairedObserver(string name, List<string> order) : IFirstObserver<ICacheEvent>
    {
        public bool Throws { get; init; }

        public void OnNext(ICacheEvent value) => Add(string.Empty);
        public void OnError(Exception error) { }
        public void OnCompleted() { }

        public long Telling(ICacheEvent value)
        {
            Add("+");
            return 7;
        }

        public void Told(ICacheEvent value, long telling) => Add(telling == IFirstObserver<ICacheEvent>.Unknown ? "- unknown" : "-");

        public void Losing(MissedEventsReason reason) => Add("+");

        public void Lost() => Add("-");

        private void Add(string step)
        {
            order.Add(name + step);
            if (Throws)
            {
                throw new InvalidOperationException("boom " + step);
            }
        }
    }

    private sealed class NoOpKeyedObserver(string key) : IKeyedObserver<ICacheEvent>
    {
        public string Key { get; } = key;
        public void OnNext(ICacheEvent value) { }
        public void OnError(Exception error) { }
        public void OnCompleted() { }
    }

    private sealed class ThrowingKeyedObserver(string key) : IKeyedObserver<ICacheEvent>
    {
        public string Key { get; } = key;
        public void OnNext(ICacheEvent value) => throw new InvalidOperationException("boom on next");
        public void OnError(Exception error) { }
        public void OnCompleted() => throw new InvalidOperationException("boom on completed");
    }

    private sealed class ThrowingBroadcastObserver : IObserver<ICacheEvent>, IMissedEventsObserver
    {
        public void OnNext(ICacheEvent value) => throw new InvalidOperationException("boom on next");
        public void OnError(Exception error) { }
        public void OnCompleted() => throw new InvalidOperationException("boom on completed");
        public void OnEventsMissed(MissedEventsReason reason) => throw new InvalidOperationException("boom on events missed");
    }

    private sealed class DelayingKeyedObserver(string key, TimeSpan delay) : IKeyedObserver<ICacheEvent>
    {
        public string Key { get; } = key;
        public void OnNext(ICacheEvent value) => Thread.Sleep(delay);
        public void OnError(Exception error) { }
        public void OnCompleted() { }
    }

    private sealed class RecordingLogger : Microsoft.Extensions.Logging.ILogger
    {
        public List<string> Records { get; } = [];

        public IDisposable BeginScope<TState>(TState state) where TState : notnull => NullScope.Instance;
        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;
        public void Log<TState>(
            Microsoft.Extensions.Logging.LogLevel logLevel,
            Microsoft.Extensions.Logging.EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            Records.Add(formatter(state, exception));
        }

        private sealed class NullScope : IDisposable
        {
            public static readonly NullScope Instance = new();
            public void Dispose() { }
        }
    }
}
