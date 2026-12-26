using System.Collections.Concurrent;
using System.Reflection;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Broadcast;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

public class PeerWriteGuardTests
{
    private const string Key = "k";

    private static readonly ManualTimeProvider Clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private static readonly TopicKey Topic = new("topic");

    private readonly BackgroundWrites _writes = new(0, TimeSpan.FromSeconds(5), "c", NullLogger.Instance, Substitute.For<ICachingTelemetryProvider>(), Clock);
    private readonly SteppedClock _clock = new();
    private readonly ITopicProvider _topics = Substitute.For<ITopicProvider>();
    private FakeTopic _current = new();

    public PeerWriteGuardTests() => _topics.Create(Arg.Any<TopicKey>()).Returns(_ => _current);

    [Fact]
    public void Watching_counts_changes_for_fills_without_ordering_writes()
    {
        using var guard = Guard();

        guard.Watch(Topic);

        _writes.Counting.Should().BeTrue();
        _writes.Active.Should().BeFalse();
    }

    [Fact]
    public void A_topic_that_completes_refuses_fills_in_flight_and_is_watched_again_once_made_again()
    {
        using var guard = Guard();
        var first = _current;
        guard.Watch(Topic);
        var mark = _writes.Mark(Key);

        first.Subject.OnCompleted();
        Refused(mark).Should().BeTrue("events published on the topic made again are not heard until the next read watches it");

        _current = new FakeTopic();
        guard.Watch(Topic);
        _current.Subscribes.Should().Be(1);
        mark = _writes.Mark(Key);
        _current.Subject.OnNext(Event(KnownEventTypes.CacheSet));
        Refused(mark).Should().BeTrue();
    }

    [Fact]
    public void A_failed_watch_is_tried_again_only_after_a_delay()
    {
        using var guard = Guard();
        _current.Throws = true;

        for (var i = 0; i < 5; i++)
        {
            guard.Watch(Topic);
        }

        _current.Subscribes.Should().Be(1);
        _writes.Mark(Key).Should().NotBe(BackgroundWrites.Untracked, "a failed attachment has ended too");
        _current.Throws = false;
        _clock.Advance(PeerWriteGuard.RetryDelay);
        guard.Watch(Topic);
        guard.Watch(Topic);

        _current.Subscribes.Should().Be(2);
        var mark = _writes.Mark(Key);
        _current.Subject.OnNext(Event(KnownEventTypes.CacheSet));
        Refused(mark).Should().BeTrue();
    }

    [Theory]
    [InlineData(KnownEventTypes.CacheSet, false, true)]
    [InlineData(KnownEventTypes.CacheRemoved, false, true)]
    [InlineData(KnownEventTypes.CacheRefreshed, false, false)]
    [InlineData(KnownEventTypes.CacheRefreshed, true, true)]
    public void A_peer_event_refuses_a_fill_when_it_may_change_what_the_read_found(string type, bool metadata, bool refused)
    {
        using var guard = Guard();
        guard.Watch(Topic);
        var mark = _writes.Mark(Key);

        _current.Subject.OnNext(Event(type, metadata: metadata));

        Refused(mark).Should().Be(refused);
    }

    [Fact]
    public void This_node_s_own_events_are_ignored()
    {
        using var guard = Guard();
        guard.Watch(Topic);
        var mark = _writes.Mark(Key);

        _current.Subject.OnNext(Event(KnownEventTypes.CacheSet, new Uri("URN:NODE:B")));

        Refused(mark).Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_node_with_no_source_uri_does_not_count_its_own_event_as_a_peers(bool shares)
    {
        var ct = TestContext.Current.CancellationToken;
        using var peers = new CachePeers { NoSourceUri = true, AutoDeliver = false, ListableLocal = shares };
        var node = peers.Add("a");
        await node.Cache.SetAsync(Key, "old", token: ct);
        await node.Cache.RemoveAsync<string>(Key, ct);
        var ownEvent = node.Published[^1];

        await node.Cache.GetOrAddAsync(
            Key,
            _ =>
            {
                peers.Deliver(node, ownEvent);
                return Task.FromResult<string?>("new");
            },
            token: ct);
        await node.Settled();

        peers.Store.Values.Should().ContainKey(Key, "the fill is refused only when a peer changed the key while it ran");
    }

    [Fact]
    public void Disposing_ends_the_subscriptions()
    {
        var guard = Guard();
        guard.Watch(Topic);

        guard.Dispose();
        var mark = _writes.Mark(Key);
        _current.Subject.OnNext(Event(KnownEventTypes.CacheSet));

        Refused(mark).Should().BeFalse();
        guard.Watch(Topic);
        _current.Subscribes.Should().Be(1);
    }

    [Fact]
    public void A_peers_write_or_removal_of_a_key_supersedes_only_the_fill_of_that_key()
    {
        using var guard = Guard();
        guard.Watch(Topic);
        var held = _writes.BeginFill(Key);
        var other = _writes.BeginFill("other");

        _current.Subject.OnNext(Event(KnownEventTypes.CacheRemoved));

        _writes.FillIntact(Key, held).Should().BeFalse();
        _writes.FillIntact("other", other).Should().BeTrue();
    }

    [Fact]
    public void A_peers_invalidation_of_the_topic_supersedes_every_fill_in_progress()
    {
        using var guard = Guard();
        guard.Watch(Topic);
        var held = _writes.BeginFill(Key);
        var other = _writes.BeginFill("other");

        _current.Subject.OnNext(Event(KnownEventTypes.TopicInvalidated));

        _writes.FillIntact(Key, held).Should().BeFalse();
        _writes.FillIntact("other", other).Should().BeFalse();
    }

    [Fact]
    public void Events_that_were_not_heard_supersede_every_fill_in_progress()
    {
        using var guard = Guard();
        guard.Watch(Topic);
        var held = _writes.BeginFill(Key);
        var other = _writes.BeginFill("other");

        _current.Subject.Invalidate(MissedEventsReason.Lost);

        _writes.FillIntact(Key, held).Should().BeFalse();
        _writes.FillIntact("other", other).Should().BeFalse();
    }

    [Fact]
    public void An_event_this_node_published_leaves_a_fill_in_progress_intact()
    {
        using var guard = Guard();
        guard.Watch(Topic);
        var held = _writes.BeginFill(Key);

        _current.Subject.OnNext(Event(KnownEventTypes.CacheSet, new Uri("urn:node:b")));

        _writes.FillIntact(Key, held).Should().BeTrue();
    }

    [Fact]
    public void A_topic_that_is_slow_to_attach_holds_back_neither_another_topic_nor_a_second_caller_of_its_own()
    {
        using var guard = Guard();
        var (slow, quick) = (new FakeTopic(), new FakeTopic());
        _topics.Create(Topic).Returns(slow);
        _topics.Create(new TopicKey("quick")).Returns(quick);
        slow.Subscribing = () =>
        {
            var others = new Thread(() =>
            {
                guard.Watch(new TopicKey("quick"));
                guard.Watch(Topic);
            }) { IsBackground = true };
            others.Start();
            others.Join(TimeSpan.FromSeconds(10)).Should().BeTrue("nobody waits for another topic's attachment");
            _writes.Mark(Key).Should().Be(BackgroundWrites.Untracked, "one topic is still not heard");
        };

        guard.Watch(Topic);

        slow.Subscribing.Should().BeNull();
        slow.Subscribes.Should().Be(1);
        quick.Subscribes.Should().Be(1);
        _writes.Mark(Key).Should().NotBe(BackgroundWrites.Untracked);
    }

    [Fact]
    public void Two_first_callers_of_a_topic_subscribe_once()
    {
        using var guard = Guard();
        var gate = (Lock)typeof(PeerWriteGuard).GetField("_gate", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(guard)!;
        var callers = Enumerable.Range(0, 2).Select(_ => new Thread(() => guard.Watch(Topic)) { IsBackground = true }).ToList();
        lock (gate)
        {
            callers.ForEach(caller => caller.Start());
            SpinUntilWaiting(callers);
        }

        callers.TrueForAll(caller => caller.Join(TimeSpan.FromSeconds(10))).Should().BeTrue();
        _current.Subscribes.Should().Be(1);
    }

    [Fact]
    public void Disposing_while_a_topic_is_attached_leaves_no_subscription()
    {
        var guard = Guard();
        _current.Subscribing = () =>
        {
            var disposer = new Thread(guard.Dispose) { IsBackground = true };
            disposer.Start();
            disposer.Join(TimeSpan.FromSeconds(10)).Should().BeTrue("the disposal does not wait for the attachment");
        };

        guard.Watch(Topic);

        _current.Subscribing.Should().BeNull();
        _current.Ended.Should().Be(1);
        guard.Watch(Topic);
        _current.Subscribes.Should().Be(1);
    }

    [Fact]
    public void Nothing_is_kept_from_before_a_caller_can_find_the_topic_watched()
    {
        using var guard = Guard();
        guard.Watch(new TopicKey("first"));
        var marks = new List<long>();
        var field = typeof(PeerWriteGuard).GetField("_watched", BindingFlags.Instance | BindingFlags.NonPublic)!;
        field.SetValue(guard, new ConcurrentDictionary<TopicKey, TopicWatcher>(new Looks(() => marks.Add(_writes.Mark(Key)))));
        var seen = 0;
        _current.Subscribing = () => seen = marks.Count;

        guard.Watch(Topic);

        marks[0].Should().NotBe(BackgroundWrites.Untracked);
        marks[seen - 1].Should().Be(BackgroundWrites.Untracked, "the watcher was added last before the subscription");
    }

    private static TestCacheEvent Event(string type, Uri? source = null, bool metadata = false) => new()
    {
        Id = Guid.NewGuid().ToString(),
        Type = type,
        Source = source ?? new Uri("urn:node:a"),
        Data = new CacheEventData(Key)
        {
            Properties = metadata ? new Dictionary<string, object?> { [KnownFieldNames.MetadataKey] = null } : new Dictionary<string, object?> { [KnownFieldNames.ExpirationKey] = Clock.GetUtcNow() },
        },
    };

    private static void SpinUntilWaiting(List<Thread> threads)
    {
        for (var look = 0; look < 5_000_000 && !threads.TrueForAll(thread => (thread.ThreadState & ThreadState.WaitSleepJoin) != 0); look++)
        {
            Thread.Yield();
        }
    }

    private PeerWriteGuard Guard() => new(_writes, _topics, new Uri("urn:node:b"), _clock, NullLogger.Instance);

    private bool Refused(long mark) => _writes.Fill(Key, mark, 0, static _ => true) is null;

    private sealed class SteppedClock : TimeProvider
    {
        private long _ticks = TimeSpan.TicksPerDay;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => _ticks;

        public void Advance(TimeSpan by) => _ticks += by.Ticks;
    }

    private sealed class Looks(Action look) : IEqualityComparer<TopicKey>
    {
        public bool Equals(TopicKey x, TopicKey y) => x == y;

        public int GetHashCode(TopicKey obj)
        {
            look();
            return obj.GetHashCode();
        }
    }

    private sealed class FakeTopic : ITopic<ICacheEvent>
    {
        private int _subscribes;
        private int _ended;

        /// <summary>Runs once, on the subscribing thread, before the next observer is subscribed.</summary>
        public Action? Subscribing { get; set; }

        public int Ended => Volatile.Read(ref _ended);

        public KeyedSubject<ICacheEvent> Subject { get; } = new(NullLogger.Instance);

        public bool Throws { get; set; }

        public int Subscribes => Volatile.Read(ref _subscribes);

        public TopicKey TopicKey => Topic;

        public EventHandler? OnDisposed { get; set; }

        public IDisposable Subscribe(IObserver<ICacheEvent> observer)
        {
            Interlocked.Increment(ref _subscribes);
            if (Subscribing is { } subscribing)
            {
                Subscribing = null;
                subscribing();
            }

            return Throws ? throw new InvalidOperationException("subscribe failed") : new Subscription(this, Subject.Subscribe(observer));
        }

        public ValueTask<bool> PublishAsync(ICacheEvent @event, CancellationToken token = default) => new(true);

        public void Dispose()
        {
        }

        private sealed class Subscription(FakeTopic topic, IDisposable inner) : IDisposable
        {
            public void Dispose()
            {
                Interlocked.Increment(ref topic._ended);
                inner.Dispose();
            }
        }
    }
}
