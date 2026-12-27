using System.Runtime.CompilerServices;
using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>
/// A cache over a shared tier keeps one observer on a topic for all its entries, in place of a change token per entry.
/// Each test tells an event at one moment of a store and reads what the local tier holds after it.
/// </summary>
public sealed class SharedTopicObserverTests : IDisposable
{
    private static readonly Uri Self = new("urn:node:self");
    private static readonly Uri Peer = new("urn:node:peer");

    private readonly StillClock _clock = new();
    private readonly OrderedTopic _topic = new();
    private readonly OrderedTopic _other = new("other");
    private readonly Sizes _sizes = new();
    private readonly ISharedTier _tier = Substitute.For<ISharedTier>();
    private readonly ITopicProvider _topics = Substitute.For<ITopicProvider>();
    private readonly List<string> _repeated = [];
    private readonly List<(string Name, ICacheEntry Entry)> _dropped = [];
    private readonly List<RefreshMetadataState> _handed = [];
    private readonly List<RefreshMetadataState> _changed = [];
    private readonly InMemoryRedisCacheOptions _options;
    private readonly IMemoryCache _local;

    private ITopic<ICacheEvent> _current;
    private Action? _beforeStore;
    private bool _keepsOverGaps;

    public SharedTopicObserverTests()
    {
        _options = new InMemoryRedisCacheOptions { SizeLimit = 1_000_000, SizeProvider = _sizes };
        _local = new MemoryCacheFactory(_clock, NullLoggerFactory.Instance).Get(_options);
        _current = _topic;
        _topics.Create(Arg.Any<TopicKey>()).Returns(call =>
        {
            Interlocked.Exchange(ref _beforeStore, null)?.Invoke();
            return call.Arg<TopicKey>().Name == _other.TopicKey.Name ? _other : _current;
        });
    }

    private LocalMemorySetter Sut => field ??= Setter();

    public void Dispose()
    {
        _local.Dispose();
        _topic.Dispose();
        _other.Dispose();
    }

    [Fact]
    public void Entries_take_no_token_and_the_cache_joins_the_topic_once()
    {
        var removed = Store("a", "1");
        Store("b", "2");
        Store("c", "3");

        _topic.Tokens.Should().Be(0);
        _topic.Sharing.Should().ContainSingle();

        _topic.Subject.OnNext(Removal("a"));

        Read("a").Should().BeNull();
        Read("b").Should().Be("2");
        Read("c").Should().Be("3");
        _tier.Received(1).Invalidated(new CacheKey("a"));
        _repeated.Should().Equal("a");
        _dropped.Should().Equal(("a", removed));
        ((ILocalEntry)removed).TokenChanged.Should().BeTrue();
    }

    [Theory]
    [InlineData(KnownEventTypes.CacheRemoved, true)]
    [InlineData(KnownEventTypes.CacheRemoved, false)]
    [InlineData(KnownEventTypes.CacheSet, true)]
    [InlineData(KnownEventTypes.CacheRefreshed, true)]
    public void An_event_told_before_the_entry_is_committed_leaves_no_entry(string type, bool joinedBefore)
    {
        if (joinedBefore)
        {
            Store("warm", "w");
        }

        // The store has read its generation and has not committed.
        _sizes.Measuring = () => _topic.Subject.OnNext(Event(type, "k"));

        var entry = Store("k", "old");

        Read("k").Should().BeNull();
        _topic.Tokens.Should().Be(0);
        _tier.Received(1).Invalidated(new CacheKey("k"));
        _repeated.Should().Equal("k");
        _dropped.Should().Equal(("k", entry));
        ((ILocalEntry)entry).TokenChanged.Should().BeTrue();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_store_that_an_event_overtook_never_puts_its_value_under_the_key(bool lost)
    {
        Store("warm", "w");

        // What the key holds says how it left: replaced when the store was committed over it, removed when the store was dropped before its commit.
        var left = new TaskCompletionSource<EvictionReason>(TaskCreationOptions.RunContinuationsAsynchronously);
        using (var prior = _local.CreateEntry("k"))
        {
            prior.Value = new object();
            prior.Size = 1;
            prior.RegisterPostEvictionCallback((_, _, reason, _) => left.TrySetResult(reason));
        }

        _sizes.Measuring = () =>
        {
            if (lost)
            {
                _topic.Subject.Invalidate(MissedEventsReason.Lost);
            }
            else
            {
                _topic.Subject.OnNext(Removal("k"));
            }
        };

        Store("k", "old");

        // A value committed and taken out right after would be served to a reader in between, after the removal was applied.
        (await left.Task.WaitAsync(TestContext.Current.CancellationToken)).Should().Be(EvictionReason.Removed);
        Read("k").Should().BeNull();
    }

    [Fact]
    public void An_event_told_before_the_store_reads_its_generation_keeps_the_entry()
    {
        Store("warm", "w");

        // The event was told before the store began: a token of the entry's own would have joined the topic after it.
        _beforeStore = () => _topic.Subject.OnNext(Removal("k"));

        Store("k", "new");

        Read("k").Should().Be("new");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_event_told_while_the_entry_is_committed_waits_for_the_commit_and_takes_the_entry_out(bool lost)
    {
        Store("warm", "w");
        var cancellation = TestContext.Current.CancellationToken;
        var probe = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Thread? teller = null;
        Task? told = null;
        var waited = false;

        // The memory cache reads the clock inside the commit, which runs under the stripe's lock after the generation was checked.
        // Armed from inside the store, so the commit's read is the next one.
        _sizes.Measuring = () => _clock.Reading = () =>
        {
            told = Task.Factory.StartNew(
                () =>
                {
                    teller = Thread.CurrentThread;
                    probe.SetResult();
                    if (lost)
                    {
                        _topic.Subject.Invalidate(MissedEventsReason.Lost);
                    }
                    else
                    {
                        _topic.Subject.OnNext(Removal("k"));
                    }
                },
                cancellation,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default);
            probe.Task.Wait(cancellation);

            // The teller either finishes, which it must not while the commit holds the lock, or waits for the lock. No clock decides it: this thread gives up the processor until one of the two is true.
            while (!told.IsCompleted && (teller!.ThreadState & ThreadState.WaitSleepJoin) == 0)
            {
                cancellation.ThrowIfCancellationRequested();
                Thread.Yield();
            }

            waited = !told.IsCompleted;
        };

        Store("k", "old");
        await told!.WaitAsync(cancellation);

        waited.Should().BeTrue("the observer passes the lock the commit holds before it is done, or a reader could be served the entry after that");
        Read("k").Should().BeNull();
    }

    [Fact]
    public void An_event_told_on_the_storing_thread_from_inside_the_commit_leaves_no_entry()
    {
        Store("warm", "w");
        var older = Store("k", "older");

        // The memory cache reads the clock inside the commit, after the generation was checked. The lock lets its own thread in, so nothing makes this event wait.
        _sizes.Measuring = () => _clock.Reading = () => _topic.Subject.OnNext(Removal("k"));

        var entry = Store("k", "old");

        // The entry the key held heard the event, and the one being committed heard it too, as each would have with a token of its own.
        Read("k").Should().BeNull();
        _tier.Received(2).Invalidated(new CacheKey("k"));
        _dropped.Should().Equal(("k", older), ("k", entry));
    }

    [Fact]
    public void An_event_told_after_the_store_takes_the_entry_out()
    {
        var entry = Store("k", "old");

        _topic.Subject.OnNext(Event(KnownEventTypes.CacheRefreshed, "k"));

        Read("k").Should().BeNull();
        _dropped.Should().Equal(("k", entry));
    }

    [Fact]
    public void The_removal_of_an_entry_never_takes_out_the_entry_stored_after_it()
    {
        Store("k", "old");
        var stored = false;

        // Told by the old entry's token before it changes: a store that begins here began after the event.
        _tier.When(tier => tier.Invalidated(Arg.Any<CacheKey>())).Do(_ =>
        {
            if (!stored)
            {
                stored = true;
                Store("k", "new");
            }
        });

        _topic.Subject.OnNext(Removal("k"));

        stored.Should().BeTrue();
        Read("k").Should().Be("new");
    }

    [Fact]
    public async Task A_store_with_a_token_of_its_own_waits_for_the_removal_of_the_entry_before_it()
    {
        var cancellation = TestContext.Current.CancellationToken;
        Store("k", "old");

        // Registered by its first store, so its next one takes a token.
        var item = Store("first", "new");
        Thread? storer = null;
        Task? stored = null;
        var waited = false;

        InsideTheRemoval(() =>
        {
            _beforeStore = () => Volatile.Write(ref storer, Thread.CurrentThread);
            stored = Task.Factory.StartNew(() => Sut.Set(OptionsOf("k"), item, typeof(string), null), cancellation, TaskCreationOptions.LongRunning, TaskScheduler.Default);

            // No clock decides it: this thread gives up the processor until the store waits for the lock, or is done.
            while (!stored.IsCompleted && ((Volatile.Read(ref storer)?.ThreadState ?? ThreadState.Unstarted) & ThreadState.WaitSleepJoin) == 0)
            {
                cancellation.ThrowIfCancellationRequested();
                Thread.Yield();
            }

            waited = !stored.IsCompleted;
        });

        _topic.Subject.OnNext(Removal("k"));
        await stored!.WaitAsync(cancellation);

        waited.Should().BeTrue("a store committed between the removal's look at the key and the removal itself would leave with the older entry");
        Read("k").Should().Be("new");
        _topic.Tokens.Should().Be(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void An_entry_that_an_event_or_a_loss_takes_out_is_marked_before_it_leaves(bool lost)
    {
        var entry = Store("k", "v");
        bool? marked = null;
        InsideTheRemoval(() => marked = ((ILocalEntry)entry).TokenChanged);

        if (lost)
        {
            _topic.Subject.Invalidate(MissedEventsReason.Lost);
        }
        else
        {
            _topic.Subject.OnNext(Removal("k"));
        }

        marked.Should().BeTrue("a fail-safe keep that runs once the entry left reads the mark");
        Read("k").Should().BeNull();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void An_entry_stored_under_two_keys_leaves_each_of_them(bool lost)
    {
        var target = new PeerRefreshTarget(Substitute.For<IPeerRefreshReader>(), new CachePolicy());
        var entry = Store("a", "v", refresh: target);
        Sut.Set(OptionsOf("b"), entry, typeof(string), null, target).Should().BeTrue();

        // Handed to the refresh, so the entry stays, with the state of an event for its second key.
        _topic.Subject.OnNext(Event(KnownEventTypes.CacheSet, "b"));
        Read("a").Should().Be("v");
        Read("b").Should().Be("v");
        _tier.ClearReceivedCalls();
        _repeated.Clear();
        string? noted = null;
        _tier.When(tier => tier.Invalidated(new CacheKey("a"))).Do(_ => noted = Read("a"));

        if (lost)
        {
            _topic.Subject.Invalidate(MissedEventsReason.Lost);
            Read("b").Should().BeNull();
            _tier.Received().InvalidatedAll();
        }
        else
        {
            _topic.Subject.OnNext(Removal("a"));
            Read("b").Should().Be("v");
            _tier.Received(1).Invalidated(new CacheKey("a"));
            _repeated.Should().Equal("a");
            noted.Should().Be("v", "a reader that misses the entry before the tier has the note may refill the key from a replica that is behind");
        }

        Read("a").Should().BeNull();
        _dropped.Should().Contain(("a", entry));
    }

    [Fact]
    public void An_event_told_after_the_old_entry_left_and_before_the_new_one_is_committed_leaves_no_entry()
    {
        Store("k", "old");
        _sizes.Measuring = () =>
        {
            // The old entry is evicted, so the event finds no entry under the key.
            _local.Remove("k");
            _topic.Subject.OnNext(Removal("k"));
        };

        Store("k", "new");

        Read("k").Should().BeNull();
    }

    [Fact]
    public void An_event_told_while_an_entry_replaces_another_leaves_neither()
    {
        Store("k", "old");
        _sizes.Measuring = () => _topic.Subject.OnNext(Removal("k"));

        Store("k", "new");

        Read("k").Should().BeNull();
    }

    [Fact]
    public void An_item_stored_twice_takes_a_token_for_its_second_store()
    {
        var entry = Store("k", "v");
        _topic.Tokens.Should().Be(0);

        Sut.Set(OptionsOf("k"), entry, typeof(string), null).Should().BeTrue();

        _topic.Tokens.Should().Be(1);
        _topic.Subject.OnNext(Removal("k"));
        Read("k").Should().BeNull();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Lost_events_expire_every_entry_of_the_topic(bool carried)
    {
        var a = Store("a", "1");
        var b = Store("b", "2");
        Store("c", "3", _other.TopicKey);

        if (carried)
        {
            _topic.Subject.OnNext(new CacheEvent { Id = "e", Type = KnownEventTypes.TopicInvalidated, Source = Peer, Data = new CacheEventData(KnownFieldNames.AllKeys) });
        }
        else
        {
            _topic.Subject.Invalidate(MissedEventsReason.Lost);
        }

        Read("a").Should().BeNull();
        Read("b").Should().BeNull();
        Read("c").Should().Be("3");
        _tier.Received(1).InvalidatedAll();
        _dropped.Should().BeEquivalentTo([("a", a), ("b", b)]);
        _repeated.Should().BeEmpty();
    }

    [Fact]
    public void Events_lost_on_one_topic_leave_a_store_in_flight_on_another()
    {
        Store("warm", "w", _other.TopicKey);
        _sizes.Measuring = () => _other.Subject.Invalidate(MissedEventsReason.Lost);

        Store("k", "v");

        Read("warm").Should().BeNull();
        Read("k").Should().Be("v");
        _dropped.Should().ContainSingle().Which.Name.Should().Be("warm");
    }

    [Fact]
    public void Events_lost_before_a_store_began_do_not_drop_it()
    {
        Store("warm", "w");
        _topic.Subject.Invalidate(MissedEventsReason.Lost);

        // The other topic's observer is the last one used, so the store looks its own up.
        Store("other", "o", _other.TopicKey);
        Store("k", "v");
        Store("next", "n");

        Read("k").Should().Be("v");
        Read("next").Should().Be("n");
        _topic.Sharing.Should().ContainSingle();
    }

    [Fact]
    public async Task Events_lost_while_a_store_waits_for_the_cache_to_join_another_topic_leave_no_entry()
    {
        using var joining = new OrderedTopic("joining");
        Store("warm", "w");

        // The other topic's observer is the last one used, so the store looks its own up.
        Store("other", "o", _other.TopicKey);
        var cancellation = TestContext.Current.CancellationToken;
        Thread? storer = null;
        Task? stored = null;
        var waited = false;
        _current = joining;
        joining.Joining = () =>
        {
            _current = _topic;
            _beforeStore = () => Volatile.Write(ref storer, Thread.CurrentThread);
            stored = Task.Factory.StartNew(() => Store("k", "old"), cancellation, TaskCreationOptions.LongRunning, TaskScheduler.Default);

            // No clock decides it: this thread gives up the processor until the store waits for the join, or is done.
            while (!stored.IsCompleted && ((Volatile.Read(ref storer)?.ThreadState ?? ThreadState.Unstarted) & ThreadState.WaitSleepJoin) == 0)
            {
                cancellation.ThrowIfCancellationRequested();
                Thread.Yield();
            }

            waited = !stored.IsCompleted;
            _topic.Subject.Invalidate(MissedEventsReason.Lost);
        };

        Store("joined", "j");
        await stored!.WaitAsync(cancellation);

        waited.Should().BeTrue();
        Read("k").Should().BeNull();
        Read("joined").Should().Be("j");
    }

    [Fact]
    public void Events_lost_on_the_storing_thread_from_inside_the_commit_leave_no_entry()
    {
        Store("warm", "w");
        _sizes.Measuring = () => _clock.Reading = () => _topic.Subject.Invalidate(MissedEventsReason.Lost);

        var entry = Store("k", "v");

        _clock.Reading.Should().BeNull();
        Read("k").Should().BeNull();
        Read("warm").Should().BeNull();
        _dropped.Should().Contain(("k", entry));
        _tier.Received().InvalidatedAll();
    }

    [Fact]
    public void Lost_events_told_before_the_entry_is_committed_leave_no_entry()
    {
        Store("warm", "w");
        _sizes.Measuring = () => _topic.Subject.Invalidate(MissedEventsReason.Lost);

        var entry = Store("k", "old");

        Read("k").Should().BeNull();
        Read("warm").Should().BeNull();
        _tier.Received().InvalidatedAll();
        _dropped.Should().Contain(("k", entry));
    }

    [Theory]
    [InlineData(false, MissedEventsReason.SubscriptionGap, false)]
    [InlineData(true, MissedEventsReason.SubscriptionGap, true)]
    [InlineData(true, MissedEventsReason.Lost, false)]
    public void A_gap_in_the_subscription_expires_the_entries_unless_the_cache_keeps_them_over_one(bool keepsOverGaps, MissedEventsReason reason, bool kept)
    {
        _keepsOverGaps = keepsOverGaps;
        Store("held", "h");

        // One entry is held when the gap is told, the other is being stored.
        _sizes.Measuring = () => _topic.Subject.Invalidate(reason);
        Store("stored", "s");

        Read("held").Should().Be(kept ? "h" : null);
        Read("stored").Should().Be(kept ? "s" : null);
    }

    [Fact]
    public void A_loss_told_as_the_cache_joins_the_topic_expires_the_store_that_joined_it()
    {
        _topic.LosesWhileJoining = true;

        Store("k", "old");

        Read("k").Should().BeNull();
        _topic.Sharing.Should().ContainSingle();
        _tier.Received(1).InvalidatedAll();
        _tier.DidNotReceiveWithAnyArgs().Invalidated(default);

        Store("k", "new");
        Read("k").Should().Be("new");
    }

    [Fact]
    public void An_event_told_as_the_cache_joins_the_topic_leaves_no_entry()
    {
        // The observer is on the topic and the store has no observer yet: only a generation read before the join shows the event.
        _topic.Joined = () => _topic.Subject.OnNext(Removal("k"));

        var entry = Store("k", "old");

        Read("k").Should().BeNull();
        _topic.Tokens.Should().Be(0);
        _dropped.Should().Equal(("k", entry));
    }

    [Fact]
    public void After_the_cache_ended_its_observers_an_event_does_nothing_and_a_store_takes_a_token()
    {
        Store("k", "v");

        Sut.EndSharing();

        _topic.Sharing.Should().BeEmpty();
        _topic.Subject.OnNext(Removal("k"));
        Read("k").Should().Be("v");

        Store("later", "l");
        _topic.Tokens.Should().Be(1);
        _topic.Sharing.Should().BeEmpty();
    }

    [Fact]
    public void An_entry_kept_after_the_cache_ended_its_observers_does_not_keep_the_cache()
    {
        var (entry, setter) = StoredAndEnded();

        for (var i = 0; i < 10 && setter.IsAlive; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        setter.IsAlive.Should().BeFalse();
        entry.Value.Should().Be("v");
    }

    [Fact]
    public void An_observer_that_is_told_after_the_memory_cache_was_disposed_does_not_throw()
    {
        Store("k", "v");
        var observer = _topic.Sharing.Single();
        Sut.EndSharing();
        _local.Dispose();

        // A dispatch that took its observers before the cache left the topic.
        var tell = () =>
        {
            observer.OnNext(Removal("k"));
            ((IMissedEventsObserver)observer).OnEventsMissed(MissedEventsReason.Lost);
        };

        tell.Should().NotThrow();
    }

    [Fact]
    public void The_entries_of_a_completed_topic_stay_and_the_next_store_joins_the_topic_that_replaced_it()
    {
        Store("k", "v");

        _topic.Subject.OnCompleted();
        using var next = new OrderedTopic();
        _current = next;
        Store("later", "l");

        Read("k").Should().Be("v");
        next.Sharing.Should().ContainSingle();
        next.Subject.OnNext(Removal("later"));
        Read("later").Should().BeNull();
    }

    [Fact]
    public async Task A_completed_topic_is_not_kept_by_the_cache_once_its_entries_left()
    {
        using var sut = new OneSetter(this);
        var topic = CompletedAfterAStore(sut);

        (await AliveAsync([topic], most: 0)).Should().Be(0);

        sut.Store("later", "l", _topic);
        Read("later").Should().Be("l");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_provider_that_makes_a_topic_for_each_store_leaves_none_of_them_in_the_cache(bool ordersItsOwnWay)
    {
        using var sut = new OneSetter(this);
        var topics = StoreOverNewTopics(sut, ordersItsOwnWay);

        // The entry the key holds has a token, which holds its topic.
        (await AliveAsync(topics, most: 1)).Should().BeLessThanOrEqualTo(1);
        Read("k").Should().Be("v");
    }

    [Fact]
    public void An_event_for_another_key_of_the_stripe_touches_neither_a_held_entry_nor_one_being_stored()
    {
        var (first, second) = KeysOfOneStripe();
        Store(first, "1");
        Store(second, "2");

        _sizes.Measuring = () => _topic.Subject.OnNext(Removal(first));
        Store("stored" + second, "3");
        _sizes.Measuring = () => _topic.Subject.OnNext(Removal(first));
        var third = KeyOfStripe(MemoryCacheSetter.StripeOf(first), except: [first, second]);
        Store(third, "4");

        Read(first).Should().BeNull();
        Read(second).Should().Be("2");
        Read("stored" + second).Should().Be("3");
        Read(third).Should().Be("4");
    }

    [Fact]
    public void Two_events_for_other_keys_of_the_stripe_drop_the_entry_being_stored_and_never_keep_it()
    {
        var (first, second) = KeysOfOneStripe();
        var stored = KeyOfStripe(MemoryCacheSetter.StripeOf(first), except: [first, second]);
        Store(stored, "older");
        _sizes.Measuring = () =>
        {
            _topic.Subject.OnNext(Removal(first));
            _topic.Subject.OnNext(Removal(second));
        };

        Store(stored, "v");

        // More than one event moved the stripe, so the store cannot tell that none was for its key. What the key held leaves with it: the older value is never served in place of the one that was dropped.
        Read(stored).Should().BeNull();
    }

    [Fact]
    public void The_observer_is_told_where_the_tokens_are_after_the_observers_with_a_place_and_before_those_with_none()
    {
        var seen = new List<string>();

        // Some join before the cache's observer does and some after: where each is told does not depend on it.
        using var plainBefore = _topic.Subject.Subscribe(new Plain(() => seen.Add($"plain:{Read("k")}")));
        using var firstBefore = _topic.Subject.Subscribe(new Placed(null, () => seen.Add($"first:{Read("k")}")));
        Store("k", "v");
        using var first = _topic.Subject.Subscribe(new Placed(null, () => seen.Add($"first:{Read("k")}")));
        using var keyed = _topic.Subject.Subscribe(new Placed("k", () => seen.Add($"key:{Read("k")}")));
        using var plain = _topic.Subject.Subscribe(new Plain(() => seen.Add($"plain:{Read("k")}")));

        _topic.Subject.OnNext(Removal("k"));

        // An observer with no place found the entry of a token gone when it was told, and finds this one gone too.
        seen.Should().Equal("first:v", "first:v", "key:v", "plain:", "plain:");
    }

    [Fact]
    public void A_loss_is_told_to_the_observer_before_the_observers_with_no_place()
    {
        var seen = new List<string>();
        using var plainBefore = _topic.Subject.Subscribe(new Plain(lost: () => seen.Add($"plain:{Read("k")}")));
        Store("k", "v");
        using var plain = _topic.Subject.Subscribe(new Plain(lost: () => seen.Add($"plain:{Read("k")}")));

        _topic.Subject.Invalidate(MissedEventsReason.Lost);

        seen.Should().Equal("plain:", "plain:");
    }

    [Fact]
    public async Task A_fill_that_holds_its_stripe_when_a_peers_write_is_told_does_not_keep_the_older_value()
    {
        var cancellation = TestContext.Current.CancellationToken;

        // The cache's observer joins the topic before the guard of the fills does.
        Store("warm", "w");
        var background = new BackgroundWrites(0, TimeSpan.FromSeconds(5), "c", NullLogger.Instance, Substitute.For<ICachingTelemetryProvider>(), _clock);
        var telling = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var probe = _topic.Subject.Subscribe(new Placed(null, () => telling.TrySetResult()));
        using var guard = new PeerWriteGuard(background, _topics, Self, _clock, NullLogger.Instance);
        guard.Watch(_topic.TopicKey);

        // The fill read "old" from the shared tier after this mark, and now stores it under its stripe's lock.
        var mark = background.Mark("k");
        using var storing = new ManualResetEventSlim();
        using var resume = new ManualResetEventSlim();
        _beforeStore = () =>
        {
            storing.Set();
            resume.Wait(cancellation);
        };
        var fill = Task.Run(() => background.Fill("k", mark, this, tests => tests.Store("k", "old") is not null), cancellation);
        storing.Wait(cancellation);

        // A peer writes the key: the event is on its way to the guard, which waits for the fill's lock.
        var told = Task.Run(() => _topic.Subject.OnNext(Event(KnownEventTypes.CacheSet, "k")), cancellation);
        await telling.Task.WaitAsync(cancellation);
        resume.Set();
        await Task.WhenAll(fill, told).WaitAsync(cancellation);

        Read("k").Should().BeNull();
    }

    [Fact]
    public void An_event_of_this_node_keeps_the_entry_and_tells_nothing()
    {
        Store("held", "h");
        _sizes.Measuring = () => _topic.Subject.OnNext(Removal("stored", Self));
        Store("stored", "s");

        _topic.Subject.OnNext(Removal("held", Self));

        Read("held").Should().Be("h");
        Read("stored").Should().Be("s");
        _tier.DidNotReceiveWithAnyArgs().Invalidated(default);
        _dropped.Should().BeEmpty();
    }

    [Fact]
    public void A_peers_write_is_handed_to_the_refresh_and_a_removal_after_it_takes_the_entry_out()
    {
        var target = new PeerRefreshTarget(Substitute.For<IPeerRefreshReader>(), new CachePolicy());
        var entry = Store("k", "v", refresh: target);

        _topic.Subject.OnNext(Event(KnownEventTypes.CacheSet, "k"));

        Read("k").Should().Be("v");
        var held = _handed.Should().ContainSingle().Subject;
        held.CacheEntity.Should().BeSameAs(entry);
        held.CacheKey.Name.Should().Be("k");
        held.TopicKey.Should().Be(_topic.TopicKey);
        held.EntryType.Should().Be<string>();
        held.Refresh!.Value.Should().Be(target);
        held.Token.HasChanged.Should().BeFalse();
        _tier.Received(1).Invalidated(new CacheKey("k"));

        _topic.Subject.OnNext(Removal("k"));

        Read("k").Should().BeNull();
        held.Token.HasChanged.Should().BeTrue();
        _changed.Should().Equal(held);
        _dropped.Should().Equal(("k", entry));
        _topic.Tokens.Should().Be(0);
    }

    [Fact]
    public void An_event_on_another_topic_leaves_the_entry()
    {
        Store("k", "v");
        Store("x", "y", _other.TopicKey);

        _other.Subject.OnNext(Removal("k"));

        Read("k").Should().Be("v");
        Read("x").Should().Be("y");
    }

    [Fact]
    public void An_entry_whose_key_was_renamed_shares_the_observer_and_keeps_the_key_the_caller_passed()
    {
        var target = new PeerRefreshTarget(Substitute.For<IPeerRefreshReader>(), new CachePolicy());
        var entry = Entry("v");
        Sut.Set(new CacheEntryOptions { CacheKey = "renamed:k", CallerKey = "k", TopicKey = _topic.TopicKey, Expiration = _clock.GetUtcNow().AddHours(1) }, entry, typeof(string), null, target).Should().BeTrue();

        _topic.Tokens.Should().Be(0);
        _topic.Subject.OnNext(Event(KnownEventTypes.CacheSet, "renamed:k"));

        var held = _handed.Should().ContainSingle().Subject;
        held.CacheKey.Name.Should().Be("renamed:k");
        held.CallerKey.Name.Should().Be("k");

        _topic.Subject.OnNext(Removal("renamed:k"));
        Read("renamed:k").Should().BeNull();
    }

    [Fact]
    public void A_topic_that_cannot_promise_the_order_gives_every_entry_a_token()
    {
        _topic.Unordered = true;

        Store("a", "1");
        Store("b", "2");

        _topic.Tokens.Should().Be(2);
        _topic.Asked.Should().Be(1, "a topic that refused is not asked at each store");
        _topic.Sharing.Should().BeEmpty();
        _topic.Subject.OnNext(Removal("a"));
        Read("a").Should().BeNull();
        Read("b").Should().Be("2");
    }

    [Fact]
    public async Task A_store_that_waits_while_a_topic_refuses_the_observer_does_not_ask_it_again()
    {
        var cancellation = TestContext.Current.CancellationToken;
        Thread? storer = null;
        Task? stored = null;
        var waited = false;
        _topic.Unordered = true;
        _topic.Joining = () =>
        {
            _topic.Joining = null;
            _beforeStore = () => Volatile.Write(ref storer, Thread.CurrentThread);
            stored = Task.Factory.StartNew(() => Store("b", "2"), cancellation, TaskCreationOptions.LongRunning, TaskScheduler.Default);

            // No clock decides it: this thread gives up the processor until the store waits for the answer, or is done.
            while (!stored.IsCompleted && ((Volatile.Read(ref storer)?.ThreadState ?? ThreadState.Unstarted) & ThreadState.WaitSleepJoin) == 0)
            {
                cancellation.ThrowIfCancellationRequested();
                Thread.Yield();
            }

            waited = !stored.IsCompleted;
        };

        Store("a", "1");
        await stored!.WaitAsync(cancellation);

        waited.Should().BeTrue();
        _topic.Asked.Should().Be(1);
        _topic.Tokens.Should().Be(2);
        Read("a").Should().Be("1");
        Read("b").Should().Be("2");
    }

    [Fact]
    public async Task No_reader_sees_a_value_after_its_removal_was_applied()
    {
        const int Keys = 32;
        const int Rounds = 40_000;
        var cancellation = TestContext.Current.CancellationToken;
        var names = Enumerable.Range(0, Keys).Select(i => $"key{i}").ToArray();

        // What the shared tier holds for each key, moved by a peer before it tells; and the lowest value that was not removed here yet.
        var truth = new long[Keys];
        var floor = new long[Keys];
        var failures = new List<string>();
        var factory = new CacheEntryFactory();

        // A store takes its value after it read its generation, as a store that follows a read of the shared tier under the fills' guard does.
        _sizes.Measured = entry =>
        {
            if (entry.Value is Stamp stamp)
            {
                stamp.Value = Volatile.Read(ref truth[stamp.Key]);
            }
        };
        Store("warm", "w");
        using var stop = new CancellationTokenSource();

        void Write(int seed)
        {
            var random = new Random(seed);
            while (!stop.IsCancellationRequested)
            {
                var key = random.Next(Keys);
                Sut.Set(OptionsOf(names[key]), factory.Create(new Stamp(key), _clock.GetUtcNow().AddHours(1)), typeof(Stamp), null);
                if (random.Next(16) == 0)
                {
                    _local.Remove(names[random.Next(Keys)]);
                }
            }
        }

        void ReadAll(int seed)
        {
            var random = new Random(seed);
            while (!stop.IsCancellationRequested)
            {
                var key = random.Next(Keys);
                var applied = Volatile.Read(ref floor[key]);
                if (_local.TryGetValue(names[key], out var held) && held is ICacheEntry<Stamp> { Value: { } stamp } && stamp.Value < applied)
                {
                    lock (failures)
                    {
                        failures.Add($"{names[key]} served {stamp.Value} after the removal of everything below {applied} was applied");
                    }

                    stop.Cancel();
                }
            }
        }

        // One teller, as a topic tells its events one at a time.
        void Tell()
        {
            var random = new Random(7);
            for (var round = 0; round < Rounds && !stop.IsCancellationRequested; round++)
            {
                var key = random.Next(Keys);
                var value = Interlocked.Increment(ref truth[key]);
                switch (random.Next(10))
                {
                    case 0:
                        // The event was lost, and the topic says so.
                        _topic.Subject.Invalidate(MissedEventsReason.Lost);
                        break;
                    case 1 or 2:
                        _topic.Subject.OnNext(Event(KnownEventTypes.CacheSet, names[key]));
                        break;
                    default:
                        _topic.Subject.OnNext(Removal(names[key]));
                        break;
                }

                Volatile.Write(ref floor[key], value);
            }

            stop.Cancel();
        }

        var work = new[]
        {
            Task.Factory.StartNew(() => Write(1), cancellation, TaskCreationOptions.LongRunning, TaskScheduler.Default),
            Task.Factory.StartNew(() => Write(2), cancellation, TaskCreationOptions.LongRunning, TaskScheduler.Default),
            Task.Factory.StartNew(() => ReadAll(3), cancellation, TaskCreationOptions.LongRunning, TaskScheduler.Default),
            Task.Factory.StartNew(() => ReadAll(4), cancellation, TaskCreationOptions.LongRunning, TaskScheduler.Default),
            Task.Factory.StartNew(Tell, cancellation, TaskCreationOptions.LongRunning, TaskScheduler.Default),
        };
        await Task.WhenAll(work).WaitAsync(cancellation);

        failures.Should().BeEmpty();
        _topic.Tokens.Should().Be(0);
    }

    private static CacheEvent Event(string type, string key, Uri? source = null) =>
        new() { Id = "e", Type = type, Source = source ?? Peer, Data = new CacheEventData(key) };

    private static CacheEvent Removal(string key, Uri? source = null) => Event(KnownEventTypes.CacheRemoved, key, source);

    private static (string First, string Second) KeysOfOneStripe()
    {
        var byStripe = new Dictionary<int, string>();
        for (var i = 0; ; i++)
        {
            var name = $"key{i}";
            if (!byStripe.TryAdd(MemoryCacheSetter.StripeOf(name), name))
            {
                return (byStripe[MemoryCacheSetter.StripeOf(name)], name);
            }
        }
    }

    /// <summary>How many of the targets live, looked at until at most <paramref name="most"/> do: the callback of an evicted entry holds what its token holds until a pool thread has run it.</summary>
    private static async Task<int> AliveAsync(List<WeakReference> targets, int most)
    {
        var alive = targets.Count;
        for (var look = 0; look < 50 && alive > most; look++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            await Task.Yield();
            alive = targets.Count(target => target.IsAlive);
        }

        return alive;
    }

    /// <summary>A method of its own, so no local of the test keeps a topic.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static List<WeakReference> StoreOverNewTopics(OneSetter sut, bool ordersItsOwnWay)
    {
        var topics = new List<WeakReference>();
        for (var i = 0; i < 100; i++)
        {
            ITopic<ICacheEvent> topic = ordersItsOwnWay ? new OrderedTopic { Unordered = true } : new ForeignTopic();
            topics.Add(new WeakReference(topic));
            sut.Store("k", "v", topic);
        }

        return topics;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference CompletedAfterAStore(OneSetter sut)
    {
        var topic = new OrderedTopic();
        sut.Store("k", "v", topic);
        topic.Sharing.Should().ContainSingle();
        topic.Subject.OnCompleted();
        sut.Remove("k");
        return new WeakReference(topic);
    }

    private static string KeyOfStripe(int stripe, string[] except)
    {
        for (var i = 0; ; i++)
        {
            var name = $"other{i}";
            if (MemoryCacheSetter.StripeOf(name) == stripe && !except.Contains(name))
            {
                return name;
            }
        }
    }

    private CacheEntryOptions OptionsOf(string key, TopicKey? topic = null) =>
        new() { CacheKey = key, TopicKey = topic ?? _topic.TopicKey, Expiration = _clock.GetUtcNow().AddHours(1) };

    private ICacheEntry Entry(string value) => new CacheEntryFactory().Create(value, _clock.GetUtcNow().AddHours(1));

    private ICacheEntry Store(string key, string value, TopicKey? topic = null, PeerRefreshTarget? refresh = null)
    {
        var entry = Entry(value);
        Sut.Set(OptionsOf(key, topic), entry, typeof(string), null, refresh).Should().BeTrue();
        return entry;
    }

    /// <summary>Runs a step inside the next removal by an event or a loss, under the stripe's lock: the memory cache reads the clock as the removal looks the key up, after the invalidation was told.</summary>
    private void InsideTheRemoval(Action step)
    {
        _tier.When(t => t.Invalidated(Arg.Any<CacheKey>())).Do(_ => _clock.Reading = step);
        _tier.When(t => t.InvalidatedAll()).Do(_ => _clock.Reading = step);
    }

    private LocalMemorySetter Setter(ITopicProvider? topics = null) => new(
        KnownCacheProviderNames.InMemoryRedis,
        new ChangeTokenFactory<byte[]>(Options.Create(new CacheOptions { SourceUri = Self }), new SystemJsonByteSerializerProxy(), NullLoggerFactory.Instance, Substitute.For<ICachingTelemetryProvider>()),
        topics ?? _topics,
        _local,
        NullLogger.Instance,
        _clock,
        _options,
        _options,
        Substitute.For<ICachingTelemetryProvider>(),
        ignoreSubscriptionGaps: _keepsOverGaps)
    {
        Invalidations = _tier,
        RepeatInvalidation = name =>
        {
            lock (_repeated)
            {
                _repeated.Add(name);
            }
        },
        PeerRefresh = held =>
        {
            _handed.Add(held);
            return true;
        },
        PeerRefreshChanged = _changed.Add,
        TokenChanged = (name, entry, _) =>
        {
            lock (_dropped)
            {
                _dropped.Add((name, entry));
            }
        },
        DropsOnRefreshEvent = true,
        OwnMemoryCache = true,
    };

    /// <summary>What a caller that keeps an entry holds once the cache is gone; a method of its own, so no local of the test keeps the setter.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private (ICacheEntry Entry, WeakReference Setter) StoredAndEnded()
    {
        var setter = Setter();
        var entry = Entry("v");
        setter.Set(OptionsOf("k"), entry, typeof(string), null).Should().BeTrue();
        _topic.Tokens.Should().Be(0);
        setter.EndSharing();
        return (entry, new WeakReference(setter));
    }

    private string? Read(string key) => _local.TryGetValue(key, out var held) ? (string?)((ICacheEntry)held!).Value : null;

    /// <summary>A setter whose provider hands out the topic of each store and keeps none, as a substitute may.</summary>
    private sealed class OneSetter : ITopicProvider
    {
        private readonly SharedTopicObserverTests _test;
        private readonly LocalMemorySetter _setter;
        private ITopic<ICacheEvent>? _next;

        public OneSetter(SharedTopicObserverTests test)
        {
            _test = test;
            _setter = test.Setter(this);
        }

        public string Name => "own";

        public bool Enabled => true;

        public ICollection<TopicKey> Keys => [];

        public ITopic<ICacheEvent> Create(TopicKey topicKey) => Interlocked.Exchange(ref _next, null)!;

        public void Store(string key, string value, ITopic<ICacheEvent> topic)
        {
            _next = topic;
            _setter.Set(_test.OptionsOf(key), _test.Entry(value), typeof(string), null).Should().BeTrue();
        }

        public void Remove(string key) => _test._local.Remove(key);

        public void Remove(TopicKey topicKey)
        {
        }

        public void Dispose() => _setter.EndSharing();
    }

    /// <summary>A topic of an application's own provider.</summary>
    private sealed class ForeignTopic : ITopic<ICacheEvent>
    {
        private readonly KeyedSubject<ICacheEvent> _subject = new(NullLogger.Instance);

        public TopicKey TopicKey { get; } = new("topic");

        public EventHandler? OnDisposed { get; set; }

        public IDisposable Subscribe(IObserver<ICacheEvent> observer) => _subject.Subscribe(observer);

        public ValueTask<bool> PublishAsync(ICacheEvent @event, CancellationToken token = default) => new(true);

        public void Dispose() => _subject.Dispose();
    }

    /// <summary>The value of the stress test: stamped inside its store with what the shared tier holds then.</summary>
    private sealed class Stamp(int key)
    {
        public int Key { get; } = key;

        public long Value { get; set; }
    }

    /// <summary>Runs a test's step inside a store, after the store read its generation and before it commits.</summary>
    private sealed class Sizes : ICacheEntrySizeProvider
    {
        /// <summary>Run once, by the next store.</summary>
        public Action? Measuring { get; set; }

        /// <summary>Run by every store.</summary>
        public Action<ICacheEntry>? Measured { get; set; }

        public long GetSize(ICacheEntry entry)
        {
            var once = Measuring;
            Measuring = null;
            once?.Invoke();
            Measured?.Invoke(entry);
            return 1;
        }
    }

    /// <summary>A clock that stands still, and runs a test's step inside the next read of it.</summary>
    private sealed class StillClock : TimeProvider
    {
        private Action? _reading;

        /// <summary>Run once, by the next read of the time.</summary>
        public Action? Reading
        {
            get => _reading;
            set => _reading = value;
        }

        public override DateTimeOffset GetUtcNow()
        {
            Interlocked.Exchange(ref _reading, null)?.Invoke();
            return DateTimeOffset.UnixEpoch;
        }
    }

    /// <summary>An observer with no place on the topic, as one that an application subscribes.</summary>
    private sealed class Plain(Action? told = null, Action? lost = null) : IObserver<ICacheEvent>, IMissedEventsObserver
    {
        public void OnNext(ICacheEvent value) => told?.Invoke();

        public void OnEventsMissed(MissedEventsReason reason) => lost?.Invoke();

        public void OnError(Exception error)
        {
        }

        public void OnCompleted()
        {
        }
    }

    /// <summary>An observer with a place on the topic: every event when the key is null, else the events of its key.</summary>
    private sealed class Placed(string? key, Action told) : ITopicObserver<ICacheEvent>
    {
        public string? Key => key;

        public void OnNext(ICacheEvent value) => told();

        public void OnError(Exception error)
        {
        }

        public void OnCompleted()
        {
        }
    }
}
