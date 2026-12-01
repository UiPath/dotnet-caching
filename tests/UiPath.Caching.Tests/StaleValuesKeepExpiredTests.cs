using Microsoft.Extensions.Caching.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests;

/// <summary>A copy adopted from the shared tier with no live local entry: kept under the same refusals as a local write, and charged at once in a limited tier.</summary>
public sealed class StaleValuesKeepExpiredTests : IDisposable
{
    private const string Name = "k";
    private const long Size = 3;
    private static readonly TopicKey Topic = new("t");
    private static readonly TopicKey Unwatched = new("unwatched");

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly CacheEntryFactory _entries = new();
    private readonly ITopicProvider _topics = Substitute.For<ITopicProvider>();
    private readonly InMemoryCacheOptions _limited = new() { SizeLimit = 20, TrackStatistics = true };
    private readonly MemoryCache _local;
    private IObserver<ICacheEvent>? _watcher;

    public StaleValuesKeepExpiredTests()
    {
        _local = (MemoryCache)new MemoryCacheFactory(_clock, NullLoggerFactory.Instance).Get(_limited);
        var topic = Substitute.For<ITopic<ICacheEvent>>();
        topic.Subscribe(Arg.Do<IObserver<ICacheEvent>>(watcher => _watcher = watcher)).Returns(Substitute.For<IDisposable>());
        _topics.Create(Topic).Returns(topic);
        _topics.Create(Unwatched).Returns(_ => throw new InvalidOperationException("no topic"));
    }

    private DateTimeOffset Now => _clock.GetUtcNow();

    private long SizeHeld => _local.GetCurrentStatistics()!.CurrentEstimatedSize!.Value;

    [Fact]
    public void It_keeps_a_value_that_is_already_expired()
    {
        using var store = Store();
        var logical = Now.AddSeconds(-20);
        var until = Now.AddSeconds(40);

        var kept = store.KeepExpired(Name, Topic, Entry(logical), logical, until, Size, store.EpochFor(Topic), store.ChangeFor(Name));

        kept.Should().NotBeNull();
        kept!.Adopted.Should().BeTrue();
        kept.Until.Should().Be(until);
        store.TryGet<string>(Name, TimeSpan.FromMinutes(1), out _, out var entry).Should().BeTrue();
        entry!.Value.Should().Be("v");
        store.TryGet<string>(Name, TimeSpan.FromSeconds(10), out _, out _).Should().BeFalse("a caller's own age counts from the logical expiration");
    }

    [Fact]
    public void It_refuses_when_a_peer_change_was_heard_since_the_generation_was_read()
    {
        using var store = Store();
        var epoch = store.EpochFor(Topic);
        var change = store.ChangeFor(Name);
        _watcher!.OnNext(new CacheEvent { Id = "e1", Type = KnownEventTypes.CacheRemoved, Source = new Uri("urn:peer"), Data = new CacheEventData(Name) });

        store.KeepExpired(Name, Topic, Entry(Now.AddSeconds(-1)), Now.AddSeconds(-1), Now.AddSeconds(30), Size, epoch, change).Should().BeNull();
        store.Find(Name).Should().BeNull();
    }

    [Fact]
    public void It_refuses_when_the_epoch_moved()
    {
        using var store = Store();
        var epoch = store.EpochFor(Topic);
        var change = store.ChangeFor(Name);
        ((IMissedEventsObserver)_watcher!).OnEventsMissed(MissedEventsReason.Lost);

        store.KeepExpired(Name, Topic, Entry(Now.AddSeconds(-1)), Now.AddSeconds(-1), Now.AddSeconds(30), Size, epoch, change).Should().BeNull();
        store.Find(Name).Should().BeNull();
    }

    [Fact]
    public void A_value_kept_under_an_earlier_epoch_does_not_hold_the_copy_back()
    {
        using var store = Store();
        var first = Now.AddSeconds(-1);
        store.KeepExpired(Name, Topic, Entry(first), first, Now.AddSeconds(30), Size, store.EpochFor(Topic), store.ChangeFor(Name)).Should().NotBeNull();
        ((IMissedEventsObserver)_watcher!).OnEventsMissed(MissedEventsReason.Lost);

        var older = Now.AddSeconds(-5);
        var kept = store.KeepExpired(Name, Topic, Entry(older), older, Now.AddSeconds(30), Size, store.EpochFor(Topic), store.ChangeFor(Name));

        kept.Should().NotBeNull("a value from before the lost events is never served");
        store.Find(Name).Should().BeSameAs(kept);
    }

    [Fact]
    public void It_refuses_when_the_topic_is_not_watched()
    {
        using var store = Store();

        store.KeepExpired(Name, Unwatched, Entry(Now.AddSeconds(-1)), Now.AddSeconds(-1), Now.AddSeconds(30), Size, store.EpochFor(Topic), store.ChangeFor(Name)).Should().BeNull();
        store.Find(Name).Should().BeNull();
    }

    [Fact]
    public void It_refuses_past_until()
    {
        using var store = Store();

        store.KeepExpired(Name, Topic, Entry(Now.AddSeconds(-61)), Now.AddSeconds(-61), Now, Size, store.EpochFor(Topic), store.ChangeFor(Name)).Should().BeNull();
        store.Find(Name).Should().BeNull();
    }

    [Fact]
    public void In_a_limited_tier_it_is_charged_at_once()
    {
        using var store = Store();
        var before = SizeHeld;

        store.KeepExpired(Name, Topic, Entry(Now.AddSeconds(-1)), Now.AddSeconds(-1), Now.AddSeconds(30), Size, store.EpochFor(Topic), store.ChangeFor(Name)).Should().NotBeNull();

        SizeHeld.Should().Be(before + Size, "no live local entry holds the payload, so the copy takes its size at once");
    }

    [Fact]
    public void A_window_past_the_end_of_time_is_clamped()
    {
        using var store = Store();

        var bytes = EntryFrame.Write([1], DateTimeOffset.MaxValue.AddSeconds(-5), TimeSpan.FromSeconds(10), null);
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue();
        (frame.Expiration.UtcTicks + frame.Window.Ticks).Should().BeGreaterThan(DateTimeOffset.MaxValue.UtcTicks);
        var logical = frame.LogicalExpiration(DateTimeOffset.MaxValue);
        var until = frame.StaleUntil(DateTimeOffset.MaxValue);
        until.Should().Be(DateTimeOffset.MaxValue);

        var kept = store.KeepExpired(Name, Topic, Entry(logical), logical, until, Size, store.EpochFor(Topic), store.ChangeFor(Name));

        kept.Should().NotBeNull();
        kept!.Until.Should().Be(DateTimeOffset.MaxValue);
        store.Find(Name).Should().BeSameAs(kept);
    }

    public void Dispose() => _local.Dispose();

    private ICacheEntry<string?> Entry(DateTimeOffset logical) => _entries.Create<string?>("v", logical);

    private StaleValues Store() => new(_topics, null, _clock, _limited, _local, NullLogger.Instance);
}
