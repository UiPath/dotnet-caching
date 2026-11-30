using UiPath.Caching.Broadcast;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>Stale reads on InMemory caches that share a bus: whatever drops a kept value ends the stale reads of its key.</summary>
public class StaleReadPeerTests
{
    private static readonly CacheKey Key = new("k");
    private static readonly TimeSpan Lifetime = TimeSpan.FromMinutes(1);
    private static readonly CachePolicy FailSafe = new() { FailSafeEnabled = true, FailSafeMaxStaleAge = TimeSpan.FromHours(1), FailSafeCooldown = TimeSpan.Zero };
    private static readonly CachePolicy StaleReads = new() { FailSafeEnabled = true, FailSafeAllowStaleReads = true, FailSafeMaxStaleAge = TimeSpan.FromHours(1), FailSafeCooldown = TimeSpan.Zero };

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_peer_event_for_the_key_ends_stale_reads_of_it()
    {
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a", shared: false);
        var b = peers.Add("b", shared: false);
        await WriteAsync(b, "v1");
        _clock.Advance(Lifetime * 2);
        (await b.Cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1");

        await a.Cache.RemoveAsync<string>(Key, Ct);
        await b.Settled();

        (await b.Cache.GetAsync<string>(Key, StaleReads, Ct)).Should().BeNull();
        (await b.Cache.GetCacheEntryAsync<string>(Key, StaleReads, Ct)).Found.Should().BeFalse();
    }

    [Fact]
    public async Task Lost_events_end_stale_reads()
    {
        using var peers = new CachePeers(_clock);
        var b = peers.Add("b", shared: false);
        await WriteAsync(b, "v1");
        _clock.Advance(Lifetime * 2);
        (await b.Cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1");

        b.Subject.Invalidate(MissedEventsReason.Lost);

        (await b.Cache.GetAsync<string>(Key, StaleReads, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_subscription_gap_ends_stale_reads()
    {
        using var peers = new CachePeers(_clock);
        var b = peers.Add("b", new InMemoryRedisCacheOptions { ClearLocalOnReconnect = false }, shared: false);
        await WriteAsync(b, "v1");
        _clock.Advance(Lifetime * 2);
        (await b.Cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1");

        b.Subject.Invalidate(MissedEventsReason.SubscriptionGap);

        (await b.Cache.GetAsync<string>(Key, StaleReads, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_delayed_peer_removal_is_seen_late_and_the_option_lengthens_that()
    {
        var shortAge = new CachePolicy { FailSafeEnabled = true, FailSafeAllowStaleReads = true, FailSafeMaxStaleAge = TimeSpan.FromMinutes(5) };
        using var peers = new CachePeers(_clock);
        var a = peers.Add("a", shared: false);
        var b = peers.Add("b", shared: false);
        await WriteAsync(b, "v1");
        peers.AutoDeliver = false;
        await a.Cache.RemoveAsync<string>(Key, Ct);
        var removal = a.Published[^1];

        _clock.Advance(Lifetime / 2);
        (await b.Cache.GetAsync<string>(Key, FailSafe, Ct)).Should().Be("v1", "before the live deadline the held event exposes the value as today");
        var live = await b.Cache.GetCacheEntryAsync<string>(Key, StaleReads, Ct);
        live.Value.Should().Be("v1");
        live.IsStale.Should().BeFalse();

        _clock.Advance(Lifetime);
        (await b.Cache.GetAsync<string>(Key, FailSafe, Ct)).Should().BeNull("without the option the exposure ends at the live deadline");
        var stale = await b.Cache.GetCacheEntryAsync<string>(Key, StaleReads, Ct);
        stale.Value.Should().Be("v1", "the option lengthens the exposure");
        stale.IsStale.Should().BeTrue();

        _clock.Advance(TimeSpan.FromMinutes(5));
        (await b.Cache.GetAsync<string>(Key, shortAge, Ct)).Should().BeNull("the caller's stale age ended");
        (await b.Cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1", "a caller with a longer stale age is still exposed");

        peers.Deliver(b, removal);
        await b.Settled();
        (await b.Cache.GetAsync<string>(Key, StaleReads, Ct)).Should().BeNull("the event dropped the kept value");
    }

    [Fact]
    public async Task While_the_local_tier_may_not_be_read_a_stale_read_is_a_miss()
    {
        var topic = Substitute.For<ITopic<ICacheEvent>>();
        topic.Subscribe(Arg.Any<IObserver<ICacheEvent>>()).Returns(Substitute.For<IDisposable>());
        var broadcast = Substitute.For<ITopicProvider, IConnectionState>();
        broadcast.Create(Arg.Any<TopicKey>()).Returns(topic);
        var state = (IConnectionState)broadcast;
        state.IsConnected.Returns(true);
        var topics = Substitute.For<ITopicFactory>();
        topics.Get(Arg.Any<string?>()).Returns(broadcast);
        using var cache = InMemoryMultilayer.Cache(new InMemoryCacheOptions { UseLocalOnlyWhenDisconnected = false }, connectionMonitor: true, clock: _clock, topics: topics);
        (await cache.GetOrAddAsync(Key, _ => Task.FromResult<string?>("v1"), Lifetime, StaleReads, Ct)).Should().Be("v1");
        _clock.Advance(Lifetime * 2);
        (await cache.GetAsync<string>(Key, StaleReads, Ct)).Should().Be("v1");

        state.IsConnected.Returns(false);
        state.OnConnectionFailed += Raise.Event<EventHandler>(state, EventArgs.Empty);

        (await cache.GetAsync<string>(Key, StaleReads, Ct)).Should().BeNull();
        (await cache.GetCacheEntryAsync<string>(Key, StaleReads, Ct)).Found.Should().BeFalse();
    }

    private static async Task WriteAsync(CachePeers.Node node, string value)
    {
        (await node.Cache.SetAsync(Key, value, Lifetime, StaleReads, Ct)).Should().BeTrue();
        await node.Settled();
    }
}
