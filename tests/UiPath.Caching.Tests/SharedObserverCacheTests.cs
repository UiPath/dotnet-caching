using Microsoft.Extensions.Caching.Memory;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>
/// Nodes whose local tier is the library's own memory cache, over one shared tier and a bus.
/// Each node keeps one observer on its topic for all its entries, and a peer's change is heard as it is by an entry with a token of its own.
/// </summary>
public class SharedObserverCacheTests
{
    private const string Key = "k";
    private static readonly TimeSpan LocalLifetime = TimeSpan.FromMilliseconds(100);
    private static readonly CachePolicy Plain = new() { LocalExpiration = TimeSpan.FromMinutes(10), RefreshLocalOnPeerWrite = false };
    private static readonly CachePolicy Refreshing = new() { LocalExpiration = TimeSpan.FromMinutes(10) };
    private static readonly CachePolicy FailSafe = new() { FailSafeEnabled = true, LocalExpiration = LocalLifetime, FailSafeCooldown = TimeSpan.Zero };
    private static readonly CachePolicy Background = new() { LocalExpiration = TimeSpan.FromMinutes(10), LocalExpirationDisconnected = TimeSpan.FromSeconds(30), BackgroundDistributedWrite = true, RefreshLocalOnPeerWrite = false };

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_node_joins_its_topic_once_for_all_its_entries_and_leaves_it_when_it_is_disposed()
    {
        using var peers = Peers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);

        for (var i = 0; i < 5; i++)
        {
            (await a.Cache.GetOrAddAsync($"k{i}", _ => Task.FromResult<string?>("v"), Plain, Ct)).Should().Be("v");
        }

        await a.Settled();

        var observer = Unplaced(a.Subscribers).Should().ContainSingle().Subject;
        Tokens(a.Subscribers).Should().BeEmpty();
        for (var i = 0; i < 5; i++)
        {
            a.Local.TryGetValue($"k{i}", out _).Should().BeTrue();
        }

        a.Cache.Dispose();

        Unplaced(a.Unsubscribed).Should().Equal(observer);
    }

    [Fact]
    public async Task A_peers_removal_takes_the_entry_out_and_the_next_read_asks_the_shared_tier()
    {
        using var peers = Peers();
        var (a, b) = await Holding(peers, Plain, "old");
        var reads = b.Inner.SingleReads;

        await a.Cache.RemoveAsync<string>(Key, Ct);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        (await b.Cache.GetAsync<string>(Key, Plain, Ct)).Should().BeNull();
        b.Inner.SingleReads.Should().Be(reads + 1);
        Tokens(b.Subscribers).Should().BeEmpty();
    }

    [Fact]
    public async Task A_peers_write_takes_the_entry_out_when_nothing_refreshes_it()
    {
        using var peers = Peers();
        var (a, b) = await Holding(peers, Plain, "old");

        await a.Cache.SetAsync(Key, "new", Plain, Ct);
        await b.Settled();

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        (await b.Cache.GetAsync<string>(Key, Plain, Ct)).Should().Be("new");
    }

    [Fact]
    public async Task A_peers_write_keeps_the_held_value_until_the_refresh_lands()
    {
        using var peers = Peers();
        var (a, b) = await Holding(peers, Refreshing, "old");
        var before = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;

        await a.Cache.SetAsync(Key, "new", Refreshing, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);

        (await b.Cache.GetAsync<string>(Key, Refreshing, Ct)).Should().Be("old");

        gate.SetResult();
        await b.Settled();

        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        (await b.Cache.GetAsync<string>(Key, Refreshing, Ct)).Should().Be("new");
        b.Inner.SingleReads.Should().Be(before + 1);
        Tokens(b.Subscribers).Should().BeEmpty();
    }

    [Fact]
    public async Task A_removal_that_follows_a_peers_write_drops_the_value_the_refresh_would_keep()
    {
        using var peers = Peers();
        var (a, b) = await Holding(peers, Refreshing, "old");
        var before = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        await a.Cache.SetAsync(Key, "new", Refreshing, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);

        await a.Cache.RemoveAsync<string>(Key, Ct);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        gate.SetResult();
        await b.Settled();
        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        (await b.Cache.GetAsync<string>(Key, Refreshing, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_removal_reaches_an_entry_that_the_factory_gave_two_keys()
    {
        using var peers = Peers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        var b = peers.Add("b", new InMemoryRedisCacheOptions { EntryFactory = new OneEntryFactory() }, clock: _clock, localClock: _clock);
        foreach (var key in new[] { Key, "second" })
        {
            await b.Cache.SetAsync(key, "same", Refreshing, Ct);
            (await b.Cache.GetAsync<string>(key, Refreshing, Ct)).Should().Be("same");
        }

        await b.Settled();
        b.Local.Get(Key).Should().BeSameAs(b.Local.Get("second"));
        var before = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        await a.Cache.SetAsync("second", "new", Refreshing, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);
        (await b.Cache.GetAsync<string>("second", Refreshing, Ct)).Should().Be("same", "a refresh reads the new value");

        await a.Cache.RemoveAsync<string>(Key, Ct);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        gate.SetResult();
        await b.Settled();
        (await b.Cache.GetAsync<string>(Key, Refreshing, Ct)).Should().BeNull();
        (await b.Cache.GetAsync<string>("second", Refreshing, Ct)).Should().Be("new");
    }

    [Fact]
    public async Task Two_peer_writes_in_a_row_leave_the_last_value()
    {
        using var peers = Peers();
        var (a, b) = await Holding(peers, Refreshing, "old");

        await a.Cache.SetAsync(Key, "new", Refreshing, Ct);
        await b.Settled();
        await a.Cache.SetAsync(Key, "newer", Refreshing, Ct);
        await b.Settled();

        (await b.Cache.GetAsync<string>(Key, Refreshing, Ct)).Should().Be("newer");
        Tokens(b.Subscribers).Should().BeEmpty();
    }

    [Fact]
    public async Task A_background_write_that_lands_moves_the_deadline_of_the_entry_it_stored()
    {
        using var peers = Peers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);

        (await a.Cache.SetAsync<string>(Key, "v", Background, Ct)).Should().BeTrue();
        a.Local.TryGetValue(Key, out var first).Should().BeTrue();
        await a.Settled();

        _clock.Advance(TimeSpan.FromSeconds(31));
        a.Local.TryGetValue(Key, out var held).Should().BeTrue("the landed write took the entry past the 30 s cap");
        held.Should().BeSameAs(first);
        Tokens(a.Subscribers).Should().BeEmpty();
        _clock.Advance(TimeSpan.FromMinutes(10));
        a.Local.TryGetValue(Key, out _).Should().BeFalse();
    }

    [Fact]
    public async Task A_background_write_still_pending_at_the_disconnected_cap_brings_nothing_back()
    {
        using var peers = Peers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        a.Inner.AfterWrite = gate.Task;
        (await a.Cache.SetAsync<string>(Key, "v", Background, Ct)).Should().BeTrue();

        _clock.Advance(TimeSpan.FromSeconds(31));
        a.Local.TryGetValue(Key, out _).Should().BeFalse("the cap ended the entry while its write was pending");
        gate.SetResult();
        await a.Settled();

        peers.Store.Values[Key].Should().Be("v");
        a.Local.TryGetValue(Key, out _).Should().BeFalse("the promotion finds the entry gone and brings nothing back");
    }

    [Fact]
    public async Task A_peers_write_takes_out_an_entry_whose_deadline_a_landed_write_moved()
    {
        using var peers = Peers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        (await a.Cache.SetAsync<string>(Key, "v", Background, Ct)).Should().BeTrue();
        await a.Settled();
        a.Local.TryGetValue(Key, out _).Should().BeTrue();

        (await b.Cache.SetAsync<string>(Key, "peer", Plain, Ct)).Should().BeTrue();

        a.Local.TryGetValue(Key, out _).Should().BeFalse();
        (await a.Cache.GetAsync<string>(Key, Plain, Ct)).Should().Be("peer");
    }

    [Fact]
    public async Task A_nodes_own_write_stays_in_its_local_tier()
    {
        using var peers = Peers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        peers.Add("b", clock: _clock, localClock: _clock);

        await a.Cache.SetAsync(Key, "v1", Plain, Ct);
        await a.Settled();
        var reads = a.Inner.SingleReads;

        (await a.Cache.GetAsync<string>(Key, Plain, Ct)).Should().Be("v1");
        a.Inner.SingleReads.Should().Be(reads);
    }

    [Fact]
    public async Task Lost_events_take_every_entry_out()
    {
        using var peers = Peers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        (await a.Cache.GetOrAddAsync("k1", _ => Task.FromResult<string?>("v"), Plain, Ct)).Should().Be("v");
        (await a.Cache.GetOrAddAsync("k2", _ => Task.FromResult<string?>("v"), Plain, Ct)).Should().Be("v");
        await a.Settled();

        a.Subject.Invalidate(MissedEventsReason.Lost);

        a.Local.TryGetValue("k1", out _).Should().BeFalse();
        a.Local.TryGetValue("k2", out _).Should().BeFalse();
    }

    [Fact]
    public async Task The_last_value_is_returned_when_the_shared_tier_and_the_generator_both_fail()
    {
        using var peers = Peers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        await WarmAsync(a, "v1");
        Expire(peers);

        (await a.Cache.GetOrAddAsync(Key, Throwing, FailSafe, Ct)).Should().Be("v1");
    }

    [Fact]
    public async Task A_peers_removal_is_never_answered_with_the_older_value()
    {
        using var peers = Peers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        await WarmAsync(a, "v1");

        await b.Cache.RemoveAsync<string>(Key, Ct);
        _clock.Advance(LocalLifetime * 2);

        var act = async () => await a.Cache.GetOrAddAsync(Key, Throwing, FailSafe, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task A_peers_removal_after_the_value_expired_locally_is_heard_too()
    {
        using var peers = Peers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        await WarmAsync(a, "v1");
        _clock.Advance(LocalLifetime * 2);
        (await a.Cache.GetAsync<string>(Key, FailSafe, Ct)).Should().Be("v1", "the shared tier still has it");
        _clock.Advance(LocalLifetime * 2);

        await b.Cache.RemoveAsync<string>(Key, Ct);

        var act = async () => await a.Cache.GetOrAddAsync(Key, Throwing, FailSafe, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task A_peers_write_is_never_answered_with_the_older_value()
    {
        using var peers = Peers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        await WarmAsync(a, "v1");

        await b.Cache.SetAsync(Key, "v2", FailSafe, Ct);
        await a.Settled();
        Expire(peers);

        string? value = null;
        try
        {
            value = await a.Cache.GetOrAddAsync(Key, Throwing, FailSafe, Ct);
        }
        catch (InvalidOperationException)
        {
            // Dropping the older value is as good as replacing it.
        }

        value.Should().NotBe("v1");
    }

    [Fact]
    public async Task Lost_events_drop_the_value_kept_for_a_failure()
    {
        using var peers = Peers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        await WarmAsync(a, "v1");

        a.Subject.Invalidate(MissedEventsReason.Lost);
        Expire(peers);

        var act = async () => await a.Cache.GetOrAddAsync(Key, Throwing, FailSafe, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_that_replaced_the_copy_a_peers_write_refreshes_stays_until_the_next_event(bool removed)
    {
        using var peers = Peers();
        var (a, b) = await Holding(peers, Refreshing, "old");
        var before = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        await a.Cache.SetAsync(Key, "peer", Refreshing, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);

        await b.Cache.SetAsync(Key, "own", Refreshing, Ct);
        if (removed)
        {
            await a.Cache.RemoveAsync<string>(Key, Ct);
        }

        b.Inner.Hold = null;
        gate.SetResult();
        await b.Settled();

        b.Local.TryGetValue(Key, out ICacheEntry<string?>? held).Should().Be(!removed);
        held?.Value.Should().Be("own");
        (await b.Cache.GetAsync<string>(Key, Refreshing, Ct)).Should().Be(removed ? null : "own");
        Tokens(b.Subscribers).Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Lost_events_told_while_a_refresh_reads_leave_no_copy_of_what_it_read(bool read)
    {
        using var peers = Peers();
        var (a, b) = await Holding(peers, Refreshing, "old");
        var before = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        if (read)
        {
            b.Inner.AfterNextRead = gate.Task;
        }
        else
        {
            b.Inner.Hold = gate.Task;
        }

        await a.Cache.SetAsync(Key, "peer", Refreshing, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);

        // A write whose event is among the lost ones.
        peers.Store.WriteQuietly(Key, "unheard");
        b.Subject.Invalidate(MissedEventsReason.Lost);
        gate.SetResult();
        await b.Settled();

        (await b.Cache.GetAsync<string>(Key, Refreshing, Ct)).Should().Be("unheard");
        Tokens(b.Subscribers).Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Only_a_cache_over_the_library_s_own_memory_cache_factory_shares(bool custom)
    {
        // A factory of its own may return a cache of the same type that hands the tokens of the entries it reads to the entry being made.
        using var peers = new CachePeers(_clock) { ListableLocal = true, StoresAgain = custom };
        var a = peers.Add("a", clock: _clock, localClock: _clock);

        await a.Cache.SetAsync(Key, "v", Plain, Ct);

        a.Local.Should().BeOfType<MemoryCache>();
        a.TookTokens.Should().Be(custom);
    }

    [Fact]
    public async Task A_write_that_returns_after_the_guard_and_before_the_observer_heard_a_peers_write_leaves_no_older_copy()
    {
        using var peers = new CachePeers(_clock) { ListableLocal = true, AutoDeliver = false };
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        await b.Cache.SetAsync(Key, "older", Plain, Ct);
        var held = new TaskCompletionSource();
        b.Inner.AfterWrite = held.Task;
        var write = b.Cache.SetAsync(Key, "own", Plain, Ct).AsTask();
        await a.Cache.SetAsync(Key, "peer", Plain, Ct);

        peers.Deliver(b.Subscribers.Single(o => o is TopicWatcher), a.Published[^1]);
        held.SetResult();
        await write;
        b.Local.TryGetValue(Key, out _).Should().BeFalse("the guard refused the write, and what the key held goes with it");
        peers.Deliver(Unplaced(b.Subscribers).Should().ContainSingle().Subject, a.Published[^1]);

        (await b.Cache.GetAsync<string>(Key, Plain, Ct)).Should().Be("peer");
        Tokens(b.Subscribers).Should().BeEmpty();
    }

    /// <summary>A merge of fields is built over the held hash, and only a token of its own tells that hash of a change: the hash cache never shares the observer.</summary>
    [Fact]
    public async Task A_hash_takes_a_token_of_its_own_where_a_string_takes_none()
    {
        using var cluster = new PeerCluster(_clock) { ListableLocal = true };
        var node = cluster.Add("a");

        await node.Cache.SetAsync<string>(Key, new Dictionary<string, string?> { ["f"] = "1" }, Plain, Ct);

        Tokens(node.Subscribers).Should().ContainSingle();
        Unplaced(node.Subscribers).Should().BeEmpty();
    }

    private static Task<string?> Throwing(CancellationToken token) => Task.FromException<string?>(new InvalidOperationException("down"));

    private static async Task WarmAsync(CachePeers.Node node, string value)
    {
        (await node.Cache.GetOrAddAsync(Key, _ => Task.FromResult<string?>(value), FailSafe, Ct)).Should().Be(value);
        await node.Settled();
    }

    /// <summary>The observers with no place on the topic, in the order they joined: a node's one observer of all its entries is one.</summary>
    private static IObserver<ICacheEvent>[] Unplaced(List<IObserver<ICacheEvent>> observers)
    {
        lock (observers)
        {
            return [.. observers.Where(o => o is not ITopicObserver<ICacheEvent>)];
        }
    }

    private static IObserver<ICacheEvent>[] Tokens(List<IObserver<ICacheEvent>> observers)
    {
        lock (observers)
        {
            return [.. observers.Where(o => o is ICacheChangeToken)];
        }
    }

    private CachePeers Peers() => new(_clock) { ListableLocal = true };

    /// <summary>Node a wrote the value and node b read it, so b holds it locally.</summary>
    private async Task<(CachePeers.Node A, CachePeers.Node B)> Holding(CachePeers peers, CachePolicy policy, string value)
    {
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        await a.Cache.SetAsync(Key, value, policy, Ct);
        await a.Settled();
        (await b.Cache.GetAsync<string>(Key, policy, Ct)).Should().Be(value);
        await b.Settled();
        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        return (a, b);
    }

    /// <summary>The value leaves the shared tier quietly and its local copy expires, as both lifetimes ending would.</summary>
    private void Expire(CachePeers peers)
    {
        peers.Store.Values.Clear();
        _clock.Advance(LocalLifetime * 2);
    }

    /// <summary>Gives equal strings the same entry of the library's own kind, whatever their keys.</summary>
    private sealed class OneEntryFactory : ICacheEntryFactory
    {
        private readonly CacheEntryFactory _inner = new();
        private readonly Dictionary<(object, DateTimeOffset), object> _made = [];

        public ICacheEntry<T> Create<T>(T value, DateTimeOffset expiration, IDictionary<string, string?>? properties = null)
        {
            if (value is not string)
            {
                return _inner.Create(value, expiration, properties);
            }

            lock (_made)
            {
                if (!_made.TryGetValue((value, expiration), out var made))
                {
                    made = _inner.Create(value, expiration, properties);
                    _made.Add((value, expiration), made);
                }

                return (ICacheEntry<T>)made;
            }
        }
    }
}
