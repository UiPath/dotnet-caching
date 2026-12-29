using UiPath.Caching.Negotiation;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

public sealed class CacheClearTests : IDisposable
{
    private static readonly TimeSpan Hour = TimeSpan.FromHours(1);
    private static readonly TimeSpan LocalLifetime = TimeSpan.FromMilliseconds(100);
    private static readonly CachePolicy FailSafe = new() { FailSafeEnabled = true, LocalExpiration = LocalLifetime, FailSafeCooldown = TimeSpan.Zero };

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly List<CachePeers> _clusters = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_clear_needs_a_prefix_key_strategy()
    {
        var cache = new Cache<Item>(MemoryOnly().Cache, new DefaultCacheKeyStrategy());

        var act = async () => await cache.ClearAsync(Ct);

        await act.Should().ThrowAsync<NotSupportedException>().WithMessage("*DefaultCacheKeyStrategy*");
    }

    [Fact]
    public async Task A_clear_with_a_custom_strategy_that_declares_a_prefix_removes_only_its_keys()
    {
        var node = MemoryOnly();
        var roles = new Cache<Item>(node.Cache, new Custom("roles", opaque: false));
        var neighbour = new Cache<Item>(node.Cache, new Custom("rolesx", opaque: false));
        await roles.SetAsync("a", new Item(1), Hour, Ct);
        await neighbour.SetAsync("a", new Item(2), Hour, Ct);

        await roles.ClearAsync(Ct);

        (await roles.GetAsync("a", Ct)).Should().BeNull();
        (await neighbour.GetAsync("a", Ct)).Should().NotBeNull();
    }

    [Fact]
    public async Task A_clear_with_an_opaque_key_strategy_is_refused_and_removes_nothing()
    {
        var node = MemoryOnly();
        var cache = new Cache<Item>(node.Cache, new Custom("roles", opaque: true));
        await cache.SetAsync("a", new Item(1), Hour, Ct);

        var act = async () => await cache.ClearAsync(Ct);

        await act.Should().ThrowAsync<NotSupportedException>().WithMessage("*opaque key layout*");
        (await cache.GetAsync("a", Ct)).Should().NotBeNull();
    }

    [Fact]
    public async Task A_clear_with_a_strategy_whose_prefix_an_ordinary_key_loses_is_refused_and_removes_nothing()
    {
        var node = MemoryOnly();
        var cache = new Cache<Item>(node.Cache, new Custom("Roles", opaque: false));
        await cache.SetAsync("a", new Item(1), Hour, Ct);

        var act = async () => await cache.ClearAsync(Ct);

        await act.Should().ThrowAsync<NotSupportedException>().WithMessage("*unchanged name*");
        (await cache.GetAsync("a", Ct)).Should().NotBeNull();
    }

    [Fact]
    public async Task A_clear_with_a_mixed_case_prefix_strategy_removes_the_keys_written_the_ordinary_way()
    {
        var node = MemoryOnly();
        var roles = new Cache<Item>(node.Cache, Prefix("Roles"));
        var neighbour = new Cache<Item>(node.Cache, Prefix("Rolesx"));
        await roles.SetAsync("A1", new Item(1), Hour, Ct);
        await roles.SetAsync("b2", new Item(2), Hour, Ct);
        await neighbour.SetAsync("A1", new Item(3), Hour, Ct);

        await roles.ClearAsync(Ct);

        (await roles.GetAsync("A1", Ct)).Should().BeNull();
        (await roles.GetAsync("b2", Ct)).Should().BeNull();
        (await neighbour.GetAsync("A1", Ct)).Should().NotBeNull();
    }

    [Fact]
    public async Task A_clear_with_a_strategy_that_throws_on_a_probe_is_refused_with_what_it_threw()
    {
        var keys = new Throwing();

        var clear = async () => await new Cache<Item>(MemoryOnly().Cache, keys).ClearAsync(Ct);
        var register = () => FactoryCacheKeyspace.PrefixOf(CacheDefinition.Create<Item>("units", KnownCacheProviderNames.Redis, keys));

        (await clear.Should().ThrowAsync<NotSupportedException>().WithMessage("*Throwing*")).WithInnerException<FormatException>();
        register.Should().Throw<ArgumentException>().WithParameterName("definition").WithMessage("*'units'*Throwing*").WithInnerException<FormatException>();
    }

    [Fact]
    public async Task A_clear_finds_keys_behind_a_custom_key_strategy_of_the_cache_tier()
    {
        var peers = Cluster();
        var node = peers.Add("a", new InMemoryRedisCacheOptions { CacheKeyStrategy = new Custom("app", opaque: false) }, clock: _clock, localClock: _clock);
        var cache = new Cache<Item>(node.Cache, Prefix("roles"));
        await cache.SetAsync("a", new Item(1), Hour, Ct);
        await node.Settled();
        peers.Store.Values.Keys.Should().BeEquivalentTo("app:roles:a");

        await cache.ClearAsync(Ct);

        (await cache.GetAsync("a", Ct)).Should().BeNull();
        peers.Store.Values.Should().BeEmpty();
    }

    [Fact]
    public async Task A_clear_of_a_cache_that_cannot_find_its_keys_by_prefix_is_refused()
    {
        var cache = new Cache<Item>(Substitute.For<ICache>(), Prefix("roles"));

        var act = async () => await cache.ClearAsync(Ct);

        await act.Should().ThrowAsync<NotSupportedException>();
    }

    [Fact]
    public async Task A_clear_on_a_disabled_provider_returns()
    {
        var cache = new Cache<Item>(NullCache.Instance, Prefix("roles"));

        var act = async () => await cache.ClearAsync(Ct);

        await act.Should().NotThrowAsync();
    }

    [Fact]
    public async Task A_memory_only_clear_removes_this_nodes_entries_under_the_prefix()
    {
        var node = MemoryOnly();
        var roles = new Cache<Item>(node.Cache, Prefix("roles"));
        var neighbour = new Cache<Item>(node.Cache, Prefix("rolesx"));
        await roles.SetAsync("a", new Item(1), Hour, Ct);
        await neighbour.SetAsync("a", new Item(2), Hour, Ct);

        await roles.ClearAsync(Ct);

        (await roles.GetAsync("a", Ct)).Should().BeNull();
        (await neighbour.GetAsync("a", Ct)).Should().NotBeNull();
    }

    [Fact]
    public async Task A_clear_removes_the_keys_of_the_shared_tier_that_this_node_never_held()
    {
        var (peers, node) = Layered();
        peers.Store.WriteQuietly("roles:a", new Item(1));
        peers.Store.WriteQuietly("rolesx:a", new Item(2));

        await new Cache<Item>(node.Cache, Prefix("roles")).ClearAsync(Ct);

        peers.Store.Values.Keys.Should().BeEquivalentTo("rolesx:a");
    }

    [Fact]
    public async Task A_clear_drops_the_local_copy_of_a_key_the_shared_tier_no_longer_holds()
    {
        var (peers, node) = Layered();
        // No event reaches the node itself, so only the local pass can drop its copy.
        peers.AutoDeliver = false;
        var cache = new Cache<Item>(node.Cache, Prefix("roles"), FailSafe);
        await cache.SetAsync("a", new Item(1), Hour, Ct);
        await node.Settled();
        peers.Store.RemoveQuietly("roles:a");

        await cache.ClearAsync(Ct);

        (await cache.GetAsync("a", Ct)).Should().BeNull();
        _clock.Advance(LocalLifetime * 2);
        await ShouldHaveNoCopyAsync(cache);
    }

    [Fact]
    public async Task A_clear_drops_the_fail_safe_copy_of_a_key_whose_local_entry_is_gone()
    {
        // No event reaches the node here, so only the listing of the fail-safe copies can find this one.
        var node = MemoryOnly();
        var cache = new Cache<Item>(node.Cache, Prefix("roles"), FailSafe);
        await cache.SetAsync("a", new Item(1), Hour, Ct);
        await node.Settled();
        _clock.Advance(LocalLifetime * 2);

        // The read of an expired entry takes it out of the local tier, so only the fail-safe copy is left under the key.
        node.Local.TryGetValue("roles:a", out _).Should().BeFalse();

        await cache.ClearAsync(Ct);

        await ShouldHaveNoCopyAsync(cache);
    }

    [Fact]
    public async Task A_clear_on_one_node_drops_the_fail_safe_copy_a_peer_keeps_of_an_unlisted_key()
    {
        var peers = Cluster();
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        var onB = new Cache<Item>(b.Cache, Prefix("roles"), FailSafe);
        await onB.SetAsync("a", new Item(1), Hour, Ct);
        await b.Settled();
        peers.Store.RemoveQuietly("roles:a");
        _clock.Advance(LocalLifetime * 2);

        await new Cache<Item>(a.Cache, Prefix("roles")).ClearAsync(Ct);

        await ShouldHaveNoCopyAsync(onB);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    public async Task A_clear_stops_the_generators_that_run_on_its_node(bool layered, bool backgroundWrite)
    {
        var peers = Cluster();
        // No event reaches the node itself.
        peers.AutoDeliver = false;
        var node = peers.Add("a", clock: _clock, localClock: _clock, shared: layered);
        var policy = new CachePolicy { BackgroundDistributedWrite = backgroundWrite };
        var (roles, neighbour) = (new Cache<Item>(node.Cache, Prefix("roles"), policy), new Cache<Item>(node.Cache, Prefix("rolesx"), policy));
        var release = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var stopped = roles.GetOrAddAsync("a", _ => release.Task, token: Ct).AsTask();
        var kept = neighbour.GetOrAddAsync("a", _ => release.Task, token: Ct).AsTask();

        await roles.ClearAsync(Ct);
        release.SetResult(new Item(1));

        (await stopped).Should().Be(new Item(1));
        (await kept).Should().Be(new Item(1));
        await node.Settled();
        (await roles.GetAsync("a", Ct)).Should().BeNull();
        (await neighbour.GetAsync("a", Ct)).Should().Be(new Item(1), "the clear is of another prefix");
        peers.Store.Values.Keys.Should().NotContain("roles:a").And.HaveCount(layered ? 1 : 0);
    }

    [Fact]
    public async Task A_clear_removes_in_pages_of_500()
    {
        var (peers, node) = Layered();
        var cache = new Cache<Item>(node.Cache, Prefix("roles"));
        for (var i = 0; i < 1200; i++)
        {
            await cache.SetAsync($"k{i}", new Item(i), Hour, Ct);
        }

        await node.Settled();
        peers.Store.Values.Clear();

        await cache.ClearAsync(Ct);

        node.Inner.RemovedBatches.Should().Equal(500, 500, 200);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_clear_finds_keys_behind_the_key_strategy_of_the_cache_tier(bool shared)
    {
        var peers = Cluster();
        peers.AutoDeliver = false;
        var node = peers.Add("a", new InMemoryRedisCacheOptions { CacheKeyStrategy = Prefix("app") }, clock: _clock, localClock: _clock, shared: shared);
        var cache = new Cache<Item>(node.Cache, Prefix("roles"));
        await cache.SetAsync("a", new Item(1), Hour, Ct);
        await node.Settled();

        await cache.ClearAsync(Ct);

        (await cache.GetAsync("a", Ct)).Should().BeNull();
        peers.Store.Values.Should().BeEmpty();
    }

    [Fact]
    public async Task A_clear_under_a_cache_tier_key_strategy_with_no_fixed_start_is_refused()
    {
        var peers = Cluster();
        var node = peers.Add("a", new InMemoryRedisCacheOptions { CacheKeyStrategy = Substitute.For<ICacheKeyStrategy>() }, clock: _clock);

        var act = async () => await new Cache<Item>(node.Cache, Prefix("roles")).ClearAsync(Ct);

        await act.Should().ThrowAsync<NotSupportedException>().WithMessage("*CacheKeyStrategy option of the provider*");
        node.Inner.Scanned.Should().BeEmpty();
    }

    [Fact]
    public async Task A_clear_searches_the_prefix_the_writes_used_after_the_option_changed()
    {
        var options = new InMemoryRedisCacheOptions { CacheKeyStrategy = Prefix("app") };
        var peers = Cluster();
        var node = peers.Add("a", options, clock: _clock, localClock: _clock);
        var cache = new Cache<Item>(node.Cache, Prefix("roles"));
        await cache.SetAsync("a", new Item(1), Hour, Ct);
        await node.Settled();
        options.CacheKeyStrategy = Prefix("other");

        await cache.ClearAsync(Ct);

        peers.Store.Values.Should().BeEmpty();
    }

    [Fact]
    public async Task A_clear_removes_a_held_write_that_lands_during_the_scan()
    {
        var (peers, node) = Layered();
        peers.AutoDeliver = false;
        var release = new TaskCompletionSource();
        node.Inner.BeforeWrite = release.Task;
        var cache = new Cache<Item>(node.Cache, Prefix("roles"), new CachePolicy { BackgroundDistributedWrite = true });
        await cache.SetAsync("a", new Item(1), Hour, Ct);
        node.Local.Remove("roles:a");

        // The scan has listed the store by now, so it misses the write that lands here.
        node.Inner.AfterScan = () =>
        {
            release.SetResult();
            return Task.CompletedTask;
        };
        await cache.ClearAsync(Ct);
        await node.Settled();

        peers.Store.Values.Should().BeEmpty();
    }

    [Fact]
    public async Task A_clear_whose_remove_fails_throws()
    {
        var (peers, node) = Layered();
        peers.Store.WriteQuietly("roles:a", new Item(1));
        node.Inner.RemovesFail = true;

        var act = async () => await new Cache<Item>(node.Cache, Prefix("roles")).ClearAsync(Ct);

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*'roles:'*");
    }

    [Fact]
    public async Task A_clear_whose_scan_fails_throws_what_the_scan_threw()
    {
        var (_, node) = Layered();
        node.Inner.ScanFails = new IOException("down");

        var act = async () => await new Cache<Item>(node.Cache, Prefix("roles")).ClearAsync(Ct);

        await act.Should().ThrowAsync<IOException>();
    }

    [Fact]
    public async Task A_cancelled_clear_throws()
    {
        var node = MemoryOnly();
        var cache = new Cache<Item>(node.Cache, Prefix("roles"));
        await cache.SetAsync("a", new Item(1), Hour, Ct);
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        var act = async () => await cache.ClearAsync(cancelled.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task A_cancelled_clear_with_nothing_to_remove_throws_and_announces_nothing()
    {
        var node = MemoryOnly();
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        var act = async () => await new Cache<Item>(node.Cache, Prefix("roles")).ClearAsync(cancelled.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        node.Published.Should().BeEmpty();
    }

    [Fact]
    public async Task A_cancelled_clear_does_not_start_a_scan()
    {
        var (_, node) = Layered();
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        var act = async () => await new Cache<Item>(node.Cache, Prefix("roles")).ClearAsync(cancelled.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        node.Inner.Scanned.Should().BeEmpty();
    }

    [Fact]
    public async Task A_clear_cancelled_during_a_scan_that_lists_nothing_announces_nothing()
    {
        var (_, node) = Layered();
        using var cancelled = new CancellationTokenSource();
        node.Inner.AfterScan = cancelled.CancelAsync;

        var act = async () => await new Cache<Item>(node.Cache, Prefix("roles")).ClearAsync(cancelled.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        node.Published.Should().BeEmpty();
    }

    [Fact]
    public async Task A_clear_drops_a_write_the_node_still_holds_for_replay()
    {
        var peers = Cluster();
        peers.Replays = true;
        peers.AutoDeliver = false;
        var node = peers.Add("a", new InMemoryRedisCacheOptions { DisconnectedWriteReplayLimit = 8 }, clock: _clock, localClock: _clock);
        var stamps = new WriteStampClock(_clock, Hour);
        var views = 0L;
        var view = new TaskCompletionSource();
        long Now() => _clock.GetUtcNow().ToUnixTimeMilliseconds();
        void TakeView()
        {
            node.Inner.ReplayView = new ReplayView(ReplayVerdict.Open, ++views);
            stamps.Observe(Now(), Now(), Now());
        }

        node.Inner.StampClock = stamps;
        node.Inner.StampNow = Now;
        node.Inner.Answer = call =>
        {
            peers.Store.WriteQuietly(call.Key, call.Value);
            return ReplayAnswer.Written;
        };
        TakeView();
        var cache = new Cache<Item>(node.Cache, Prefix("roles"));

        node.Inner.IsConnected = false;
        await cache.SetAsync("a", new Item(1), Hour, Ct);
        _clock.Advance(TimeSpan.FromSeconds(31));

        // The short local copy of a write made while disconnected has ended, so only the held write names the key.
        node.Local.TryGetValue("roles:a", out _).Should().BeFalse();
        node.Cache.ReplayQueued.Should().Be(1);

        // The replay waits for its view of the servers, so it runs after the clear.
        node.Inner.OnReadView = async () =>
        {
            await view.Task;
            TakeView();
        };
        node.Inner.IsConnected = true;
        await cache.ClearAsync(Ct);
        view.SetResult();
        await node.Cache.ReplayDrain.WaitAsync(Ct);

        peers.Store.Values.Should().BeEmpty();
        (await cache.GetAsync("a", Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_clear_drops_a_queued_write_whose_local_copy_is_gone()
    {
        var (peers, node) = Layered();
        peers.AutoDeliver = false;
        var release = new TaskCompletionSource();
        node.Inner.BeforeWrite = release.Task;
        var cache = new Cache<Item>(node.Cache, Prefix("roles"), new CachePolicy { BackgroundDistributedWrite = true });
        await cache.SetAsync("a", new Item(1), Hour, Ct);
        node.Local.Remove("roles:a");

        var clearing = cache.ClearAsync(Ct).AsTask();
        release.SetResult();
        await clearing;
        await node.Settled();

        peers.Store.Values.Should().BeEmpty();
        (await cache.GetAsync("a", Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData(false, true, "*cannot list its keys*")]
    [InlineData(true, false, "*shared tier cannot list*")]
    public async Task A_clear_that_cannot_be_finished_is_refused_before_anything_is_removed(bool listableLocal, bool scans, string message)
    {
        var peers = Cluster(listableLocal, scans);
        var node = peers.Add("a", clock: _clock, localClock: _clock);
        var cache = new Cache<Item>(node.Cache, Prefix("roles"));
        await cache.SetAsync("a", new Item(1), Hour, Ct);
        await node.Settled();
        var published = node.Published.Count;

        var act = async () => await cache.ClearAsync(Ct);

        await act.Should().ThrowAsync<NotSupportedException>().WithMessage(message);
        node.Inner.Scanned.Should().BeEmpty();
        node.Inner.RemovedBatches.Should().BeEmpty();
        node.Published.Should().HaveCount(published);
        peers.Store.Values.Keys.Should().BeEquivalentTo("roles:a");
        (await cache.GetAsync("a", Ct)).Should().NotBeNull();
    }

    [Fact]
    public async Task A_clear_of_an_empty_prefix_is_refused_before_any_scan_or_remove()
    {
        var (peers, node) = Layered();
        peers.Store.WriteQuietly("roles:a", new Item(1));

        var act = async () => await ((IPrefixClearCache)node.Cache).ClearAsync<Item>(string.Empty, Ct);

        await act.Should().ThrowExactlyAsync<ArgumentException>();
        node.Inner.Scanned.Should().BeEmpty();
        node.Inner.RemovedBatches.Should().BeEmpty();
        node.Published.Should().BeEmpty();
    }

    public void Dispose()
    {
        foreach (var cluster in _clusters)
        {
            cluster.Dispose();
        }
    }

    private static PrefixCacheKeyStrategy Prefix(string name) => new(name);

    private static async Task ShouldHaveNoCopyAsync(Cache<Item> cache)
    {
        var act = async () => await cache.GetOrAddAsync("a", _ => Task.FromException<Item?>(new IOException("down")), token: Ct);
        await act.Should().ThrowAsync<IOException>();
    }

    private CachePeers Cluster(bool listable = true, bool scans = true)
    {
        var peers = new CachePeers(_clock) { ListableLocal = listable, Scans = scans };
        _clusters.Add(peers);
        return peers;
    }

    private (CachePeers Peers, CachePeers.Node Node) Layered()
    {
        var peers = Cluster();
        return (peers, peers.Add("a", clock: _clock, localClock: _clock));
    }

    // As the memory provider is by default: no event reaches the node itself.
    private CachePeers.Node MemoryOnly()
    {
        var peers = Cluster();
        peers.AutoDeliver = false;
        return peers.Add("a", clock: _clock, localClock: _clock, shared: false);
    }

    public sealed record Item(int Value);

    private sealed class Throwing : ICacheKeyStrategy
    {
        public KeyLayout Layout { get; } = new(':', KeyPlacement.Prefix, "roles");

        public CacheKey GetCacheKey<T>(CacheKey key) => throw new FormatException("no tenant");
    }

    private sealed class Custom(string part, bool opaque) : ICacheKeyStrategy
    {
        public KeyLayout Layout { get; } = opaque ? KeyLayout.Opaque : new KeyLayout(':', KeyPlacement.Prefix, part);

        public CacheKey GetCacheKey<T>(CacheKey key) => key.WithName(part + ":" + key.Name);
    }
}
