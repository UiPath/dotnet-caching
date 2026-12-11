using System.Reflection;
using Microsoft.Extensions.Caching.Memory;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

public class MemoryOnlyWriteTests
{
    private static readonly ManualTimeProvider Clock = new();
    private static readonly CachePolicy BackgroundWrite = new() { BackgroundDistributedWrite = true };

    public static TheoryData<string> Orderings => ["none", "background policy", "tracked fills"];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(Orderings))]
    public async Task A_set_keeps_the_value_locally_and_announces_it(string ordering)
    {
        using var peers = new CachePeers(Clock);
        var node = peers.Add("a", shared: false);
        var policy = Order(node.Cache, ordering);

        (await node.Cache.SetAsync<string>("k", "v", policy, Ct)).Should().BeTrue();

        (await node.Cache.GetAsync<string>("k", Ct)).Should().Be("v");
        node.Published.Should().Contain(e => e.Key == "k");
    }

    [Theory]
    [MemberData(nameof(Orderings))]
    public async Task A_set_replaces_a_kept_value(string ordering)
    {
        using var cache = InMemoryMultilayer.Cache(clock: Clock);
        var policy = Order(cache, ordering);
        await cache.SetAsync<string>("k", "old", policy, Ct);

        (await cache.SetAsync<string>("k", "new", policy, Ct)).Should().BeTrue();

        (await cache.GetAsync<string>("k", Ct)).Should().Be("new");
    }

    [Fact]
    public async Task A_set_with_an_expiration_keeps_the_value_until_it_passes()
    {
        var clock = new ManualTimeProvider();
        using var cache = InMemoryMultilayer.Cache(clock: clock);

        (await cache.SetAsync<string>("k", "v", TimeSpan.FromMinutes(1), null, Ct)).Should().BeTrue();
        (await cache.GetAsync<string>("k", Ct)).Should().Be("v");
        clock.Advance(TimeSpan.FromMinutes(2));

        (await cache.GetAsync<string>("k", Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_set_the_topic_refuses_to_announce_still_keeps_the_value_and_reports_false()
    {
        using var peers = new CachePeers(Clock);
        var node = peers.Add("a", shared: false);
        node.PublishRefused = true;

        (await node.Cache.SetAsync<string>("k", "v", null, Ct)).Should().BeFalse();

        (await node.Cache.GetAsync<string>("k", Ct)).Should().Be("v");
    }

    [Fact]
    public async Task A_set_waits_for_a_slow_announcement_and_reports_its_outcome()
    {
        using var peers = new CachePeers(Clock);
        var node = peers.Add("a", shared: false);
        var gate = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        node.PublishGate = gate.Task;

        var pending = node.Cache.SetAsync<string>("k", "v", null, Ct).AsTask();

        pending.IsCompleted.Should().BeFalse();
        (await node.Cache.GetAsync<string>("k", Ct)).Should().Be("v");
        gate.SetResult(true);
        (await pending).Should().BeTrue();
    }

    [Fact]
    public async Task A_set_whose_announcement_is_refused_late_reports_false()
    {
        using var peers = new CachePeers(Clock);
        var node = peers.Add("a", shared: false);
        var gate = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        node.PublishGate = gate.Task;

        var pending = node.Cache.SetAsync<string>("k", "v", null, Ct).AsTask();
        gate.SetResult(false);

        (await pending).Should().BeFalse();
    }

    [Fact]
    public async Task A_set_the_local_tier_refuses_reports_false()
    {
        using var peers = new CachePeers(Clock);
        var node = peers.Add("a", shared: false);
        node.BeforeCommit = _ => throw new InvalidOperationException("local tier");

        (await node.Cache.SetAsync<string>("k", "v", null, Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_set_of_a_type_the_cache_cannot_keep_faults_its_task()
    {
        using var cache = InMemoryMultilayer.Cache(clock: Clock);
        ValueTask<bool> pending = default;

        var call = () => { pending = cache.SetAsync<int>("k", 1, null, Ct); };

        call.Should().NotThrow("the refusal is the task's");
        await FluentActions.Awaiting(async () => await pending).Should().ThrowAsync<NotCacheableException>();
    }

    [Fact]
    public async Task A_set_neither_reads_nor_writes_the_inner_cache()
    {
        using var cache = InMemoryMultilayer.Cache(clock: Clock);
        var inner = ReplaceInner(cache);

        (await cache.SetAsync<string>("k", "v", null, Ct)).Should().BeTrue();

        inner.ReceivedCalls().Should().BeEmpty();
    }

    [Fact]
    public async Task A_set_over_an_inner_tier_writes_it()
    {
        using var peers = new CachePeers(Clock);
        var node = peers.Add("a");

        (await node.Cache.SetAsync<string>("k", "v", null, Ct)).Should().BeTrue();

        peers.Store.Values.Should().ContainKey("k");
        (await node.Cache.GetAsync<string>("k", Ct)).Should().Be("v");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_null_set_removes_the_entry_unless_null_values_are_cached(bool cacheNullValues)
    {
        using var cache = InMemoryMultilayer.Cache(new InMemoryCacheOptions { CacheNullValues = cacheNullValues }, clock: Clock);
        await cache.SetAsync<string>("k", "v", null, Ct);

        (await cache.SetAsync<string>("k", null, null, Ct)).Should().BeTrue();

        var entry = await cache.GetCacheEntryAsync<string>("k", null, Ct);
        entry.Value.Should().BeNull();
        entry.Found.Should().Be(cacheNullValues);
    }

    [Fact]
    public async Task A_remove_clears_the_local_entry_and_announces_it()
    {
        using var peers = new CachePeers(Clock);
        var node = peers.Add("a", shared: false);
        await node.Cache.SetAsync<string>("k", "v", null, Ct);
        node.Published.Clear();

        (await node.Cache.RemoveAsync<string>("k", Ct)).Should().BeTrue();

        (await node.Cache.GetAsync<string>("k", Ct)).Should().BeNull();
        node.Published.Should().ContainSingle(e => e.Key == "k");
    }

    [Fact]
    public async Task A_remove_tells_a_peer_to_drop_its_copy()
    {
        using var peers = new CachePeers(Clock);
        var a = peers.Add("a", shared: false);
        var b = peers.Add("b", shared: false);
        await b.Cache.SetAsync<string>("k", "v", null, Ct);

        (await a.Cache.RemoveAsync<string>("k", Ct)).Should().BeTrue();

        b.Local.TryGetValue("k", out ICacheEntry<string>? _).Should().BeFalse();
    }

    [Fact]
    public async Task A_remove_while_fills_are_tracked_clears_the_entry()
    {
        using var cache = InMemoryMultilayer.Cache(clock: Clock);
        Order(cache, "tracked fills");
        await cache.SetAsync<string>("k", "v", null, Ct);

        (await cache.RemoveAsync<string>("k", Ct)).Should().BeTrue();

        (await cache.GetAsync<string>("k", Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_remove_neither_reads_nor_writes_the_inner_cache()
    {
        using var cache = InMemoryMultilayer.Cache(clock: Clock);
        await cache.SetAsync<string>("k", "v", null, Ct);
        var inner = ReplaceInner(cache);

        (await cache.RemoveAsync<string>("k", Ct)).Should().BeTrue();

        inner.ReceivedCalls().Should().BeEmpty();
    }

    [Fact]
    public async Task A_remove_over_an_inner_tier_deletes_from_it()
    {
        using var peers = new CachePeers(Clock);
        var node = peers.Add("a");
        await node.Cache.SetAsync<string>("k", "v", null, Ct);
        peers.Store.Values.Should().ContainKey("k");

        (await node.Cache.RemoveAsync<string>("k", Ct)).Should().BeTrue();

        peers.Store.Values.Should().NotContainKey("k");
        (await node.Cache.GetAsync<string>("k", Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_remove_waits_for_a_slow_announcement()
    {
        using var peers = new CachePeers(Clock);
        var node = peers.Add("a", shared: false);
        await node.Cache.SetAsync<string>("k", "v", null, Ct);
        var gate = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        node.PublishGate = gate.Task;

        var pending = node.Cache.RemoveAsync<string>("k", Ct).AsTask();

        pending.IsCompleted.Should().BeFalse();
        (await node.Cache.GetAsync<string>("k", Ct)).Should().BeNull();
        gate.SetResult(true);
        (await pending).Should().BeTrue();
    }

    [Fact]
    public async Task A_remove_whose_announcement_fails_late_reports_false()
    {
        using var peers = new CachePeers(Clock);
        var node = peers.Add("a", shared: false);
        await node.Cache.SetAsync<string>("k", "v", null, Ct);
        var gate = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        node.PublishGate = gate.Task;

        var pending = node.Cache.RemoveAsync<string>("k", Ct).AsTask();
        gate.SetException(new InvalidOperationException("announcement"));

        (await pending).Should().BeFalse();
    }

    [Fact]
    public async Task A_remove_whose_announcement_is_cancelled_late_reports_false()
    {
        using var peers = new CachePeers(Clock);
        var node = peers.Add("a", shared: false);
        await node.Cache.SetAsync<string>("k", "v", null, Ct);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var gate = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        node.PublishGate = gate.Task;

        var pending = node.Cache.RemoveAsync<string>("k", cancel.Token).AsTask();
        await cancel.CancelAsync();
        gate.SetCanceled(cancel.Token);

        (await pending).Should().BeFalse();
    }

    [Fact]
    public async Task A_remove_the_local_tier_refuses_reports_false()
    {
        using var peers = new CachePeers(Clock);
        var node = peers.Add("a", shared: false);
        await node.Cache.SetAsync<string>("k", "v", null, Ct);
        node.RemoveThrows = true;

        (await node.Cache.RemoveAsync<string>("k", Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_batch_generator_past_the_factory_timeout_is_reported_under_the_batch_key()
    {
        var clock = new ManualTimeProvider();
        var telemetry = new RecordingTelemetryProvider();
        using var peers = new CachePeers(clock);
        var node = peers.Add("a", telemetry: telemetry, shared: false, clock: clock, localClock: clock);
        var policy = new CachePolicy { FactoryTimeout = TimeSpan.FromMilliseconds(50) };

        var pending = node.Cache.GetOrAddAsync<string, long>(
            [new((CacheKey)"a", 1L), new((CacheKey)"b", 2L)],
            async (_, token) =>
            {
                await new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task.WaitAsync(token);
                return [];
            },
            policy,
            Ct).AsTask();
        clock.Advance(policy.FactoryTimeout.Value);

        await FluentActions.Awaiting(() => pending).Should().ThrowAsync<TimeoutException>();
        var timedOut = telemetry.Events.Should().ContainSingle(e => e.Name == "uipath.caching.factory.timed_out").Subject;
        timedOut.Properties!["cache.key"].Should().StartWith("batch:");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_batch_generator_inside_the_factory_timeout_or_with_none_returns_its_values_and_reports_no_timeout(bool timeoutSet)
    {
        var clock = new ManualTimeProvider();
        var telemetry = new RecordingTelemetryProvider();
        using var peers = new CachePeers(clock);
        var node = peers.Add("a", telemetry: telemetry, shared: false, clock: clock, localClock: clock);
        var policy = timeoutSet ? new CachePolicy { FactoryTimeout = TimeSpan.FromSeconds(5) } : null;

        var result = await node.Cache.GetOrAddAsync<string, long>(
            [new((CacheKey)"a", 1L), new((CacheKey)"b", 2L)],
            (states, _) => Task.FromResult(states.Select(s => new KeyValuePair<long, string?>(s, $"gen:{s}")).ToArray()),
            policy,
            Ct);

        result.Select(r => r.Value).Should().Equal("gen:1", "gen:2");
        telemetry.Events.Should().NotContain(e => e.Name == "uipath.caching.factory.timed_out");
        (await node.Cache.GetAsync<string>("a", Ct)).Should().Be("gen:1");
    }

    // Puts the cache in the ordering the case names: a background write policy for the write, or tracked fills for the cache.
    private static CachePolicy? Order(MultilayerCache cache, string ordering)
    {
        if (ordering == "tracked fills")
        {
            var background = typeof(MultilayerCacheBase).GetField("_background", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(cache)!;
            background.GetType().GetMethod("Track")!.Invoke(background, null);
            cache.FillsTracked.Should().BeTrue();
        }

        return ordering == "background policy" ? BackgroundWrite : null;
    }

    private static ICache ReplaceInner(MultilayerCache cache)
    {
        var inner = Substitute.For<ICache>();
        typeof(MultilayerCache).GetField("_innerCache", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(cache, inner);
        return inner;
    }
}
