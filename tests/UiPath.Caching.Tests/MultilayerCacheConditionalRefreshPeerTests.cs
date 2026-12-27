using UiPath.Caching.Config;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

/// <summary>Conditional refresh across nodes that share an inner tier and a bus: a peer's removal fences a NotModified, and its store writes in the foreground.</summary>
public class MultilayerCacheConditionalRefreshPeerTests
{
    private static readonly CacheKey Key = new("k");
    private static readonly TimeSpan LocalLifetime = TimeSpan.FromMilliseconds(100);
    private static readonly CachePolicy FailSafe = new() { FailSafeEnabled = true, LocalExpiration = LocalLifetime, FailSafeCooldown = TimeSpan.Zero };
    private static readonly CachePolicy Background = CachePolicyMerger.Merge(new CachePolicy { BackgroundDistributedWrite = true }, FailSafe);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private readonly List<GeneratorContext<string>> _contexts = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_NotModified_whose_previous_value_a_peer_event_dropped_runs_the_generator_again()
    {
        using var peers = new CachePeers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        await WarmAsync(a, FailSafe);
        Expire(peers);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var call = ((ICache)a.Cache).GetOrAddAsync(Key, 0, FirstGated(started, release), FailSafe, Ct).AsTask();
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10), Ct);
        await b.Cache.RemoveAsync<string>(Key, Ct);
        await a.Settled();
        release.SetResult();

        (await call).Should().Be("v2");
        _contexts.Should().HaveCount(2);
        _contexts[0].PreviousValue.Should().Be("v1");
        _contexts[1].HasPreviousValue.Should().BeFalse("the peer's removal dropped the kept value the NotModified confirmed");
    }

    [Fact]
    public Task A_confirmed_miss_refused_by_a_tombstone_fetches_a_fresh_value() => AssertFencedRegenerationAsync(FailSafe);

    [Fact]
    public Task A_regeneration_after_a_tombstone_is_stored_by_a_background_fill() => AssertFencedRegenerationAsync(Background);

    [Fact]
    public async Task A_removal_between_the_generators_answer_and_the_store_runs_the_generator_again_and_fills_the_shared_tier()
    {
        using var peers = new CachePeers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        await WarmAsync(a, FailSafe);
        Expire(peers);
        a.Cache.ConfirmedStoreStarting = () => a.Cache.RemoveAsync<string>(Key, Ct).AsTask().GetAwaiter().GetResult();

        await AssertRegeneratesAndFillsAsync(peers, a);
    }

    [Fact]
    public async Task A_NotModified_store_writes_in_the_foreground_under_BackgroundDistributedWrite()
    {
        using var peers = new CachePeers();
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        await WarmAsync(a, Background);
        await CachePeers.Until(() => !CachePeers.WriteInFlight(a.Cache, "k"));
        Expire(peers);
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        a.Inner.AfterWrite = hold.Task;

        var call = ((ICache)a.Cache).GetOrAddAsync<string, int>(Key, 0, (_, context, _) => Task.FromResult(context.NotModified()), Background, Ct).AsTask();
        await peers.Store.Changes.WaitUntil(() => peers.Store.Values.TryGetValue("k", out var stored) && Equals(stored, "v1")).WaitAsync(TimeSpan.FromSeconds(10), Ct);

        call.IsCompleted.Should().BeFalse("the caller waits for the inner write of a NotModified, which runs under the late-store guard");
        hold.SetResult();
        (await call).Should().Be("v1");
        PeerChanges.Of(a.Published.Last()).Should().Be(PeerChangeKinds.None, "a generated value is no write");
    }

    [Fact]
    public async Task An_entry_from_a_delegating_factory_not_read_within_the_idle_window_is_dropped_on_a_peer_write()
    {
        using var peers = new CachePeers(_clock);
        var telemetry = new RecordingTelemetryProvider();
        var clock = new ManualTimeProvider(_clock.GetUtcNow());
        var window = new CachePolicy { LocalExpiration = TimeSpan.FromMinutes(10) };
        var a = peers.Add("a");
        var b = peers.Add("b", new InMemoryRedisCacheOptions { EntryFactory = new DelegatingCacheEntryFactory() }, telemetry, clock);
        (await ((ICache)b.Cache).GetOrAddAsync<string, int>(Key, 0, static (_, context, _) => Task.FromResult(context.Modified("old", "e1")), window, Ct)).Should().Be("old");
        await b.Settled();
        var before = b.Inner.SingleReads;
        peers.AutoDeliver = false;
        await a.Cache.SetAsync(Key, "new", null, Ct);
        var set = a.Published[^1];

        clock.Advance(TimeSpan.FromMinutes(11));
        peers.Deliver(b, set);
        await b.Settled(outcomes: 1).WaitAsync(TimeSpan.FromSeconds(10), Ct);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        b.Inner.SingleReads.Should().Be(before, "an idle entry starts no refresh read");
        telemetry.Metrics.Where(m => m.Name == "uipath.caching.peer_refresh.dropped").Select(m => m.Properties!["reason"]).Should().Equal("idle");
    }

    private static async Task WarmAsync(CachePeers.Node node, CachePolicy policy)
    {
        (await ((ICache)node.Cache).GetOrAddAsync<string, int>(Key, 0, static (_, context, _) => Task.FromResult(context.Modified("v1", "e1")), policy, Ct)).Should().Be("v1");
        await node.Settled();
    }

    private async Task AssertFencedRegenerationAsync(CachePolicy policy)
    {
        using var peers = new CachePeers { Fenced = true };
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        await WarmAsync(a, FailSafe);
        Expire(peers);
        var warmFills = a.Inner.GeneratorAges.Count;
        var grace = TimeSpan.FromSeconds(30);
        DateTimeOffset? removedAt = null;
        a.Inner.ReadTombstone = _ => removedAt is { } removed ? ((long)grace.TotalMilliseconds, grace - (_clock.GetUtcNow() - removed)) : null;

        void RemoveDuringConfirmation()
        {
            _clock.Advance(TimeSpan.FromSeconds(3));
            removedAt = _clock.GetUtcNow();
            _clock.Advance(TimeSpan.FromSeconds(2));
        }

        await AssertRegeneratesAndFillsAsync(peers, a, policy, RemoveDuringConfirmation, () => _clock.Advance(TimeSpan.FromSeconds(1)));

        a.Inner.GeneratorAges.Skip(warmFills).Should().Equal(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(1));
    }

    private async Task AssertRegeneratesAndFillsAsync(CachePeers peers, CachePeers.Node node, CachePolicy? policy = null, Action? beforeConfirmation = null, Action? beforeRegeneration = null)
    {
        Task<GeneratorResult<string>> Generate(int _, GeneratorContext<string> context, CancellationToken token)
        {
            _contexts.Add(context);
            if (_contexts.Count == 1)
            {
                beforeConfirmation?.Invoke();
                return Task.FromResult(context.NotModified());
            }

            beforeRegeneration?.Invoke();
            return Task.FromResult(context.Modified("v2"));
        }

        var value = await ((ICache)node.Cache).GetOrAddAsync<string, int>(Key, 0, Generate, policy ?? FailSafe, Ct);
        await node.Settled();

        value.Should().Be("v2");
        _contexts.Should().HaveCount(2);
        _contexts[0].PreviousValue.Should().Be("v1");
        _contexts[1].HasPreviousValue.Should().BeFalse();
        peers.Store.Values.Should().ContainKey("k").WhoseValue.Should().Be("v2");
    }

    /// <summary>The value leaves the inner tier quietly and its local copy expires, as both lifetimes ending would.</summary>
    private void Expire(CachePeers peers)
    {
        peers.Store.Values.Clear();
        _clock.Advance(LocalLifetime * 2);
    }

    /// <summary>The first call signals, waits for the release and answers NotModified; a later call answers a new value at once.</summary>
    private Func<int, GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> FirstGated(TaskCompletionSource started, TaskCompletionSource release) =>
        async (_, context, _) =>
        {
            _contexts.Add(context);
            if (_contexts.Count > 1)
            {
                return context.Modified("v2");
            }

            started.SetResult();
            await release.Task;
            return context.NotModified();
        };
}
