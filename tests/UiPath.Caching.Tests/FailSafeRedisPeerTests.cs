using Microsoft.Extensions.Logging;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>Adoption of the shared tier's expired copy across nodes on one bus: a peer's change refuses or drops it, it never replaces a newer kept value, and a stale-aware read runs apart from an ordinary one.</summary>
public class FailSafeRedisPeerTests
{
    private static readonly CacheKey Key = new("k");
    private static readonly TimeSpan LocalLifetime = TimeSpan.FromMilliseconds(100);
    private static readonly CachePolicy Redis = new() { FailSafeEnabled = true, FailSafeDistributedEnabled = true, LocalExpiration = LocalLifetime, FailSafeCooldown = TimeSpan.Zero };
    private static readonly CachePolicy Ordinary = new() { LocalExpiration = LocalLifetime };

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_peer_event_for_the_key_drops_the_adopted_copy()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        (await b.Cache.GetOrAddAsync(Key, Throwing, Redis, Ct)).Should().Be("old", "b adopts the copy");

        await a.Cache.RemoveAsync<string>(Key, Ct);
        peers.Store.Stale.Clear();

        var act = async () => await b.Cache.GetOrAddAsync(Key, Throwing, Redis, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task Lost_events_drop_the_adopted_copy()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        (await b.Cache.GetOrAddAsync(Key, Throwing, Redis, Ct)).Should().Be("old");

        b.Subject.Invalidate(MissedEventsReason.Lost);
        peers.Store.Stale.Clear();

        var act = async () => await b.Cache.GetOrAddAsync(Key, Throwing, Redis, Ct);
        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    // Capturing the change generation after the inner read would let a copy survive a peer removal.
    [Fact]
    public async Task A_removal_heard_between_the_read_and_the_adoption_refuses_it()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        b.Inner.AfterNextRead = release.Task;

        var call = b.Cache.GetOrAddAsync(Key, Throwing, Redis, Ct).AsTask();
        await a.Cache.RemoveAsync<string>(Key, Ct);
        release.SetResult();

        var act = () => call;
        await act.Should().ThrowAsync<InvalidOperationException>("the removal was heard after the read began, so the copy is not adopted");
    }

    [Fact]
    public async Task Adoption_never_replaces_a_newer_kept_value()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        (await b.Cache.SetAsync(Key, "mine", Redis, Ct)).Should().BeTrue();
        await b.Settled();
        peers.Store.Values.Clear();
        _clock.Advance(LocalLifetime * 2);
        peers.Store.Stale[Key.Name] = ("old", _clock.GetUtcNow() - TimeSpan.FromHours(1), _clock.GetUtcNow() + TimeSpan.FromSeconds(30));

        (await b.Cache.GetOrAddAsync(Key, Throwing, Redis, Ct)).Should().Be("mine", "the kept value is newer than the copy");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_inner_cache_that_is_no_stale_copy_tier_never_gets_the_stale_aware_read(bool staleCopies)
    {
        using var peers = new CachePeers { StaleCopies = staleCopies };
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);

        var answer = await TryGetOrAddAsync(b, Redis);

        answer.Should().Be(staleCopies ? "old" : null, "only a tier that hands copies back makes the cache stale-eligible");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_plain_miss_drops_no_kept_value(bool adopted)
    {
        using var peers = new CachePeers { StaleCopies = true };
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        if (adopted)
        {
            CopyInTheSharedTier(peers);
            (await b.Cache.GetOrAddAsync(Key, Throwing, Redis, Ct)).Should().Be("old");
            peers.Store.Stale.Clear();
        }
        else
        {
            (await b.Cache.SetAsync(Key, "old", Redis, Ct)).Should().BeTrue();
            await b.Settled();
            peers.Store.Values.Clear();
            _clock.Advance(LocalLifetime * 2);
        }

        (await b.Cache.GetOrAddAsync(Key, Throwing, Redis, Ct)).Should().Be("old", "a plain miss of the shared tier changes nothing kept");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_stale_aware_caller_does_not_join_an_ordinary_inner_read(bool ordinaryFirst)
    {
        using var peers = new CachePeers { StaleCopies = true };
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        b.Inner.Hold = hold.Task;

        Task<string?> ordinary;
        Task<string?> stale;
        if (ordinaryFirst)
        {
            ordinary = TryGetOrAddAsync(b, Ordinary);
            stale = TryGetOrAddAsync(b, Redis);
        }
        else
        {
            stale = TryGetOrAddAsync(b, Redis);
            ordinary = TryGetOrAddAsync(b, Ordinary);
        }

        hold.SetResult();
        (await stale).Should().Be("old", "the stale-aware caller read for itself and adopted the copy");
        (await ordinary).Should().BeNull("the ordinary caller has no fallback to the shared copy");
        b.Inner.SingleReads.Should().Be(2, "two inner reads ran, one per table");
    }

    [Fact]
    public async Task A_cold_node_serves_the_Redis_copy_past_the_soft_timeout_and_stores_the_late_value()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        var soft = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, LocalExpiration = LocalLifetime, FailSafeCooldown = TimeSpan.Zero, FailSafeTimeout = TimeSpan.FromMilliseconds(50) };
        var release = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);

        var call = b.Cache.GetOrAddAsync(Key, _ => release.Task, soft, Ct).AsTask();
        await CachePeers.Until(() => _clock.HasTimerDueIn(TimeSpan.FromMilliseconds(50)));
        _clock.Advance(TimeSpan.FromSeconds(1));
        await CachePeers.Until(() => call.IsCompleted);

        (await call).Should().Be("old", "the soft timeout answers with the adopted copy");
        release.SetResult("new");
        await CachePeers.Until(() => b.Cache.LateGenerations == 0);
        await b.Settled();
        peers.Store.Values[Key.Name].Should().Be("new", "the late value is stored");
    }

    [Fact]
    public async Task A_caller_with_a_long_stale_age_that_joins_a_short_age_callers_read_still_adopts_and_is_served()
    {
        var (starter, joiner) = await JoinedAsync(starterAge: TimeSpan.FromSeconds(2), joinerAge: TimeSpan.FromHours(1));

        starter.Should().BeNull("the copy is five seconds stale and the starter allows two");
        joiner.Should().Be("old", "the adoption applied no caller's age, and the joiner allows an hour");
    }

    [Fact]
    public async Task A_caller_with_a_short_stale_age_that_joins_a_long_age_callers_read_gets_the_error()
    {
        var (starter, joiner) = await JoinedAsync(starterAge: TimeSpan.FromHours(1), joinerAge: TimeSpan.FromSeconds(2));

        starter.Should().Be("old");
        joiner.Should().BeNull("each caller applies its own age when it serves");
    }

    [Fact]
    public async Task A_removal_on_the_other_node_while_the_generator_runs_drops_the_adopted_copy()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var fail = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);

        var call = b.Cache.GetOrAddAsync(
            Key,
            _ =>
            {
                started.TrySetResult();
                return fail.Task;
            },
            Redis,
            Ct).AsTask();
        await started.Task;
        await a.Cache.RemoveAsync<string>(Key, Ct);
        peers.Store.Stale.Clear();
        fail.SetException(new InvalidOperationException("down"));

        var act = () => call;
        await act.Should().ThrowAsync<InvalidOperationException>("the removal heard after the adoption dropped the copy");
    }

    // A peer serves its adopted copy during cooldown until an event for the key clears it.
    [Fact]
    public async Task A_generated_value_that_replaces_the_Redis_copy_ends_a_peers_cooldown_on_it()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var a = peers.Add("a", clock: _clock, localClock: _clock);
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        var cooling = new CachePolicy { FailSafeEnabled = true, FailSafeDistributedEnabled = true, LocalExpiration = LocalLifetime, FailSafeCooldown = TimeSpan.FromMinutes(1) };
        (await a.Cache.GetOrAddAsync(Key, Throwing, cooling, Ct)).Should().Be("old", "a adopts the copy and cools down on it");

        (await b.Cache.GetOrAddAsync(Key, _ => Task.FromResult<string?>("new"), cooling, Ct)).Should().Be("new");
        await b.Settled();

        b.Published.Should().ContainSingle(e => e.Type == KnownEventTypes.CacheSet, "the value replaces a copy peers may keep");
        (await a.Cache.GetOrAddAsync(Key, Throwing, cooling, Ct)).Should().Be("new", "the event dropped the copy a was cooling down on");
    }

    [Fact]
    public async Task A_size_provider_that_throws_refuses_the_adoption_and_the_generator_still_runs()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var b = peers.Add("b", options: new InMemoryRedisCacheOptions { SizeLimit = 100, SizeProvider = new ThrowingSizes() }, clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);

        (await b.Cache.GetOrAddAsync(Key, _ => Task.FromResult<string?>("new"), Redis, Ct)).Should().Be("new", "a copy the tier cannot size is not kept, as a local write is not");
    }

    // Bounds measured on another clock than the cache's say nothing on it, so such a copy is not adopted.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_copy_is_adopted_only_when_its_bounds_are_on_the_caches_clock(bool sameClock)
    {
        var other = new ManualTimeProvider(_clock.GetUtcNow());
        other.Advance(TimeSpan.FromHours(1));
        other.JumpWall(-TimeSpan.FromHours(1));
        using var peers = new CachePeers { StaleCopies = true, StaleClock = sameClock ? _clock : other };
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);

        var answer = await TryGetOrAddAsync(b, Redis);

        answer.Should().Be(sameClock ? "old" : null, "a copy with bounds on the tier's own clock is not kept");
    }

    // A value kept before lost events is never served, so it does not hold the same copy back.
    [Fact]
    public async Task After_lost_events_the_copy_is_adopted_again()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        CopyInTheSharedTier(peers);
        (await b.Cache.GetOrAddAsync(Key, Throwing, Redis, Ct)).Should().Be("old");

        b.Subject.Invalidate(MissedEventsReason.Lost);

        (await b.Cache.GetOrAddAsync(Key, Throwing, Redis, Ct)).Should().Be("old", "the copy Redis still holds is adopted again");
    }

    [Fact]
    public async Task A_first_fill_with_no_copy_in_the_shared_tier_is_not_announced()
    {
        using var peers = new CachePeers { StaleCopies = true };
        var b = peers.Add("b", clock: _clock, localClock: _clock);

        (await b.Cache.GetOrAddAsync(Key, _ => Task.FromResult<string?>("new"), Redis, Ct)).Should().Be("new");
        await b.Settled();

        b.Published.Should().NotContain(e => e.Type == KnownEventTypes.CacheSet, "no peer can hold a copy the shared tier never handed out");
    }

    [Fact]
    public async Task A_size_provider_that_throws_warns_once()
    {
        var logger = new RecordedLogger();
        using var peers = new CachePeers { StaleCopies = true };
        var b = peers.Add("b", options: new InMemoryRedisCacheOptions { SizeLimit = 100, SizeProvider = new ThrowingSizes() }, clock: _clock, localClock: _clock, logger: logger);
        CopyInTheSharedTier(peers);

        (await TryGetOrAddAsync(b, Redis)).Should().BeNull();
        (await TryGetOrAddAsync(b, Redis)).Should().BeNull();

        var sized = logger.Records.Where(r => r.Message.Contains("could not size the expired copy", StringComparison.Ordinal)).Select(r => r.Level);
        sized.Should().Equal(LogLevel.Warning, LogLevel.Debug);
    }

    private static CachePolicy Aged(TimeSpan age) =>
        new() { FailSafeEnabled = true, FailSafeDistributedEnabled = true, LocalExpiration = LocalLifetime, FailSafeCooldown = TimeSpan.Zero, FailSafeMaxStaleAge = age };

    private static Task<string?> Throwing(CancellationToken token) => Task.FromException<string?>(new InvalidOperationException("down"));

    private static async Task<string?> TryGetOrAddAsync(CachePeers.Node node, CachePolicy policy)
    {
        try
        {
            return await node.Cache.GetOrAddAsync(Key, Throwing, policy, Ct);
        }
        catch (InvalidOperationException)
        {
            return null;
        }
    }

    /// <summary>The shared tier holds an expired copy of the key: one second past its logical expiration, inside its window.</summary>
    private void CopyInTheSharedTier(CachePeers peers) =>
        peers.Store.Stale[Key.Name] = ("old", _clock.GetUtcNow() - TimeSpan.FromSeconds(1), _clock.GetUtcNow() + TimeSpan.FromSeconds(59));

    private async Task<(string? Starter, string? Joiner)> JoinedAsync(TimeSpan starterAge, TimeSpan joinerAge)
    {
        using var peers = new CachePeers { StaleCopies = true };
        var b = peers.Add("b", clock: _clock, localClock: _clock);
        peers.Store.Stale[Key.Name] = ("old", _clock.GetUtcNow() - TimeSpan.FromSeconds(5), _clock.GetUtcNow() + TimeSpan.FromSeconds(55));
        var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        b.Inner.Hold = hold.Task;

        var starter = TryGetOrAddAsync(b, Aged(starterAge));
        var joiner = TryGetOrAddAsync(b, Aged(joinerAge));
        hold.SetResult();

        return (await starter, await joiner);
    }

    private sealed class ThrowingSizes : ICacheEntrySizeProvider
    {
        public long GetSize(ICacheEntry entry) => throw new InvalidOperationException("no size");
    }
}
