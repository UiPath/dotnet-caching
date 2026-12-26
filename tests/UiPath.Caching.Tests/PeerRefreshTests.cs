using System.Runtime.CompilerServices;
using Microsoft.Extensions.Caching.Memory;
using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

/// <summary>A peer's write to a key this node holds keeps the held copy and replaces it with a fresh inner read, in the background.</summary>
public class PeerRefreshTests
{
    private const string Key = "k";
    private const string Dropped = "uipath.caching.peer_refresh.dropped";
    private const string Kept = "uipath.caching.peer_refresh.kept";
    private const string Discarded = "uipath.caching.peer_refresh.discarded";
    private static readonly ManualTimeProvider Clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private static readonly TimeSpan InMemoryRedisCacheOptionsTimeout = new InMemoryRedisCacheOptions().Timeout;

    private static readonly CachePolicy Window = new() { LocalExpiration = TimeSpan.FromMinutes(10) };

    /// <summary>Drops a refresh that could not settle after its one re-read, as before the retry window existed.</summary>
    private static readonly CachePolicy Dropping = new() { LocalExpiration = TimeSpan.FromMinutes(10), RefreshLocalRetryWindow = TimeSpan.Zero };

    /// <summary>Reads a refresh that could not settle again for longer than any test takes, and longer than the cache timeout.</summary>
    private static readonly CachePolicy Retrying = new() { LocalExpiration = TimeSpan.FromMinutes(10), RefreshLocalRetryWindow = TimeSpan.FromSeconds(10) };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_peer_set_keeps_the_held_value_until_the_refresh_lands()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = await HoldingOld(peers);
        var before = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;

        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);

        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("old");
        b.Inner.SingleReads.Should().Be(before + 1);
        b.Inner.BatchReads.Should().Be(0);

        gate.SetResult();
        await b.Settled();

        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("new");
        b.Inner.SingleReads.Should().Be(before + 1);
        b.Inner.BatchReads.Should().Be(0);
    }

    [Fact]
    public async Task A_fill_from_a_read_counts_as_a_read()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry, read: false);
        var before = b.Inner.SingleReads;

        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Settled(outcomes: 1);

        b.Inner.SingleReads.Should().Be(before + 1);
        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        DroppedReasons(telemetry).Should().BeEmpty();
        KeptCount(telemetry).Should().Be(1);
    }

    [Fact]
    public async Task A_peer_write_refreshes_an_entry_read_since_it_was_stored()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry);
        var before = b.Inner.SingleReads;

        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Settled(outcomes: 1);

        b.Inner.SingleReads.Should().Be(before + 1);
        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        KeptCount(telemetry).Should().Be(1);
        DroppedReasons(telemetry).Should().BeEmpty();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("new");
    }

    [Fact]
    public async Task A_key_written_twice_between_reads_stays_refreshed()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry);
        var before = b.Inner.SingleReads;

        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Settled(outcomes: 1);
        await a.Cache.SetAsync(Key, "newer", null, Ct);
        await b.Settled(outcomes: 2);

        b.Inner.SingleReads.Should().Be(before + 2);
        KeptCount(telemetry).Should().Be(2);
        DroppedReasons(telemetry).Should().BeEmpty();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("newer");
        b.Inner.SingleReads.Should().Be(before + 2);
    }

    [Fact]
    public async Task An_entry_not_read_within_the_local_expiration_is_dropped_on_a_peer_write()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry, policy: Window, clock: clock);
        var before = b.Inner.SingleReads;
        var set = await QuietSet(peers, a);

        clock.Advance(TimeSpan.FromMinutes(11));
        peers.Deliver(b, set);
        await b.Settled(outcomes: 1);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        b.Inner.SingleReads.Should().Be(before);
        DroppedReasons(telemetry).Should().Equal("idle");
    }

    [Fact]
    public async Task A_refreshed_copy_inherits_the_last_read_time()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry, policy: Window, clock: clock);

        clock.Advance(TimeSpan.FromMinutes(6));
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Settled(outcomes: 1);
        KeptCount(telemetry).Should().Be(1);

        // 12 minutes after the one read: the refresh did not count as a read.
        clock.Advance(TimeSpan.FromMinutes(6));
        await a.Cache.SetAsync(Key, "newer", null, Ct);
        await b.Settled(outcomes: 2);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        DroppedReasons(telemetry).Should().Equal("idle");
    }

    [Fact]
    public async Task A_hit_extends_the_idle_window()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry, policy: Window, clock: clock);
        var before = b.Inner.SingleReads;

        clock.Advance(TimeSpan.FromMinutes(9));
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("old");

        // 11 minutes after the store, 2 after the hit.
        clock.Advance(TimeSpan.FromMinutes(2));
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Settled(outcomes: 1);

        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        b.Inner.SingleReads.Should().Be(before + 1);
        KeptCount(telemetry).Should().Be(1);
        DroppedReasons(telemetry).Should().BeEmpty();
    }

    [Fact]
    public void Hits_in_the_same_second_keep_the_read_time()
    {
#pragma warning disable S1944 // The factory's entries are read-tracked at run time.
        var tracked = (ILocalEntry)new CacheEntryFactory().Create("v", Clock.GetUtcNow().AddHours(1));
#pragma warning restore S1944
        tracked.LastRead.Should().Be(ILocalEntry.NeverRead);

        tracked.MarkRead(5);
        for (var i = 0; i < 1000; i++)
        {
            tracked.MarkRead(5);
        }

        tracked.LastRead.Should().Be(5);
        tracked.MarkRead(6);
        tracked.LastRead.Should().Be(6);
    }

    [Fact]
    public async Task A_peer_remove_drops_at_once()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = await HoldingOld(peers);
        var before = b.Inner.SingleReads;

        await a.Cache.RemoveAsync<string>(Key, Ct);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        await b.Settled();
        b.Inner.SingleReads.Should().Be(before);
    }

    [Fact]
    public async Task A_key_gone_from_the_inner_tier_on_refresh_drops()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry);
        var set = await QuietSet(peers, a);
        peers.Store.RemoveQuietly(Key);

        peers.Deliver(b, set);
        await b.Settled(outcomes: 1);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        DroppedReasons(telemetry).Should().Equal("not_found");
    }

    [Theory]
    [InlineData("throws")]
    [InlineData("times_out")]
    public async Task A_failed_refresh_drops_the_held_copy(string how)
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry, clock: clock);
        var set = await QuietSet(peers, a);
        var before = b.Inner.SingleReads;
        var slow = new TaskCompletionSource();
        if (how == "throws")
        {
            b.Inner.ReadThrows = true;
        }
        else
        {
            // A read that never observes its token: only the refresher's own bound ends the wait.
            b.Inner.Hold = slow.Task;
            b.Inner.HoldIgnoresCancellation = true;
        }

        peers.Deliver(b, set);
        if (how != "throws")
        {
            // The deadline was set before the read began; only the clock moves it.
            await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);
            clock.Advance(InMemoryRedisCacheOptionsTimeout + TimeSpan.FromMilliseconds(1));
        }

        // The refresh leaves the runs in flight just before it reports the drop.
        await telemetry.Changes.WaitUntil(() => telemetry.Events.Any(e => e.Name == Dropped));
        await b.Settled();

        var reason = how == "throws" ? "failed" : "timed_out";
        b.Cache.RunsInFlight.Should().Be(0);
        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        DroppedReasons(telemetry).Should().Equal(reason);
        telemetry.Events.Should().ContainSingle(e => e.Name == Dropped).Which.Properties!["reason"].Should().Be(reason);
        slow.SetResult();
    }

    [Fact]
    public async Task A_peer_batch_is_refreshed_with_one_batched_read()
    {
        using var peers = new CachePeers(Clock);
        var keys = new[] { "k1", "k2", "k3", "k4", "k5" };
        var (a, b) = await HoldingOld(peers, keys);
        var singleReads = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        b.Cache.PeerRefreshHold = gate.Task;

        await a.Cache.SetAsync([.. keys.Select(k => KeyValuePair.Create<CacheKey, string?>(k, "new-" + k))], null, Ct);
        foreach (var key in keys)
        {
            b.Local.TryGetValue(key, out _).Should().BeTrue();
        }

        gate.SetResult();
        await b.Settled();

        b.Inner.BatchReads.Should().Be(1);
        b.Inner.BatchSizes.Should().Equal(5);
        b.Inner.SingleReads.Should().Be(singleReads);
        foreach (var key in keys)
        {
            b.Local.TryGetValue(key, out _).Should().BeTrue();
            (await b.Cache.GetAsync<string>(key, null, Ct)).Should().Be("new-" + key);
        }
    }

    [Fact]
    public async Task A_peer_batch_under_two_policies_is_read_once_per_policy()
    {
        using var peers = new CachePeers(Clock);
        var a = peers.Add("a");
        var b = peers.Add("b");
        var underDefault = new[] { "k1", "k2" };
        var underWindow = new[] { "k3", "k4" };
        foreach (var (key, policy) in underDefault.Select(k => (k, (CachePolicy?)null)).Concat(underWindow.Select(k => (k, (CachePolicy?)Window))))
        {
            await a.Cache.SetAsync(key, "old", null, Ct);
            (await b.Cache.GetAsync<string>(key, policy, Ct)).Should().Be("old");
            (await b.Cache.GetAsync<string>(key, policy, Ct)).Should().Be("old");
        }

        var singleReads = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        b.Cache.PeerRefreshHold = gate.Task;

        string[] keys = [.. underDefault, .. underWindow];
        await a.Cache.SetAsync([.. keys.Select(k => KeyValuePair.Create<CacheKey, string?>(k, "new-" + k))], null, Ct);
        gate.SetResult();
        await b.Settled();

        b.Inner.BatchReads.Should().Be(2);
        b.Inner.BatchSizes.Should().Equal(2, 2);
        b.Inner.SingleReads.Should().Be(singleReads);
        foreach (var key in keys)
        {
            b.Local.TryGetValue(key, out _).Should().BeTrue();
            (await b.Cache.GetAsync<string>(key, null, Ct)).Should().Be("new-" + key);
        }
    }

    [Fact]
    public async Task Batches_drained_one_after_another_each_refresh_only_their_own_keys()
    {
        using var peers = new CachePeers(Clock);
        var keys = new[] { "k1", "k2", "k3" };
        var (a, b) = await HoldingOld(peers, keys);

        for (var round = 1; round <= 3; round++)
        {
            var gate = new TaskCompletionSource();
            b.Cache.PeerRefreshHold = gate.Task;
            var batchReads = b.Inner.BatchReads;
            var written = keys.Take(4 - round).ToArray();
            await a.Cache.SetAsync([.. written.Select(k => KeyValuePair.Create<CacheKey, string?>(k, $"r{round}-{k}"))], null, Ct);
            gate.SetResult();
            await b.Settled();

            b.Inner.BatchReads.Should().Be(written.Length > 1 ? batchReads + 1 : batchReads);
            if (written.Length > 1)
            {
                b.Inner.BatchSizes[^1].Should().Be(written.Length);
            }

            foreach (var key in written)
            {
                (await b.Cache.GetAsync<string>(key, null, Ct)).Should().Be($"r{round}-{key}");
            }
        }
    }

    [Fact]
    public async Task Repeated_peer_sets_before_the_read_coalesce_into_one_read()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = await HoldingOld(peers);
        var before = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        b.Cache.PeerRefreshHold = gate.Task;

        foreach (var value in new[] { "new1", "new2", "new3" })
        {
            await a.Cache.SetAsync(Key, value, null, Ct);
        }

        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        gate.SetResult();
        await b.Settled();

        b.Inner.SingleReads.Should().Be(before + 1);
        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("new3");
    }

    [Fact]
    public async Task A_peer_set_during_the_read_causes_one_more_read()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry);
        var before = b.Inner.SingleReads;
        var first = new TaskCompletionSource();
        var second = new TaskCompletionSource();
        b.Inner.Hold = first.Task;
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);

        await a.Cache.SetAsync(Key, "newer", null, Ct);
        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        // The first read reached the store before the second write; the second read finds it.
        peers.Store.WriteQuietly(Key, "new");
        b.Inner.Hold = second.Task;
        first.SetResult();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 2);
        peers.Store.WriteQuietly(Key, "newer");
        second.SetResult();
        await b.Settled(outcomes: 1);

        b.Inner.SingleReads.Should().Be(before + 2);
        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("newer");
        DroppedReasons(telemetry).Should().BeEmpty();
    }

    [Fact]
    public async Task A_key_still_dirty_after_the_second_read_drops_with_a_zero_retry_window()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry, policy: Dropping);
        var before = b.Inner.SingleReads;
        var first = new TaskCompletionSource();
        var second = new TaskCompletionSource();
        b.Inner.Hold = first.Task;
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);
        await a.Cache.SetAsync(Key, "newer", null, Ct);

        b.Inner.Hold = second.Task;
        first.SetResult();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 2);
        await a.Cache.SetAsync(Key, "newest", null, Ct);
        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        second.SetResult();
        await b.Settled(outcomes: 1);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        DroppedReasons(telemetry).Should().Equal("still_dirty");
        KeptCount(telemetry).Should().Be(0);
    }

    [Fact]
    public async Task A_local_write_during_the_refresh_wins()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry);
        var before = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);

        await b.Cache.SetAsync(Key, "mine", null, Ct);
        // The read reached the store before the local write.
        peers.Store.WriteQuietly(Key, "new");
        gate.SetResult();
        await b.Settled(outcomes: 1);

        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("mine");
        DiscardedReasons(telemetry).Should().Equal("newer_local");
        DroppedReasons(telemetry).Should().BeEmpty();
    }

    [Fact]
    public async Task A_value_this_node_stored_in_the_background_is_refreshed_on_a_peer_write()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var a = peers.Add("a");
        var b = peers.Add("b", telemetry: telemetry);
        await b.Cache.SetAsync(Key, "mine", new CachePolicy { BackgroundDistributedWrite = true }, Ct);
        await peers.Store.Changes.WaitUntil(() => peers.Store.Values.TryGetValue(Key, out var value) && (string?)value == "mine");
        await b.Settled();
        var before = b.Inner.SingleReads;

        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Settled(outcomes: 1);

        b.Inner.SingleReads.Should().Be(before + 1);
        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        DroppedReasons(telemetry).Should().BeEmpty();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("new");
    }

    [Fact]
    public async Task A_background_write_in_flight_drops_on_a_peer_s_later_write()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry);
        var landed = new TaskCompletionSource();
        b.Inner.AfterWrite = landed.Task;
        await b.Cache.SetAsync(Key, "mine", new CachePolicy { BackgroundDistributedWrite = true }, Ct);
        await peers.Store.Changes.WaitUntil(() => peers.Store.Values.TryGetValue(Key, out var value) && (string?)value == "mine");

        // The peer's write lands after this node's, and its event comes while this node's write is still in flight.
        var set = await QuietSet(peers, a);
        peers.Deliver(b, set);
        landed.SetResult();
        await b.Settled();

        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("new");
    }

    [Fact]
    public async Task A_declined_fill_is_requeued_once()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry);
        var neighbour = Enumerable.Range(0, 100_000).Select(i => $"n{i}").First(n => BackgroundWrites.Stripe(n) == BackgroundWrites.Stripe(Key));
        var before = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);

        // Moves the key's stripe without touching the key: the first fill is declined while the entry is still held.
        b.Inner.Hold = null;
        await b.Cache.SetAsync(neighbour, "x", null, Ct);
        gate.SetResult();
        await b.Settled(outcomes: 1);

        b.Inner.SingleReads.Should().Be(before + 2);
        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("new");
        KeptCount(telemetry).Should().Be(1);
        DroppedReasons(telemetry).Should().BeEmpty();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_event_on_the_replaced_token_drops_the_refreshed_copy(bool custom)
    {
        using var peers = new CachePeers(Clock);
        var entries = new MixedCacheEntryFactory();
        var (a, b) = await HoldingOld(peers, new InMemoryRedisCacheOptions { EntryFactory = entries });
        entries.Custom = custom;
        var oldToken = b.Subscribers[^1];
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Settled();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("new");

        // A write whose dispatch took its observers before the refreshed entry's token subscribed: only the old token hears it.
        peers.AutoDeliver = false;
        await a.Cache.SetAsync(Key, "newer", null, Ct);
        peers.Deliver(oldToken, a.Published[^1]);
        await b.Settled();

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
    }

    [Fact]
    public async Task A_removal_on_the_replaced_token_drops_the_refreshed_copy()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = await HoldingOld(peers);
        var oldToken = b.Subscribers[^1];
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Settled();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("new");

        // A removal whose dispatch took its observers before the refreshed entry's token subscribed.
        peers.AutoDeliver = false;
        await a.Cache.RemoveAsync<string>(Key, Ct);
        peers.Deliver(oldToken, a.Published[^1]);
        await b.Settled();

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
    }

    [Fact]
    public async Task A_removal_reaching_the_new_token_while_the_keep_commits_does_not_hang()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = await HoldingOld(peers);
        var before = b.Inner.SingleReads;
        var subscribed = b.Subscribers.Count;
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);
        peers.AutoDeliver = false;
        await a.Cache.RemoveAsync<string>(Key, Ct);
        var removal = a.Published[^1];
        // The read found the value before the removal.
        peers.Store.WriteQuietly(Key, "new");

        // The keep holds the key's locks while it commits the refreshed entry, whose token the removal reaches first.
        bool? delivered = null;
        var committed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        b.BeforeCommit = key =>
        {
            if (key == Key && delivered is null && b.Subscribers.Count > subscribed)
            {
                var newToken = b.Subscribers[^1];
                Task.Run(() => peers.Deliver(newToken, removal), Ct).Wait(Ct);
                delivered = true;
                committed.SetResult();
            }
        };
        gate.SetResult();
        await committed.Task.WaitAsync(Ct);
        await b.Settled();

        delivered.Should().BeTrue();
        b.Cache.RunsInFlight.Should().Be(0);
        b.Local.TryGetValue(Key, out _).Should().BeFalse();
    }

    [Fact]
    public async Task A_key_is_read_again_once_in_all_dirty_then_declined_drops_with_a_zero_retry_window()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry, policy: Dropping);
        var neighbour = Enumerable.Range(0, 100_000).Select(i => $"n{i}").First(n => BackgroundWrites.Stripe(n) == BackgroundWrites.Stripe(Key));
        var before = b.Inner.SingleReads;
        var first = new TaskCompletionSource();
        var second = new TaskCompletionSource();
        b.Inner.Hold = first.Task;
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);
        await a.Cache.SetAsync(Key, "newer", null, Ct);

        b.Inner.Hold = second.Task;
        first.SetResult();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 2);
        // Declines the second read's fill while the entry is still held.
        await b.Cache.SetAsync(neighbour, "x", null, Ct);
        second.SetResult();
        await b.Settled(outcomes: 1);

        b.Inner.SingleReads.Should().Be(before + 2);
        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        DroppedReasons(telemetry).Should().Equal("declined");
        KeptCount(telemetry).Should().Be(0);
    }

    [Fact]
    public async Task Keys_past_the_queue_cap_drop_at_once()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var keys = new[] { "k1", "k2", "k3" };
        var (a, b) = await HoldingOld(peers, keys, bTelemetry: telemetry);
        b.Cache.PeerRefreshMaxQueued = 2;
        var gate = new TaskCompletionSource();
        b.Cache.PeerRefreshHold = gate.Task;

        foreach (var key in keys)
        {
            await a.Cache.SetAsync(key, "new", null, Ct);
        }

        b.Local.TryGetValue("k1", out _).Should().BeTrue();
        b.Local.TryGetValue("k2", out _).Should().BeTrue();
        b.Local.TryGetValue("k3", out _).Should().BeFalse();
        b.Cache.FlushPeerRefreshMetrics();
        DroppedReasons(telemetry).Should().Equal("overflow");
        gate.SetResult();
        await b.Settled();
    }

    [Fact]
    public async Task A_key_that_waited_past_the_timeout_drops()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry, clock: clock);
        var before = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        b.Cache.PeerRefreshHold = gate.Task;

        await a.Cache.SetAsync(Key, "new", null, Ct);
        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        clock.Advance(InMemoryRedisCacheOptionsTimeout + TimeSpan.FromMilliseconds(1));
        gate.SetResult();
        await b.Settled(outcomes: 1);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        DroppedReasons(telemetry).Should().Equal("expired");
        b.Inner.SingleReads.Should().Be(before);
    }

    [Fact]
    public async Task An_infinite_Timeout_bounds_neither_the_queue_wait_nor_the_read()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (a, b) = await HoldingOld(peers, new InMemoryRedisCacheOptions { Timeout = Timeout.InfiniteTimeSpan }, telemetry, clock: clock);
        var before = b.Inner.SingleReads;
        var queue = new TaskCompletionSource();
        var read = new TaskCompletionSource();
        b.Cache.PeerRefreshHold = queue.Task;
        b.Inner.Hold = read.Task;

        await a.Cache.SetAsync(Key, "new", null, Ct);
        clock.Advance(TimeSpan.FromHours(1));
        queue.SetResult();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);
        clock.Advance(TimeSpan.FromHours(1));
        read.SetResult();
        await b.Settled(outcomes: 1);

        KeptCount(telemetry).Should().Be(1);
        DroppedReasons(telemetry).Should().BeEmpty();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("new");
    }

    [Fact]
    public async Task A_disconnected_inner_tier_drops_on_a_peer_set_without_reading()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = await HoldingOld(peers);
        var set = await QuietSet(peers, a);
        var before = b.Inner.SingleReads;
        b.Inner.IsConnected = false;

        peers.Deliver(b, set);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        await b.Settled();
        b.Inner.SingleReads.Should().Be(before);
    }

    [Fact]
    public async Task A_policy_that_opts_out_drops_as_before()
    {
        using var peers = new CachePeers(Clock);
        var optOut = new CachePolicy { RefreshLocalOnPeerWrite = false };
        var (a, b) = await HoldingOld(peers, policy: optOut);
        var before = b.Inner.SingleReads;

        await a.Cache.SetAsync(Key, "new", null, Ct);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        await b.Settled();
        b.Inner.SingleReads.Should().Be(before);
    }

    [Fact]
    public async Task A_local_hit_leaves_the_read_mark_unset_when_the_policy_opts_out()
    {
        using var peers = new CachePeers(Clock);
        var (_, b) = await HoldingOld(peers, policy: new CachePolicy { RefreshLocalOnPeerWrite = false });

        (await b.Cache.GetAsync<string>(Key, new CachePolicy { RefreshLocalOnPeerWrite = false }, Ct)).Should().Be("old");

        ReadMark(b).Should().Be(ILocalEntry.NeverRead);
    }

    [Fact]
    public async Task A_local_hit_stamps_the_read_mark_when_the_policy_refreshes()
    {
        using var peers = new CachePeers(Clock);
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (_, b) = await HoldingOld(peers, policy: Window, clock: clock);
        var stamped = ReadMark(b);
        stamped.Should().NotBe(ILocalEntry.NeverRead);
        clock.Advance(TimeSpan.FromSeconds(5));

        (await b.Cache.GetAsync<string>(Key, Window, Ct)).Should().Be("old");

        ReadMark(b).Should().BeGreaterThan(stamped);
    }

    [Fact]
    public async Task A_copy_stored_with_refresh_is_stamped_by_a_hit_under_a_policy_that_opts_out()
    {
        using var peers = new CachePeers(Clock);
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (_, b) = await HoldingOld(peers, policy: Window, clock: clock);
        var stamped = ReadMark(b);
        clock.Advance(TimeSpan.FromSeconds(5));

        (await b.Cache.GetAsync<string>(Key, new CachePolicy { RefreshLocalOnPeerWrite = false }, Ct)).Should().Be("old");

        ReadMark(b).Should().BeGreaterThan(stamped);
    }

    [Fact]
    public async Task A_copy_stored_without_refresh_is_not_stamped_by_a_hit_under_a_policy_that_refreshes()
    {
        using var peers = new CachePeers(Clock);
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (_, b) = await HoldingOld(peers, policy: new CachePolicy { RefreshLocalOnPeerWrite = false }, clock: clock);
        clock.Advance(TimeSpan.FromSeconds(5));

        (await b.Cache.GetAsync<string>(Key, Window, Ct)).Should().Be("old");

        ReadMark(b).Should().Be(ILocalEntry.NeverRead);
    }

    [Fact]
    public async Task The_dispatcher_is_not_held_by_a_slow_refresh()
    {
        using var peers = new CachePeers(Clock);
        var a = peers.Add("a");
        var b = peers.Add("b");
        foreach (var key in new[] { "k1", "k2" })
        {
            await a.Cache.SetAsync(key, "old", null, Ct);
            (await b.Cache.GetAsync<string>(key, null, Ct)).Should().Be("old");
            (await b.Cache.GetAsync<string>(key, null, Ct)).Should().Be("old");
        }

        peers.AutoDeliver = false;
        await a.Cache.SetAsync("k1", "new", null, Ct);
        await a.Cache.SetAsync("k2", "new", null, Ct);
        var (set1, set2) = (a.Published[^2], a.Published[^1]);
        b.Inner.Hold = new TaskCompletionSource().Task;

        // Returns while the reads are held, or the wait runs out and the test fails.
        var delivery = Task.Run(
            () =>
            {
                peers.Deliver(b, set1);
                peers.Deliver(b, set2);
            },
            Ct);
        await delivery.WaitAsync(Ct);

        b.Local.TryGetValue("k1", out _).Should().BeTrue();
        b.Local.TryGetValue("k2", out _).Should().BeTrue();
    }

    [Fact]
    public async Task Refresh_reads_demand_the_master()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = await HoldingOld(peers);

        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Settled();

        b.Inner.ReadsOnMaster.Should().Equal(false, true);
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("new");
    }

    [Fact]
    public async Task A_refresh_read_still_demands_the_master_after_its_first_await()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = await HoldingOld(peers);
        var before = b.Inner.SingleReads;
        var flags = new TaskCompletionSource();
        b.Inner.BeforeFlags = flags.Task;

        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);
        flags.SetResult();
        await b.Settled();

        b.Inner.ReadsOnMaster.Should().Equal(false, true);
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("new");
    }

    [Fact]
    public async Task A_drain_that_throws_keeps_later_refreshes_working()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = await HoldingOld(peers, ["k1", "k2"]);
        b.Inner.ReadThrows = true;
        b.RemoveThrows = true;

        // The read fails, and so does the drop that follows it.
        await a.Cache.SetAsync("k1", "new-k1", null, Ct);
        await b.Settled();
        b.Inner.ReadThrows = false;
        b.RemoveThrows = false;
        var before = b.Inner.SingleReads;

        await a.Cache.SetAsync("k2", "new-k2", null, Ct);
        await b.Settled();

        b.Inner.SingleReads.Should().Be(before + 1);
        b.Local.TryGetValue("k2", out _).Should().BeTrue();
        (await b.Cache.GetAsync<string>("k2", null, Ct)).Should().Be("new-k2");
        b.Cache.RunsInFlight.Should().Be(0);
    }

    [Fact]
    public async Task Disposing_the_cache_stops_queued_refreshes()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry);
        var before = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        b.Cache.PeerRefreshHold = gate.Task;

        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Cache.DisposeAsync();
        gate.SetResult();
        await b.Settled();

        b.Cache.RunsInFlight.Should().Be(0);
        b.Inner.SingleReads.Should().Be(before);
        KeptCount(telemetry).Should().Be(0);
        telemetry.Exceptions.Should().BeEmpty();
    }

    [Fact]
    public async Task A_read_begun_before_a_peer_set_of_a_key_not_held_does_not_keep_the_old_value()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await a.Cache.SetAsync(Key, "old", null, Ct);
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        var read = b.Cache.GetAsync<string>(Key, null, Ct).AsTask();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == 1);

        await a.Cache.SetAsync(Key, "new", null, Ct);
        // The read reached the store before the peer's write.
        peers.Store.WriteQuietly(Key, "old");
        gate.SetResult();
        (await read).Should().Be("old");
        peers.Store.WriteQuietly(Key, "new");

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("new");
    }

    [Fact]
    public async Task A_read_begun_before_a_peer_removal_of_a_key_not_held_does_not_keep_the_old_value()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await a.Cache.SetAsync(Key, "old", null, Ct);
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        var read = b.Cache.GetAsync<string>(Key, null, Ct).AsTask();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == 1);

        await a.Cache.RemoveAsync<string>(Key, Ct);
        peers.Store.WriteQuietly(Key, "old");
        gate.SetResult();
        (await read).Should().Be("old");
        peers.Store.RemoveQuietly(Key);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_read_begun_before_lost_events_does_not_keep_its_value()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await a.Cache.SetAsync(Key, "old", null, Ct);
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        var read = b.Cache.GetAsync<string>(Key, null, Ct).AsTask();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == 1);

        b.Subject.Invalidate(MissedEventsReason.Lost);
        gate.SetResult();
        (await read).Should().Be("old");

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
    }

    [Fact]
    public async Task A_peer_set_of_a_key_in_another_stripe_does_not_refuse_the_fill()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        var other = Enumerable.Range(0, 100).Select(i => $"o{i}").First(o => BackgroundWrites.Stripe(o) != BackgroundWrites.Stripe(Key));
        await a.Cache.SetAsync(Key, "old", null, Ct);
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        var read = b.Cache.GetAsync<string>(Key, null, Ct).AsTask();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == 1);

        await a.Cache.SetAsync(other, "x", null, Ct);
        gate.SetResult();
        (await read).Should().Be("old");

        b.Local.TryGetValue(Key, out _).Should().BeTrue();
    }

    [Fact]
    public async Task A_fill_that_commits_while_a_peer_set_reaches_the_key_s_other_observers_is_not_kept()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await a.Cache.SetAsync(Key, "old", null, Ct);
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        var read = b.Cache.GetAsync<string>(Key, null, Ct).AsTask();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == 1);
        peers.AutoDeliver = false;
        await a.Cache.SetAsync(Key, "new", null, Ct);
        peers.Store.WriteQuietly(Key, "old");

        // The dispatch took the key's observers before the fill's token subscribed; the fill commits while it delivers.
        using var stall = b.Subject.Subscribe(new StallingObserver(Key, () =>
        {
            gate.SetResult();
            read.Wait(Ct);
        }));
        peers.Deliver(b, a.Published[^1]);
        (await read).Should().Be("old");
        peers.Store.WriteQuietly(Key, "new");

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("new");
    }

    [Fact]
    public async Task The_cache_watches_its_topic_once_from_its_first_inner_read_until_disposed()
    {
        using var peers = new CachePeers(Clock);
        var b = peers.Add("b");
        b.Subscribers.Should().BeEmpty();
        b.Cache.BackgroundWritesActive.Should().BeFalse();

        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().BeNull();
        (await b.Cache.GetAsync<string>("other", null, Ct)).Should().BeNull();

        var guard = b.Subscribers.OfType<ITopicObserver<ICacheEvent>>().Where(o => o.Key is null).Should().ContainSingle().Subject;
        b.Cache.FillsTracked.Should().BeTrue();
        await b.Cache.DisposeAsync();
        b.Unsubscribed.Should().Contain(guard);
    }

    [Fact]
    public async Task Watching_counts_changes_for_fills_without_ordering_awaited_writes()
    {
        using var peers = new CachePeers(Clock);
        var b = peers.Add("b");

        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().BeNull();
        await b.Cache.SetAsync(Key, "mine", null, Ct);
        await b.Cache.RemoveAsync<string>(Key, Ct);

        b.Cache.FillsTracked.Should().BeTrue();
        b.Cache.BackgroundWritesActive.Should().BeFalse("only a background write turns the write order on");
    }

    [Fact]
    public async Task A_read_begun_before_this_node_s_awaited_write_does_not_replace_it()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await a.Cache.SetAsync(Key, "old", null, Ct);
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        var read = b.Cache.GetAsync<string>(Key, null, Ct).AsTask();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == 1);

        await b.Cache.SetAsync(Key, "mine", null, Ct);
        peers.Store.WriteQuietly(Key, "old");
        gate.SetResult();
        (await read).Should().Be("old");
        peers.Store.WriteQuietly(Key, "mine");

        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("mine");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_batch_read_begun_before_a_peer_set_does_not_keep_the_old_value(bool entries)
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await a.Cache.SetAsync(Key, "old", null, Ct);
        await a.Cache.SetAsync("k2", "old2", null, Ct);
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        CacheKey[] keys = [Key, "k2"];
        var read = entries
            ? b.Cache.GetCacheEntriesAsync<string>(keys, null, Ct).AsTask().ContinueWith(t => t.Result.Select(e => e.Value.Value).ToArray(), TaskScheduler.Default)
            : b.Cache.GetAsync<string>(keys, null, Ct).AsTask().ContinueWith(t => t.Result.Select(e => e.Value).ToArray(), TaskScheduler.Default);
        await b.Inner.Changes.WaitUntil(() => b.Inner.BatchReads == 1);

        await a.Cache.SetAsync(Key, "new", null, Ct);
        peers.Store.WriteQuietly(Key, "old");
        gate.SetResult();
        (await read).Should().Equal("old", "old2");
        peers.Store.WriteQuietly(Key, "new");

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("new");
    }

    [Fact]
    public async Task A_read_begun_before_a_peer_s_topic_invalidation_does_not_keep_its_value()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = (peers.Add("a", new InMemoryRedisCacheOptions { BatchTopicInvalidationThreshold = 1 }), peers.Add("b"));
        await a.Cache.SetAsync(Key, "old", null, Ct);
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        var read = b.Cache.GetAsync<string>(Key, null, Ct).AsTask();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == 1);

        await a.Cache.SetManyAsync<string>([new(Key, "new"), new("x", "y")], null, Ct);
        a.Published[^1].Type.Should().Be(KnownEventTypes.TopicInvalidated);
        peers.Store.WriteQuietly(Key, "old");
        gate.SetResult();
        (await read).Should().Be("old");

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
    }

    [Theory]
    [InlineData("single")]
    [InlineData("keys")]
    [InlineData("many")]
    public async Task A_read_begun_while_this_node_s_removal_is_in_flight_does_not_bring_the_value_back(string how)
    {
        using var peers = new CachePeers(Clock);
        var (_, b) = await HoldingOld(peers);
        var gate = new TaskCompletionSource();
        b.Inner.RemoveHold = gate.Task;
        CacheKey[] keys = [Key, "k2"];
        Task removing = how switch
        {
            "single" => b.Cache.RemoveAsync<string>(Key, Ct).AsTask(),
            "keys" => b.Cache.RemoveAsync<string>(keys, Ct).AsTask(),
            _ => (Task)b.Cache.RemoveManyAsync<string>(keys, Ct).AsTask(),
        };
        b.Local.TryGetValue(Key, out _).Should().BeFalse();

        // The read reaches the store before the delete lands.
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("old");
        gate.SetResult();
        await removing;

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().BeNull();
        b.Cache.BackgroundWritesActive.Should().BeFalse();
    }

    [Fact]
    public async Task A_local_write_in_flight_when_the_keep_runs_wins()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry);
        var before = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        var landed = new TaskCompletionSource();
        b.Cache.PeerRefreshHold = gate.Task;
        await a.Cache.SetAsync(Key, "new", null, Ct);

        // The local write is awaiting the inner tier, and has not replaced the held copy yet, when the refresh keeps.
        b.Inner.AfterWrite = landed.Task;
        var write = b.Cache.SetAsync(Key, "mine", null, Ct).AsTask();
        await peers.Store.Changes.WaitUntil(() => peers.Store.Values.TryGetValue(Key, out var value) && (string?)value == "mine");
        b.Local.TryGetValue(Key, out var held).Should().BeTrue();
        gate.SetResult();
        await b.Settled(outcomes: 1);

        KeptCount(telemetry).Should().Be(0);
        DroppedReasons(telemetry).Should().Equal("declined");
        b.Inner.SingleReads.Should().Be(before + 2);
        write.IsCompleted.Should().BeFalse();
        landed.SetResult();
        (await write).Should().BeTrue();
        b.Local.TryGetValue(Key, out var current).Should().BeTrue();
        current.Should().NotBeSameAs(held);
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("mine");
    }

    [Fact]
    public async Task A_peer_write_during_the_keep_drops_the_refreshed_copy()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = await HoldingOld(peers);
        var oldToken = b.Subscribers[^1];
        var before = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        b.Inner.Hold = gate.Task;
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);
        peers.AutoDeliver = false;
        await a.Cache.SetAsync(Key, "newer", null, Ct);
        var newer = a.Published[^1];
        // The read found the value before the second write.
        peers.Store.WriteQuietly(Key, "new");

        // The second write reaches the held entry's token while the keep holds the key's locks: it waits for the keep, and then hears the entry replaced.
        Task? delivery = null;
        var committing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        b.BeforeCommit = key =>
        {
            if (key == Key && delivery is null && b.Subscribers.Count > 1 && !ReferenceEquals(b.Subscribers[^1], oldToken))
            {
                delivery = Task.Run(() => peers.Deliver(oldToken, newer), Ct);
                committing.SetResult();
            }
        };
        gate.SetResult();
        await committing.Task.WaitAsync(Ct);
        await delivery!.WaitAsync(Ct);
        await b.Settled();

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        b.Cache.RunsInFlight.Should().Be(0);
        peers.Store.WriteQuietly(Key, "newer");
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("newer");
    }

    [Fact]
    public async Task A_replaced_entry_token_is_disposed_before_the_next_peer_write()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = await HoldingOld(peers);
        var oldToken = b.Subscribers[^1];

        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Settled();

        // The local tier detaches a replaced entry's token as it commits its successor, not later on the pool: the old token never hears the next write.
        b.Unsubscribed.Should().Contain(oldToken);
        b.Subscribers[^1].Should().NotBeSameAs(oldToken);
    }

    [Fact]
    public async Task A_late_event_on_a_replaced_token_drops_only_the_copy_its_refresh_installed()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry);
        var firstToken = b.Subscribers[^1];
        await Refreshed(a, b, telemetry, "new");
        var secondToken = b.Subscribers[^1];
        await Refreshed(a, b, telemetry, "newer");
        peers.AutoDeliver = false;
        await a.Cache.SetAsync(Key, "newest", null, Ct);
        var late = a.Published[^1];

        // The copy in place replaced the second entry: the first entry's token finds no copy of its own refresh, and the chain is not followed.
        peers.Deliver(firstToken, late);
        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("newer");

        peers.Deliver(secondToken, late);
        b.Local.TryGetValue(Key, out _).Should().BeFalse();
    }

    [Fact]
    public async Task A_late_event_on_a_replaced_token_spares_an_entry_this_node_wrote_since()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry);
        var oldToken = b.Subscribers[^1];
        await Refreshed(a, b, telemetry, "new");
        await b.Cache.SetAsync(Key, "mine", null, Ct);
        peers.AutoDeliver = false;
        await a.Cache.SetAsync(Key, "newest", null, Ct);

        peers.Deliver(oldToken, a.Published[^1]);

        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("mine");
    }

    [Fact]
    public async Task A_long_run_of_refreshes_of_one_key_keeps_no_superseded_copy_alive()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry);
        // One superseded copy stays reachable, as a reader still holding it or an ephemeral collection does: it must not keep the later ones.
        var first = LocalEntry(b.Local);
        var copies = new List<WeakReference>();
        for (var i = 0; i < 40; i++)
        {
            await Refreshed(a, b, telemetry, $"v{i}");
            copies.Add(WeakLocalEntry(b.Local));
        }

        // The local tier releases a replaced entry's token from an eviction callback on the pool, and the harness records every token of the node: a token roots its entry.
        await b.Evicted(40).WaitAsync(Ct);
        b.Subscribers.Clear();
        b.Unsubscribed.Clear();
        var superseded = copies[..^1];
        await Collected(superseded);

        superseded.Count(copy => copy.IsAlive).Should().Be(0);
        GC.KeepAlive(first);
    }

    [Fact]
    public async Task An_entry_from_a_custom_entry_factory_drops_on_a_peer_write()
    {
        using var peers = new CachePeers(Clock);
        var (a, b) = await HoldingOld(peers, new InMemoryRedisCacheOptions { EntryFactory = new TestCacheEntryFactory() });
        var before = b.Inner.SingleReads;

        await a.Cache.SetAsync(Key, "new", null, Ct);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        await b.Settled();
        b.Inner.SingleReads.Should().Be(before);
    }

    [Fact]
    public async Task Within_the_retry_window_a_key_still_dirty_after_the_second_read_is_read_again_and_the_held_copy_is_served()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry, policy: Retrying, clock: clock);
        var before = b.Inner.SingleReads;
        var first = new TaskCompletionSource();
        var second = new TaskCompletionSource();
        var third = new TaskCompletionSource();
        b.Inner.Hold = first.Task;
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);
        await a.Cache.SetAsync(Key, "newer", null, Ct);

        b.Inner.Hold = second.Task;
        first.SetResult();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 2);
        await a.Cache.SetAsync(Key, "newest", null, Ct);
        b.Inner.Hold = third.Task;
        second.SetResult();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 3);

        // Served from the local tier while the third read is in flight: none of these reads reaches the inner tier.
        var served = await Task.WhenAll(Enumerable.Range(0, 32).Select(_ => b.Cache.GetAsync<string>(Key, Retrying, Ct).AsTask()));
        served.Should().AllBe("old");
        b.Inner.SingleReads.Should().Be(before + 3);

        third.SetResult();
        await b.Settled(outcomes: 1);

        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        (await b.Cache.GetAsync<string>(Key, Retrying, Ct)).Should().Be("newest");
        b.Inner.SingleReads.Should().Be(before + 3);
        KeptCount(telemetry).Should().Be(1);
        DroppedReasons(telemetry).Should().BeEmpty();
    }

    [Fact]
    public async Task Past_the_default_retry_window_a_key_still_dirty_drops_and_the_next_read_goes_to_the_inner_tier()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry, clock: clock);
        var before = b.Inner.SingleReads;
        var first = new TaskCompletionSource();
        var second = new TaskCompletionSource();
        b.Inner.Hold = first.Task;
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);
        await a.Cache.SetAsync(Key, "newer", null, Ct);

        b.Inner.Hold = second.Task;
        first.SetResult();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 2);
        await a.Cache.SetAsync(Key, "newest", null, Ct);
        clock.Advance(MultilayerCacheBase.DefaultRefreshLocalRetryWindow + TimeSpan.FromMilliseconds(1));
        b.Inner.Hold = null;
        second.SetResult();
        await b.Settled(outcomes: 1);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        DroppedReasons(telemetry).Should().Equal("still_dirty");
        KeptCount(telemetry).Should().Be(0);
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be("newest");
        b.Inner.SingleReads.Should().Be(before + 3);
    }

    [Fact]
    public async Task Within_the_retry_window_a_fill_declined_after_the_re_read_is_read_again()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry, policy: Retrying, clock: clock);
        var neighbour = Enumerable.Range(0, 100_000).Select(i => $"n{i}").First(n => BackgroundWrites.Stripe(n) == BackgroundWrites.Stripe(Key));
        var before = b.Inner.SingleReads;
        var first = new TaskCompletionSource();
        var second = new TaskCompletionSource();
        b.Inner.Hold = first.Task;
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);
        await a.Cache.SetAsync(Key, "newer", null, Ct);

        b.Inner.Hold = second.Task;
        first.SetResult();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 2);
        // Declines the second read's fill while the entry is still held.
        await b.Cache.SetAsync(neighbour, "x", null, Ct);
        b.Inner.Hold = null;
        second.SetResult();
        await b.Settled(outcomes: 1);

        b.Inner.SingleReads.Should().Be(before + 3);
        b.Local.TryGetValue(Key, out _).Should().BeTrue();
        (await b.Cache.GetAsync<string>(Key, Retrying, Ct)).Should().Be("newer");
        KeptCount(telemetry).Should().Be(1);
        DroppedReasons(telemetry).Should().BeEmpty();
    }

    [Fact]
    public async Task A_peer_removal_during_a_retried_refresh_drops_at_once()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry, policy: Retrying, clock: clock);
        var before = b.Inner.SingleReads;
        var first = new TaskCompletionSource();
        var second = new TaskCompletionSource();
        var third = new TaskCompletionSource();
        b.Inner.Hold = first.Task;
        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);
        await a.Cache.SetAsync(Key, "newer", null, Ct);
        b.Inner.Hold = second.Task;
        first.SetResult();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 2);
        await a.Cache.SetAsync(Key, "newest", null, Ct);
        b.Inner.Hold = third.Task;
        second.SetResult();
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 3);
        (await b.Cache.GetAsync<string>(Key, Retrying, Ct)).Should().Be("old");

        await a.Cache.RemoveAsync<string>(Key, Ct);

        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        third.SetResult();
        await b.Settled();
        b.Local.TryGetValue(Key, out _).Should().BeFalse();
        KeptCount(telemetry).Should().Be(0);
        (await b.Cache.GetAsync<string>(Key, Retrying, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task Within_a_retry_window_longer_than_the_timeout_a_timed_out_read_is_read_again()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry, policy: Retrying, clock: clock);
        var before = b.Inner.SingleReads;
        var slow = new TaskCompletionSource();
        b.Inner.Hold = slow.Task;
        b.Inner.HoldIgnoresCancellation = true;

        await a.Cache.SetAsync(Key, "new", null, Ct);
        await b.Inner.Changes.WaitUntil(() => b.Inner.SingleReads == before + 1);
        b.Inner.Hold = null;
        clock.Advance(InMemoryRedisCacheOptionsTimeout + TimeSpan.FromMilliseconds(1));
        await b.Settled(outcomes: 1);

        b.Inner.SingleReads.Should().Be(before + 2);
        (await b.Cache.GetAsync<string>(Key, Retrying, Ct)).Should().Be("new");
        KeptCount(telemetry).Should().Be(1);
        DroppedReasons(telemetry).Should().BeEmpty();
        telemetry.Events.Should().NotContain(e => e.Name == Dropped);
        slow.SetResult();
    }

    [Fact]
    public async Task Within_a_retry_window_longer_than_the_timeout_a_key_that_waited_past_the_timeout_is_still_read()
    {
        using var peers = new CachePeers(Clock);
        var telemetry = new RecordingTelemetryProvider();
        var clock = new ManualTimeProvider(Clock.GetUtcNow());
        var (a, b) = await HoldingOld(peers, bTelemetry: telemetry, policy: Retrying, clock: clock);
        var before = b.Inner.SingleReads;
        var gate = new TaskCompletionSource();
        b.Cache.PeerRefreshHold = gate.Task;

        await a.Cache.SetAsync(Key, "new", null, Ct);
        clock.Advance(InMemoryRedisCacheOptionsTimeout + TimeSpan.FromMilliseconds(1));
        gate.SetResult();
        await b.Settled(outcomes: 1);

        b.Inner.SingleReads.Should().Be(before + 1);
        (await b.Cache.GetAsync<string>(Key, Retrying, Ct)).Should().Be("new");
        KeptCount(telemetry).Should().Be(1);
        DroppedReasons(telemetry).Should().BeEmpty();
    }

    /// <summary>Node <c>a</c> wrote <c>old</c>, and node <c>b</c> read it into its local tier.</summary>
    private static Task<(CachePeers.Node A, CachePeers.Node B)> HoldingOld(CachePeers peers, InMemoryRedisCacheOptions? bOptions = null, RecordingTelemetryProvider? bTelemetry = null, CachePolicy? policy = null, bool read = true, TimeProvider? clock = null) =>
        HoldingOld(peers, [Key], bOptions, bTelemetry, policy, read, clock);

    /// <summary>Node <c>a</c> wrote <c>old</c> to each key, and node <c>b</c> read them into its local tier; when <paramref name="read"/>, it read each once more from there, which is what makes a peer's write refresh the copy.</summary>
    private static async Task<(CachePeers.Node A, CachePeers.Node B)> HoldingOld(CachePeers peers, string[] keys, InMemoryRedisCacheOptions? bOptions = null, RecordingTelemetryProvider? bTelemetry = null, CachePolicy? policy = null, bool read = true, TimeProvider? clock = null)
    {
        var a = peers.Add("a");
        var b = peers.Add("b", bOptions, bTelemetry, clock);
        foreach (var key in keys)
        {
            await a.Cache.SetAsync(key, "old", null, Ct);
            (await b.Cache.GetAsync<string>(key, policy, Ct)).Should().Be("old");
            b.Local.TryGetValue(key, out _).Should().BeTrue();
            if (read)
            {
                (await b.Cache.GetAsync<string>(key, policy, Ct)).Should().Be("old");
            }
        }

        return (a, b);
    }

    private static int ReadMark(CachePeers.Node node)
    {
        node.Local.TryGetValue(Key, out ICacheEntry<string>? entry).Should().BeTrue();
#pragma warning disable S1944 // The node's entries are read-tracked at run time.
        return ((ILocalEntry)entry!).LastRead;
#pragma warning restore S1944
    }

    /// <summary>Node <c>a</c> writes <c>new</c>; its event is held back for the test to deliver.</summary>
    private static async Task<ICacheEvent> QuietSet(CachePeers peers, CachePeers.Node a)
    {
        peers.AutoDeliver = false;
        await a.Cache.SetAsync(Key, "new", null, Ct);
        return a.Published[^1];
    }

    /// <summary>The reason of each dropped key, one per count of the metric.</summary>
    private static string[] DroppedReasons(RecordingTelemetryProvider telemetry) =>
        [.. telemetry.Metrics.Where(m => m.Name == Dropped).SelectMany(m => Enumerable.Repeat(m.Properties!["reason"], (int)m.Value))];

    private static string[] DiscardedReasons(RecordingTelemetryProvider telemetry) =>
        [.. telemetry.Metrics.Where(m => m.Name == Discarded).SelectMany(m => Enumerable.Repeat(m.Properties!["reason"], (int)m.Value))];

    private static double KeptCount(RecordingTelemetryProvider telemetry) =>
        telemetry.Metrics.Where(m => m.Name == Kept).Sum(m => m.Value);


    /// <summary>Node <c>a</c> writes <paramref name="value"/>, and node <c>b</c>'s refresh of it lands: returns as the refresher reports the kept key, at the end of its drain.</summary>
    private static async Task Refreshed(CachePeers.Node a, CachePeers.Node b, RecordingTelemetryProvider telemetry, string value)
    {
        var kept = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        telemetry.MetricRecorded = metric =>
        {
            if (metric.Name == Kept)
            {
                kept.TrySetResult();
            }
        };
        await a.Cache.SetAsync(Key, value, null, Ct);
        await kept.Task.WaitAsync(Ct);
        telemetry.MetricRecorded = null;
        (await b.Cache.GetAsync<string>(Key, null, Ct)).Should().Be(value);
    }

    /// <summary>The local tier's entry object for <see cref="Key"/>, out of this method so the caller's state machine holds no reference to it.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static object LocalEntry(IMemoryCache local)
    {
        local.TryGetValue(Key, out var entry).Should().BeTrue();
        return entry!;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference WeakLocalEntry(IMemoryCache local) => new(LocalEntry(local));

    /// <summary>Collects until none of <paramref name="references"/> is alive, or gives up after a bounded number of collections: a thread that just let go of an entry may still hold it on its stack.</summary>
    private static async Task Collected(List<WeakReference> references)
    {
        for (var attempt = 0; attempt < 50; attempt++)
        {
#pragma warning disable S1215 // The test needs the collector to clear the entry's weak references.
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
#pragma warning restore S1215
            if (!references.Exists(reference => reference.IsAlive))
            {
                return;
            }

            await Task.Yield();
        }
    }

    /// <summary>Runs <paramref name="onEvent"/> as the dispatch reaches it, once.</summary>
    private sealed class StallingObserver(string key, Action onEvent) : ITopicObserver<ICacheEvent>
    {
        private int _ran;

#pragma warning disable S3218 // ITopicObserver fixes the member name.
        public string Key => key;
#pragma warning restore S3218

        public void OnNext(ICacheEvent value)
        {
            if (Interlocked.Exchange(ref _ran, 1) == 0)
            {
                onEvent();
            }
        }

        public void OnCompleted()
        {
        }

        public void OnError(Exception error)
        {
        }
    }
}
