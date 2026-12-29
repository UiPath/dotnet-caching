using System.Reflection;
using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>What the callback of a changed token may wait for, and what it may drop or put back.</summary>
public class PeerTokenCallbackTests
{
    private const string Key = "k";

    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    private static readonly CachePolicy Dropping = new() { LocalExpiration = TimeSpan.FromMinutes(10), LocalExpirationDisconnected = TimeSpan.FromSeconds(30), RefreshLocalOnPeerWrite = false };

    private static readonly CachePolicy Refreshing = new() { LocalExpiration = TimeSpan.FromMinutes(10), LocalExpirationDisconnected = TimeSpan.FromSeconds(30) };

    private static readonly CachePolicy Background = new() { BackgroundDistributedWrite = true, RefreshLocalOnPeerWrite = false };

    private static readonly HashCacheEntryOptions Merge = new(SetOption: HashCacheSetOption.HashReplace);

    private static readonly HashCacheEntryOptions Whole = new(SetOption: HashCacheSetOption.KeyReplace);

    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    public enum Told
    {
        Refresh,
        Write,
        Removal,
        Loss,
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(Told.Loss)]
    [InlineData(Told.Refresh)]
    public async Task A_change_told_to_the_new_copy_of_a_peer_s_update_while_the_node_writes_the_hash_does_not_stop_either(Told told)
    {
        // Not disposed: a deadlock would stop the disposal too.
        var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a"), c.Add("b"));
        await SetAsync(node, Whole, ("a", "1"));
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), Dropping, Ct);
        await SetAsync(other, Merge, ("m", "1"));
        var name = other.Published[^1].Key!;
        var writer = Started(() => SetAsync(node, Whole, ("r", "1")).GetAwaiter().GetResult(), start: false);
        node.Subscribing = () =>
        {
            writer.Start();
            Until(() => !LocalTurnFree(node.Cache, name)).Should().BeTrue("the write is in the key's local turn");
            Tell(node.Subscribers[^1], told, other.Published[0]);
        };

        var dispatcher = Started(() => c.Deliver(node, other.Published[^1]));

        (dispatcher.Join(Bound) && writer.Join(Bound)).Should().BeTrue("neither may wait for the other");
        node.Subscribing.Should().BeNull();
        (await ReadAsync(node)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Fact]
    public async Task A_refresh_told_to_the_new_copy_of_a_peer_s_update_before_the_node_writes_the_hash_does_not_stop_either()
    {
        var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a"), c.Add("b"));
        await SetAsync(node, Whole, ("a", "1"));
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), Dropping, Ct);
        await SetAsync(other, Merge, ("m", "1"));
        var name = other.Published[^1].Key!;
        var writer = Started(() => SetAsync(node, Whole, ("r", "1")).GetAwaiter().GetResult(), start: false);
        node.Subscribing = () =>
        {
            // The rebuild starts a timer once it has looked at the key's turn and before it stores.
            _clock.TimerScheduled += WriteBesideTheRebuild;
            Tell(node.Subscribers[^1], Told.Refresh, other.Published[0]);
        };

        var dispatcher = Started(() => c.Deliver(node, other.Published[^1]));

        (dispatcher.Join(Bound) && writer.Join(Bound)).Should().BeTrue("neither may wait for the other");
        (await ReadAsync(node)).Should().BeEquivalentTo(c.Redis.Fields());

        void WriteBesideTheRebuild()
        {
            _clock.TimerScheduled -= WriteBesideTheRebuild;
            writer.Start();
            Until(() => !LocalTurnFree(node.Cache, name)).Should().BeTrue("the write is in the key's local turn");
        }
    }

    [Fact]
    public async Task A_refresh_told_while_a_disconnected_write_is_stored_does_not_put_the_older_hash_back()
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", monitorsConnection: true), c.Add("b"));
        await SetAsync(node, Whole, ("a", "1"));
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), Dropping, Ct);
        node.Inner.IsConnected = false;
        var observers = node.Subscribers.ToArray();
        using var rebuilding = new ManualResetEventSlim();
        using var stored = new ManualResetEventSlim();
        var dispatcher = Started(() => Tell(observers, Told.Refresh, other.Published[^1]), start: false);
        _clock.TimerScheduled += HoldTheRebuild;
        node.Subscribing = () =>
        {
            dispatcher.Start();
            Until(() => rebuilding.IsSet || !dispatcher.IsAlive || (dispatcher.ThreadState & ThreadState.WaitSleepJoin) != 0).Should().BeTrue();
        };

        await SetAsync(node, Whole, ("r", "1"));
        stored.Set();
        dispatcher.Join(Bound).Should().BeTrue();

        var held = node.Local.TryGetValue(other.Published[^1].Key!, out var entry) ? ((ICacheEntry<IDictionary<string, string?>>)entry!).Value : null;
        (held ?? Fields(("r", "1"))).Should().BeEquivalentTo(Fields(("r", "1")));

        void HoldTheRebuild()
        {
            if (Thread.CurrentThread == dispatcher)
            {
                rebuilding.Set();
                stored.Wait(Bound, Ct);
            }
        }
    }

    [Fact]
    public async Task A_rebuild_left_to_a_write_of_the_node_is_not_reported_as_failed()
    {
        var telemetry = new Telemetry.RecordingTelemetryProvider();
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", telemetry: telemetry), c.Add("b"));
        await SetAsync(node, Whole, ("a", "1"));
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), Dropping, Ct);
        var written = false;
        _clock.TimerScheduled += () =>
        {
            if (!written)
            {
                written = true;
                SetAsync(node, Whole, ("r", "1")).GetAwaiter().GetResult();
            }
        };

        c.Deliver(node, other.Published[^1]);

        written.Should().BeTrue();
        telemetry.Events.Should().NotContain(e => e.Name.EndsWith("RefreshMetadata.Failed", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(true, Told.Refresh)]
    [InlineData(true, Told.Write)]
    [InlineData(true, Told.Removal)]
    [InlineData(true, Told.Loss)]
    [InlineData(false, Told.Refresh)]
    [InlineData(false, Told.Write)]
    [InlineData(false, Told.Removal)]
    [InlineData(false, Told.Loss)]
    public async Task A_whole_replacement_outlives_a_change_told_to_the_copy_it_replaced(bool shared, Told told)
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: shared), c.Add("b", shared: shared));
        await SetAsync(node, Whole, ("a", "1"));
        var change = await PublishAsync(other, told);
        var observers = node.Subscribers.ToArray();
        await SetAsync(node, Whole, ("r", "1"));
        var reads = node.InnerReads;

        Tell(observers, told, change);

        (await ReadAsync(node)).Should().BeEquivalentTo(Fields(("r", "1")));
        node.InnerReads.Should().Be(reads);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_merge_over_a_merge_goes_with_the_copy_the_first_one_was_built_over(bool background)
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a"), c.Add("b"));
        await SetAsync(node, Whole, ("a", "1"));
        await SetAsync(other, Merge, ("m", "1"));
        var observers = node.Subscribers.ToArray();
        await SetAsync(node, Merge, background ? Background : Dropping, ("n", "1"));
        await SetAsync(node, Merge, background ? Background : Dropping, ("n", "2"));
        await node.Settled();

        Tell(observers, Told.Write, other.Published[^1]);

        (await ReadAsync(node)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Fact]
    public async Task A_merge_of_a_custom_entry_factory_goes_with_the_copy_it_replaced()
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", peerFieldUpdates: false, entries: new TestCacheEntryFactory()), c.Add("b", peerFieldUpdates: false));
        await SetAsync(node, Whole, ("a", "1"));
        await SetAsync(other, Merge, ("m", "1"));
        var observers = node.Subscribers.ToArray();
        await SetAsync(node, Merge, ("n", "1"));
        node.Local.TryGetValue(other.Published[^1].Key!, out var merged).Should().BeTrue();
        merged.Should().NotBeAssignableTo<ILocalEntry>("such an entry carries no link");

        Tell(observers, Told.Write, other.Published[^1]);

        (await ReadAsync(node)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [InlineData(true, true, false, false)]
    [InlineData(true, false, false, true)]
    [InlineData(true, true, false, true)]
    [InlineData(false, true, false, false)]
    [InlineData(false, false, false, true)]
    [InlineData(false, true, false, true)]
    public async Task A_merge_goes_with_the_first_hash_when_an_entry_factory_mixes_its_own_entries_with_built_in_ones(bool shared, params bool[] custom)
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var entries = new MixedCacheEntryFactory();
        var (node, other) = (c.Add("a", peerFieldUpdates: false, shared: shared, entries: entries), c.Add("b", peerFieldUpdates: false, shared: shared));
        entries.Custom = custom[0];
        await SetAsync(node, Whole, ("a", "1"));
        var observers = node.Subscribers.ToArray();
        var removal = await PublishAsync(other, Told.Removal);
        if (shared)
        {
            // Written again since, so the merges find a hash and are kept over the removed one until its event comes.
            c.Redis.Write(removal.Key!, Fields(("b", "2")), Whole, default, counted: false);
        }

        foreach (var own in custom[1..])
        {
            entries.Custom = own;
            await SetAsync(node, Merge, ("n", "1"));
            node.Local.TryGetValue(removal.Key!, out var held).Should().BeTrue();
            (held is not ILocalEntry).Should().Be(own);
        }

        Tell(observers, Told.Removal, removal);

        (await ReadAsync(node)).Should().BeEquivalentTo(shared ? c.Redis.Fields() : Fields());
    }

    [Theory]
    [InlineData(false, true, false)]
    [InlineData(false, false, true)]
    [InlineData(false, false, false)]
    [InlineData(false, true, true)]
    public async Task A_merge_over_a_refreshed_copy_goes_with_the_replaced_hash_when_an_entry_factory_mixes_its_entries(params bool[] custom)
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var entries = new MixedCacheEntryFactory { Custom = custom[0] };
        var (node, other) = (c.Add("a", peerFieldUpdates: false, entries: entries), c.Add("b", peerFieldUpdates: false));
        (await node.Cache.SetAsync<string>(Key, Fields(("a", "1")), Whole, Refreshing, Ct)).Should().BeTrue();
        await node.Cache.GetAsync<string>(Key, Refreshing, Ct);
        var observers = node.Subscribers.ToArray();
        await SetAsync(other, Merge, ("m", "1"));
        entries.Custom = custom[1];
        c.Deliver(node, other.Published[^1]);
        await node.Settled(1);
        node.Local.TryGetValue(other.Published[^1].Key!, out var refreshed).Should().BeTrue();
        (refreshed is not ILocalEntry).Should().Be(custom[1]);
        entries.Custom = custom[2];
        (await node.Cache.SetAsync<string>(Key, Fields(("n", "1")), Merge, Refreshing, Ct)).Should().BeTrue();
        await SetAsync(other, Merge, ("m", "2"));

        Tell(observers, Told.Write, other.Published[^1]);
        await node.Settled();

        (await ReadAsync(node)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Fact]
    public async Task A_merge_over_a_refreshed_copy_goes_with_the_copy_the_refresh_replaced()
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", peerFieldUpdates: false), c.Add("b", peerFieldUpdates: false));
        (await node.Cache.SetAsync<string>(Key, Fields(("a", "1")), Whole, Refreshing, Ct)).Should().BeTrue();
        await node.Cache.GetAsync<string>(Key, Refreshing, Ct);
        var observers = node.Subscribers.ToArray();
        await SetAsync(other, Merge, ("m", "1"));
        c.Deliver(node, other.Published[^1]);
        await node.Settled(1);
        (await node.Cache.SetAsync<string>(Key, Fields(("n", "1")), Merge, Refreshing, Ct)).Should().BeTrue();
        await SetAsync(other, Merge, ("m", "2"));

        Tell(observers, Told.Write, other.Published[^1]);
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Refreshing, Ct)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Without_a_distributed_tier_a_refresh_told_to_the_copy_a_merge_replaced_leaves_the_merge(bool committing)
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await SetAsync(node, Whole, ("a", "1"));
        var refresh = await PublishAsync(other, Told.Refresh);
        var observers = node.Subscribers.ToArray();
        node.Subscribing = committing ? () => Tell(observers, Told.Refresh, refresh) : null;
        await SetAsync(node, Merge, ("n", "1"));
        if (!committing)
        {
            Tell(observers, Told.Refresh, refresh);
        }

        node.Subscribing.Should().BeNull();
        (await ReadAsync(node)).Should().BeEquivalentTo(Fields(("a", "1"), ("n", "1")));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Without_a_distributed_tier_a_merge_over_an_invalidated_hash_leaves_nothing(bool committing, bool background)
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await SetAsync(node, Whole, ("a", "1"));
        var removal = await PublishAsync(other, Told.Removal);
        var observers = node.Subscribers.ToArray();
        node.Subscribing = committing ? () => Tell(observers, Told.Removal, removal) : null;
        await SetAsync(node, Merge, background ? Background : Dropping, ("n", "1"));
        await node.Settled();
        if (!committing)
        {
            Tell(observers, Told.Removal, removal);
        }

        node.Subscribing.Should().BeNull();
        (await ReadAsync(node)).Should().BeEmpty();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Without_a_distributed_tier_a_string_changed_while_a_peer_s_refresh_rebuilds_it_stays_changed(bool written)
    {
        using var c = new CachePeers(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await node.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), Ct);
        var changed = 0;
        _clock.TimerScheduled += () =>
        {
            if (changed++ == 0)
            {
                var change = written ? node.Cache.SetAsync(Key, "new", Ct).AsTask() : node.Cache.RemoveAsync<string>(Key, Ct).AsTask();
                change.GetAwaiter().GetResult();
            }
        };

        c.Deliver(node, other.Published[^1]);

        changed.Should().BePositive("the rebuild starts a timer before it stores");
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be(written ? "new" : null);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Without_a_distributed_tier_a_hash_changed_while_a_peer_s_refresh_rebuilds_it_stays_changed(bool written)
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await SetAsync(node, Whole, ("a", "1"));
        var refresh = await PublishAsync(other, Told.Refresh);
        var changed = 0;
        _clock.TimerScheduled += () =>
        {
            if (changed++ == 0)
            {
                (written ? SetAsync(node, Whole, ("r", "1")) : node.Cache.RemoveAsync<string>(Key, Ct).AsTask()).GetAwaiter().GetResult();
            }
        };

        c.Deliver(node, refresh);

        changed.Should().BePositive("the rebuild starts a timer before it stores");
        (await ReadAsync(node)).Should().BeEquivalentTo(written ? Fields(("r", "1")) : Fields());
    }

    [Fact]
    public async Task Without_a_distributed_tier_a_write_of_a_key_in_the_same_stripe_does_not_cost_a_refreshed_string()
    {
        using var c = new CachePeers(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await node.Cache.SetAsync(Key, "kept", Ct);
        await other.Cache.SetAsync(Key, "kept", Ct);
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), Ct);
        var stored = other.Published[^1].Key!;
        var neighbour = Enumerable.Range(0, 200_000).Select(i => $"n{i}").First(n => BackgroundWrites.Stripe(stored[..^Key.Length] + n) == BackgroundWrites.Stripe(stored));
        var changed = 0;
        _clock.TimerScheduled += () =>
        {
            if (changed++ == 0)
            {
                node.Cache.SetAsync(neighbour, "x", Ct).AsTask().GetAwaiter().GetResult();
            }
        };

        c.Deliver(node, other.Published[^1]);

        changed.Should().BePositive();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("kept");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Without_a_distributed_tier_a_string_refreshed_while_its_local_turn_is_taken_still_hears_a_removal(bool removed)
    {
        using var c = new CachePeers(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await node.Cache.SetAsync(Key, "kept", Ct);
        await other.Cache.SetAsync(Key, "kept", Ct);
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), Ct);
        var refresh = other.Published[^1];
        await other.Cache.RemoveAsync<string>(Key, Ct);
        // The first refresh starts the turns.
        c.Deliver(node, refresh);
        var left = node.Unsubscribed.Count;

        WhileTheTurnIsTaken(node.Cache, refresh.Key!, () =>
        {
            c.Deliver(node, refresh);
            Until(() => node.Unsubscribed.Count > left).Should().BeTrue("the refreshed entry left the key");
            if (removed)
            {
                c.Deliver(node, other.Published[^1]);
            }
        });

        Until(() => !Watched(node.Cache)).Should().BeTrue("the rebuild ends its watch");
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be(removed ? null : "kept");
    }

    [Fact]
    public async Task Without_a_distributed_tier_the_later_of_two_refreshes_told_while_the_hash_s_local_turn_is_taken_wins()
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await SetAsync(node, Whole, ("a", "1"));
        var first = await PublishAsync(other, Told.Refresh);
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(3), Dropping, Ct);
        // The first refresh starts the turns.
        c.Deliver(node, first);

        WhileTheTurnIsTaken(node.Cache, first.Key!, () =>
        {
            c.Deliver(node, first);
            c.Deliver(node, other.Published[^1]);
            node.Local.TryGetValue(first.Key!, out var held).Should().BeTrue("nothing waits for the turn");
            ((ICacheEntry)held!).Expiration.Should().Be(_clock.GetUtcNow() + TimeSpan.FromHours(3));
        });
    }

    [Fact]
    public async Task Without_a_distributed_tier_a_merge_after_a_refresh_told_while_the_local_turn_was_taken_keeps_the_other_fields()
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await SetAsync(node, Whole, ("a", "1"), ("b", "2"));
        var refresh = await PublishAsync(other, Told.Refresh);
        // The first refresh starts the turns.
        c.Deliver(node, refresh);
        var merger = Started(() => SetAsync(node, Merge, ("n", "1")).GetAwaiter().GetResult(), start: false);

        WhileTheTurnIsTaken(node.Cache, refresh.Key!, () =>
        {
            merger.Start();
            Until(() => (merger.ThreadState & ThreadState.WaitSleepJoin) != 0).Should().BeTrue("the merge waits for the turn");
            c.Deliver(node, refresh);
        });

        merger.Join(Bound).Should().BeTrue();
        (await ReadAsync(node)).Should().BeEquivalentTo(Fields(("a", "1"), ("b", "2"), ("n", "1")));
    }

    [Fact]
    public async Task Without_a_distributed_tier_a_removal_told_beside_a_write_leaves_the_write_in_a_custom_memory_cache()
    {
        using var c = new CachePeers(_clock) { AutoDeliver = false, StoresAgain = true };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        var (observers, removal) = await RebuiltAsync(c, node, other);
        var writer = Started(() => node.Cache.SetAsync(Key, "new", Ct).AsTask().GetAwaiter().GetResult(), start: false);
        node.BeforeRemove = () => LandsOrWaits(writer);

        Tell(observers, Told.Removal, removal);

        node.BeforeRemove.Should().BeNull("the rebuilt string goes");
        writer.Join(Bound).Should().BeTrue();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("new");
    }

    [Fact]
    public async Task Without_a_distributed_tier_a_removal_told_before_any_refresh_beside_a_write_leaves_the_write_in_a_custom_memory_cache()
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false, StoresAgain = true };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await SetAsync(node, Whole, ("a", "1"));
        var removal = await PublishAsync(other, Told.Removal);
        var observers = node.Subscribers.ToArray();
        await SetAsync(node, Merge, ("n", "1"));
        var writer = Started(() => SetAsync(node, Whole, ("r", "1")).GetAwaiter().GetResult(), start: false);
        node.BeforeRemove = () => LandsOrWaits(writer);

        Tell(observers, Told.Removal, removal);

        node.BeforeRemove.Should().BeNull("the merge goes");
        writer.Join(Bound).Should().BeTrue();
        (await ReadAsync(node)).Should().BeEquivalentTo(Fields(("r", "1")));
    }

    [Fact]
    public async Task Without_a_distributed_tier_a_write_landed_before_the_drop_of_a_merge_took_the_turn_stays_in_a_custom_memory_cache()
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false, StoresAgain = true };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await SetAsync(node, Whole, ("a", "1"));
        var removal = await PublishAsync(other, Told.Removal);
        var observers = node.Subscribers.ToArray();
        await SetAsync(node, Merge, ("n", "1"));
        node.AfterLookup = () => SetAsync(node, Whole, ("r", "1")).GetAwaiter().GetResult();

        Tell(observers, Told.Removal, removal);

        node.AfterLookup.Should().BeNull();
        (await ReadAsync(node)).Should().BeEquivalentTo(Fields(("r", "1")));
    }

    [Fact]
    public async Task Without_a_distributed_tier_a_removal_told_while_the_local_turn_is_taken_leaves_the_rebuilt_string_in_a_custom_memory_cache()
    {
        using var c = new CachePeers(_clock) { AutoDeliver = false, StoresAgain = true };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        var (observers, removal) = await RebuiltAsync(c, node, other);

        WhileTheTurnIsTaken(node.Cache, removal.Key!, () => Tell(observers, Told.Removal, removal));

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("old");
        node.Local.TryGetValue(removal.Key!, out var held).Should().BeTrue();
        ((ILocalEntry)held!).TokenChanged.Should().BeFalse("what stays is not marked as dropped");
    }

    [Fact]
    public async Task Without_a_distributed_tier_an_extension_beside_a_refresh_does_not_hide_the_rebuilt_string_from_a_removal()
    {
        using var c = new CachePeers(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await node.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), Ct);
        var refresh = other.Published[^1];
        await other.Cache.RemoveAsync<string>(Key, Ct);
        var observers = node.Subscribers.ToArray();
        node.Local.TryGetValue(refresh.Key!, out var first).Should().BeTrue();
        var extender = Started(() => node.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(2), Ct).AsTask().GetAwaiter().GetResult(), start: false);
        lock (first!)
        {
            extender.Start();
            Until(() => (extender.ThreadState & ThreadState.WaitSleepJoin) != 0).Should().BeTrue("the extension waits for the entry");
            Tell(observers, Told.Refresh, refresh);
        }

        extender.Join(Bound).Should().BeTrue();
        Tell(observers, Told.Removal, other.Published[^1]);

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_merge_stored_over_the_dropped_one_during_the_drop_goes_too()
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a"), c.Add("b"));
        await SetAsync(node, Whole, ("a", "1"));
        await SetAsync(other, Merge, ("m", "1"));
        var observers = node.Subscribers.ToArray();
        await SetAsync(node, Merge, ("n", "1"));
        node.AfterLookup = () => SetAsync(node, Merge, ("n", "2")).GetAwaiter().GetResult();

        Tell(observers, Told.Loss, other.Published[^1]);

        node.AfterLookup.Should().BeNull();
        (await ReadAsync(node)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_write_of_a_custom_entry_factory_outlives_a_removal_told_to_the_hash_it_replaced(bool shared)
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: shared, entries: new TestCacheEntryFactory()), c.Add("b", shared: shared));
        await SetAsync(node, Whole, ("a", "1"));
        var removal = await PublishAsync(other, Told.Removal);
        var observers = node.Subscribers.ToArray();
        await SetAsync(node, Merge, ("n", "1"));
        await SetAsync(node, Whole, ("r", "1"));
        await SetAsync(node, Merge, ("n", "2"));
        // As when the last two were accepted while Redis was away: only the local copy has them.
        c.Redis.Remove(removal.Key!).Should().Be(shared);

        Tell(observers, Told.Removal, removal);

        (await ReadAsync(node)).Should().BeEquivalentTo(Fields(("r", "1"), ("n", "2")));
    }

    [Fact]
    public async Task Without_a_distributed_tier_a_merge_of_a_custom_entry_factory_goes_with_the_hash_it_replaced()
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false, entries: new TestCacheEntryFactory()), c.Add("b", shared: false));
        await SetAsync(node, Whole, ("a", "1"));
        var removal = await PublishAsync(other, Told.Removal);
        var observers = node.Subscribers.ToArray();
        await SetAsync(node, Merge, ("n", "1"));
        await SetAsync(node, Merge, ("n", "2"));

        Tell(observers, Told.Removal, removal);

        (await ReadAsync(node)).Should().BeEmpty();
    }

    [Fact]
    public async Task Without_a_distributed_tier_a_merge_committing_over_a_merge_that_a_removal_drops_leaves_nothing()
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await SetAsync(node, Whole, ("a", "1"));
        var removal = await PublishAsync(other, Told.Removal);
        var observers = node.Subscribers.ToArray();
        await SetAsync(node, Merge, ("n", "1"));
        node.Subscribing = () => Tell(observers, Told.Removal, removal);

        await SetAsync(node, Merge, ("n", "2"));

        node.Subscribing.Should().BeNull();
        (await ReadAsync(node)).Should().BeEmpty();
    }

    [Fact]
    public async Task Without_a_distributed_tier_a_removal_drops_a_rebuilt_string_on_a_clock_before_1970()
    {
        using var c = new CachePeers(new ManualTimeProvider(new DateTimeOffset(1960, 1, 1, 0, 0, 0, TimeSpan.Zero))) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        var (observers, removal) = await RebuiltAsync(c, node, other);

        Started(() => Tell(observers, Told.Removal, removal)).Join(Bound).Should().BeTrue("the drop ends");

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task Without_a_distributed_tier_a_custom_memory_cache_that_throws_does_not_break_the_token_s_callback()
    {
        using var c = new CachePeers(_clock) { AutoDeliver = false, StoresAgain = true };
        var logger = new RecordedLogger();
        var (node, other) = (c.Add("a", shared: false, logger: logger), c.Add("b", shared: false));
        var (observers, removal) = await RebuiltAsync(c, node, other);
        node.RemoveThrows = true;

        FluentActions.Invoking(() => Tell(observers, Told.Removal, removal)).Should().NotThrow();

        logger.Records.Should().ContainSingle(r => r.Level == Microsoft.Extensions.Logging.LogLevel.Warning && r.Message.StartsWith("Unable to drop the local copy"));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Without_a_distributed_tier_a_removal_told_to_the_string_a_refresh_replaced_drops_the_rebuilt_one(bool rebuilding)
    {
        using var c = new CachePeers(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await node.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), Ct);
        var refresh = other.Published[^1];
        await other.Cache.RemoveAsync<string>(Key, Ct);
        var observers = node.Subscribers.ToArray();
        node.BeforeSubscribe = rebuilding ? TellRemoval : null;
        Tell(observers, Told.Refresh, refresh);
        if (!rebuilding)
        {
            TellRemoval();
        }

        node.BeforeSubscribe.Should().BeNull();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeNull();

        void TellRemoval() => Tell(observers, Told.Removal, other.Published[^1]);
    }

    [Fact]
    public async Task A_merge_a_peer_s_update_made_goes_with_the_copy_it_was_made_from()
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a"), c.Add("b"));
        await SetAsync(node, Whole, ("a", "1"));
        var observers = node.Subscribers.ToArray();
        await SetAsync(other, Merge, ("m", "1"));
        c.Deliver(node, other.Published[^1]);
        await SetAsync(other, Merge, ("m", "2"));

        // Lost to the dispatch that took its observers before the updated copy subscribed.
        Tell(observers, Told.Loss, other.Published[^1]);

        (await ReadAsync(node)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_hash_a_refresh_rebuilt_goes_with_a_removal_told_to_the_one_it_was_built_from(bool shared)
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: shared), c.Add("b", shared: shared));
        await SetAsync(node, Whole, ("a", "1"));
        var refresh = await PublishAsync(other, Told.Refresh);
        var removal = await PublishAsync(other, Told.Removal);
        var observers = node.Subscribers.ToArray();
        Tell(observers, Told.Refresh, refresh);
        node.Local.TryGetValue(refresh.Key!, out _).Should().BeTrue("the refresh rebuilds the hash");

        Tell(observers, Told.Removal, removal);

        (await ReadAsync(node)).Should().BeEmpty();
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task A_background_fill_that_a_peer_s_change_overtook_before_its_copy_was_stored_leaves_none(bool hash, bool shares)
    {
        using var hashes = new PeerCluster(_clock);
        using var strings = new CachePeers(_clock) { ListableLocal = shares };
        if (hash)
        {
            var (node, other) = (hashes.Add("a"), hashes.Add("b"));
            await ReadAsync(node);
            node.BeforeSubscribe = () => other.Cache.RemoveAsync<string>(Key, Ct).AsTask().GetAwaiter().GetResult();
            await node.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<IDictionary<string, string?>>(Fields(("a", "1"))), Background, Ct);
            await node.Settled();

            node.BeforeSubscribe.Should().BeNull();
            (await ReadAsync(node)).Should().BeEquivalentTo(hashes.Redis.Fields() ?? Fields());
        }
        else
        {
            var (node, other) = (strings.Add("a"), strings.Add("b"));
            await node.Cache.GetAsync<string>(Key, Ct);
            node.BeforeSubscribe = () => other.Cache.RemoveAsync<string>(Key, Ct).AsTask().GetAwaiter().GetResult();
            await node.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("mine"), Background, Ct);
            await node.Settled();

            node.BeforeSubscribe.Should().BeNull();
            (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be(strings.Store.Values.IsEmpty ? null : "mine");
            node.TookTokens.Should().Be(!shares);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Without_a_distributed_tier_a_change_that_began_before_a_peer_s_refresh_and_ended_beside_it_stays(bool written)
    {
        using var c = new CachePeers(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await node.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), Ct);
        var refresh = other.Published[^1];
        // The first refresh starts the turns.
        c.Deliver(node, refresh);
        var turns = LocalTurns(node.Cache);
        var turn = turns[BackgroundWrites.Stripe(refresh.Key!) % turns.Length];
        using var rebuilding = new ManualResetEventSlim();
        using var changed = new ManualResetEventSlim();
        var changer = Started(
            () =>
            {
                var change = written ? node.Cache.SetAsync(Key, "new", Ct).AsTask() : node.Cache.RemoveAsync<string>(Key, Ct).AsTask();
                change.GetAwaiter().GetResult();
            },
            start: false);
        var dispatcher = Started(() => Tell([.. node.Subscribers], Told.Refresh, refresh), start: false);
        _clock.TimerScheduled += HoldTheRebuild;

        lock (turn)
        {
            changer.Start();
            Until(() => (changer.ThreadState & ThreadState.WaitSleepJoin) != 0).Should().BeTrue("the change waits for the turn");
            dispatcher.Start();
            rebuilding.Wait(Bound, Ct).Should().BeTrue();
        }

        changer.Join(Bound).Should().BeTrue();
        changed.Set();
        dispatcher.Join(Bound).Should().BeTrue();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be(written ? "new" : null);

        void HoldTheRebuild()
        {
            if (Thread.CurrentThread == dispatcher)
            {
                rebuilding.Set();
                changed.Wait(Bound, Ct);
            }
        }
    }

    [Fact]
    public async Task Without_a_distributed_tier_a_refresh_told_to_a_removed_string_does_not_bring_it_back()
    {
        using var c = new CachePeers(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await node.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), Ct);
        var observers = node.Subscribers.ToArray();
        await node.Cache.RemoveAsync<string>(Key, Ct);

        Tell(observers, Told.Refresh, other.Published[^1]);

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Without_a_distributed_tier_a_rebuilt_string_is_dropped_alone_and_not_extended_again(bool extending)
    {
        using var c = new CachePeers(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a", shared: false), c.Add("b", shared: false));
        await node.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), Ct);
        var refresh = other.Published[^1];
        await other.Cache.RemoveAsync<string>(Key, Ct);
        var observers = node.Subscribers.ToArray();
        Tell(observers, Told.Refresh, refresh);
        node.Local.TryGetValue(refresh.Key!, out var rebuilt).Should().BeTrue();
        var refresher = Started(() => node.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(2), Ct).AsTask().GetAwaiter().GetResult(), start: false);

        // A caller may hold the entry's own lock, which an extension takes and a token's callback must not.
        lock (rebuilt!)
        {
            if (extending)
            {
                refresher.Start();
                Until(() => (refresher.ThreadState & ThreadState.WaitSleepJoin) != 0).Should().BeTrue("the extension waits for the entry");
            }

            // By key, it would take a write that replaced the entry meanwhile.
            node.RemoveThrows = true;
            Tell(observers, Told.Removal, other.Published[^1]);
            node.RemoveThrows = false;
        }

        (!extending || refresher.Join(Bound)).Should().BeTrue();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_stored_value_swapped_in_for_a_generated_one_goes_with_a_peer_s_write_told_to_the_generated_one(bool committing, bool shares)
    {
        using var c = new CachePeers(_clock) { AutoDeliver = false, ListableLocal = shares };
        var hook = new StoreHook();
        var (node, other) = (c.Add("a", shares ? hook.Options : null), c.Add("b"));
        var commits = 0;
        IObserver<ICacheEvent>[] generated = [];
        node.BeforeCommit = _ => Committing();
        hook.BeforeCommit = Committing;

        // The stored value is a write this node was not told of.
        await node.Cache.GetOrAddAsync<string>(Key, GenerateBesideAWriteAsync, Background, Ct);
        await node.Settled();
        if (!committing)
        {
            TellGenerated();
        }

        commits.Should().Be(2);
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("later");
        node.TookTokens.Should().Be(!shares);

        void Committing()
        {
            if (++commits == 2)
            {
                generated = [.. node.Subscribers];
                other.Cache.SetAsync(Key, "later", Ct).AsTask().GetAwaiter().GetResult();
                if (committing)
                {
                    TellGenerated();
                }
            }
        }

        async Task<string?> GenerateBesideAWriteAsync(CancellationToken token)
        {
            await other.Cache.SetAsync(Key, "stored", token);
            return "generated";
        }

        // The swapped entry's own token subscribed before its commit: a dispatch that took its observers earlier does not reach it.
        void TellGenerated() => c.Deliver(generated.First(o => o is not TopicWatcher), other.Published[^1]);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_stored_value_swapped_in_after_the_event_found_the_generated_one_goes_with_it(bool shares)
    {
        using var c = new CachePeers(_clock) { AutoDeliver = false, ListableLocal = shares };
        var (node, other) = (c.Add("a"), c.Add("b"));
        using var filling = new ManualResetEventSlim();
        using var found = new ManualResetEventSlim();
        var (held, swapped) = (false, false);
        node.Inner.DuringFill = _ =>
        {
            filling.Set();
            held = found.Wait(Bound, Ct);
        };
        // The write runs on the caller's thread until it first waits.
        var caller = Started(() => node.Cache.GetOrAddAsync<string>(Key, GenerateBesideAWriteAsync, Background, Ct).AsTask().GetAwaiter().GetResult());
        filling.Wait(Bound, Ct).Should().BeTrue();
        var told = new ReadEvent(other.Published[^1], () =>
        {
            found.Set();
            caller.Join(Bound).Should().BeTrue();
            node.Settled().GetAwaiter().GetResult();
            swapped = node.Cache.GetAsync<string>(Key, Ct).AsTask().GetAwaiter().GetResult() == "stored";
            // An event names no value, so the one of the first write stands for the one of this write too.
            c.Store.WriteQuietly(Key, "later");
        });

        node.Subscribers.First(o => o is not TopicWatcher).OnNext(told);

        held.Should().BeTrue();
        swapped.Should().BeTrue();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("later");
        node.TookTokens.Should().Be(!shares);

        async Task<string?> GenerateBesideAWriteAsync(CancellationToken token)
        {
            await other.Cache.SetAsync(Key, "stored", token);
            return "generated";
        }
    }

    [Fact]
    public void Lost_events_reported_beside_a_peer_s_change_do_not_hide_the_change()
    {
        var writes = new BackgroundWrites(0, TimeSpan.Zero, "c", NullLogger.Instance, Substitute.For<ICachingTelemetryProvider>(), _clock);
        writes.Track();
        var (early, late) = (KeyOfLock(5), KeyOfLock(900));
        using var release = new ManualResetEventSlim();
        using var held = new ManualResetEventSlim();
        var holder = Started(() => writes.Exclusive(early, 0, _ =>
        {
            held.Set();
            return release.Wait(Bound, Ct);
        }));
        held.Wait(Bound, Ct).Should().BeTrue();
        var loss = Started(writes.HeardAll);
        Until(() => (loss.ThreadState & ThreadState.WaitSleepJoin) != 0).Should().BeTrue("the loss waits for the stripe that is held");

        using var turn = writes.Enter(late);
        writes.Heard(late);
        release.Set();
        (loss.Join(Bound) && holder.Join(Bound)).Should().BeTrue();

        turn.Keeper.Overheard(late).Should().BeTrue();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void A_peer_s_change_ends_the_watch_of_a_fill_before_it_takes_the_turn_of_the_key(bool lost)
    {
        var writes = new BackgroundWrites(0, TimeSpan.Zero, "c", NullLogger.Instance, Substitute.For<ICachingTelemetryProvider>(), _clock);
        writes.Track();
        var watch = writes.BeginFill(Key);
        Thread? told = null;
        var intact = true;

        // A fill that checks its watch once the change has had its turn must find it ended, or it keeps the older value when the event was already told to all.
        writes.Exclusive(Key, 0, _ =>
        {
            told = Started(() =>
            {
                if (lost)
                {
                    writes.HeardAll();
                }
                else
                {
                    writes.Heard(Key);
                }
            });
            Until(() => (told.ThreadState & ThreadState.WaitSleepJoin) != 0).Should().BeTrue("the change waits for the turn");
            intact = writes.FillIntact(Key, watch);
            return true;
        });

        told!.Join(Bound).Should().BeTrue();
        intact.Should().BeFalse();
        writes.FillIntact(Key, watch).Should().BeFalse();
    }

    [Theory]
    [InlineData("write", false)]
    [InlineData("read", false)]
    [InlineData("generated", false)]
    [InlineData("write", true)]
    [InlineData("read", true)]
    [InlineData("generated", true)]
    public async Task A_string_taken_while_the_node_still_starts_to_listen_is_not_kept(string taken, bool shares)
    {
        using var c = new CachePeers(_clock) { ListableLocal = shares };
        var (node, other) = (c.Add("a"), c.Add("b"));
        if (taken != "generated")
        {
            await other.Cache.SetAsync(Key, "older", Ct);
        }

        var held = new TaskCompletionSource();
        Task second = Task.CompletedTask;
        node.BeforeSubscribe = () =>
        {
            node.Inner.AfterWrite = held.Task;
            if (taken == "read")
            {
                node.Inner.AfterNextRead = held.Task;
            }

            node.Inner.DuringFill = taken == "generated" ? _ => node.Inner.DuringFill = null : null;
            second = taken switch
            {
                "write" => node.Cache.SetAsync(Key, "mine", Ct).AsTask(),
                "read" => node.Cache.GetAsync<string>(Key, Ct).AsTask(),
                _ => node.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("mine"), null, Ct).AsTask(),
            };
            other.Cache.SetAsync(Key, "later", Ct).AsTask().GetAwaiter().GetResult();
        };

        var first = node.Cache.SetAsync("other", "x", Ct).AsTask();
        node.BeforeSubscribe.Should().BeNull();
        held.SetResult();
        await Task.WhenAll(first, second);
        await node.Settled();

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("later");
        node.TookTokens.Should().Be(!shares);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_hash_taken_while_the_node_still_starts_to_listen_is_not_kept(bool written)
    {
        using var c = new PeerCluster(_clock);
        var (node, other) = (c.Add("a"), c.Add("b"));
        var held = new TaskCompletionSource();
        Task second = Task.CompletedTask;
        node.BeforeSubscribe = () =>
        {
            node.Inner.AfterWrite = _ => held.Task;
            second = written
                ? SetAsync(node, Whole, ("r", "1"))
                : node.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<IDictionary<string, string?>>(Fields(("r", "1"))), Dropping, Ct).AsTask();
            SetAsync(other, Merge, ("m", "1")).GetAwaiter().GetResult();
        };

        await node.Cache.GetAsync<string>("absent", Dropping, Ct);
        node.BeforeSubscribe.Should().BeNull();
        held.SetResult();
        await second;

        (await ReadAsync(node)).Should().BeEquivalentTo(c.Redis.Fields());
    }

    [Theory]
    [InlineData(Told.Refresh)]
    [InlineData(Told.Removal)]
    public async Task A_change_told_after_the_hash_cache_was_disposed_throws_nothing(Told told)
    {
        using var c = new PeerCluster(_clock) { AutoDeliver = false };
        var (node, other) = (c.Add("a"), c.Add("b"));
        await SetAsync(node, Whole, ("a", "1"));
        await SetAsync(other, Whole, ("a", "1"));
        var change = await PublishAsync(other, told);
        var observers = node.Subscribers.ToArray();
        await node.Cache.DisposeAsync();

        FluentActions.Invoking(() => Tell(observers, told, change)).Should().NotThrow();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_change_told_after_the_string_cache_was_disposed_throws_nothing(bool shares)
    {
        using var c = new CachePeers(_clock) { AutoDeliver = false, ListableLocal = shares };
        var (node, other) = (c.Add("a"), c.Add("b"));
        await node.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.SetAsync(Key, "new", Ct);
        node.TookTokens.Should().Be(!shares);
        var observers = node.Subscribers.ToArray();
        await node.Cache.DisposeAsync();

        FluentActions.Invoking(() => Tell(observers, Told.Write, other.Published[^1])).Should().NotThrow();
    }

    private static async Task<ICacheEvent> PublishAsync(PeerCluster.Node other, Told told)
    {
        switch (told)
        {
            case Told.Write:
                await SetAsync(other, Whole, ("a", "9"));
                break;
            case Told.Removal:
                await other.Cache.RemoveAsync<string>(Key, Ct);
                break;
            default:
                await SetAsync(other, Merge, ("a", "1"));
                await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), Dropping, Ct);
                break;
        }

        return other.Published[^1];
    }

    private static void Tell(IObserver<ICacheEvent>[] observers, Told told, ICacheEvent change)
    {
        foreach (var observer in observers)
        {
            Tell(observer, told, change);
        }
    }

    private static void Tell(IObserver<ICacheEvent> observer, Told told, ICacheEvent change)
    {
        if (told == Told.Loss)
        {
            ((IMissedEventsObserver)observer).OnEventsMissed(MissedEventsReason.Lost);
        }
        else
        {
            observer.OnNext(change);
        }
    }

    private static Dictionary<string, string?> Fields(params (string Field, string Value)[] fields) =>
        fields.ToDictionary(f => f.Field, f => (string?)f.Value);

    private static Task SetAsync(PeerCluster.Node node, HashCacheEntryOptions options, params (string Field, string Value)[] fields) => SetAsync(node, options, Dropping, fields);

    private static async Task SetAsync(PeerCluster.Node node, HashCacheEntryOptions options, CachePolicy policy, params (string Field, string Value)[] fields) =>
        (await node.Cache.SetAsync<string>(Key, Fields(fields), options, policy, Ct)).Should().BeTrue();

    private static async Task<IDictionary<string, string?>> ReadAsync(PeerCluster.Node node) => await node.Cache.GetAsync<string>(Key, Dropping, Ct);

    /// <summary>A string a refresh rebuilt, with the observers of the one it replaced, and a peer's removal of the key.</summary>
    private static async Task<(IObserver<ICacheEvent>[] Observers, ICacheEvent Removal)> RebuiltAsync(CachePeers c, CachePeers.Node node, CachePeers.Node other)
    {
        await node.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.SetAsync(Key, "old", Ct);
        await other.Cache.RefreshAsync<string>(Key, TimeSpan.FromHours(1), Ct);
        var observers = node.Subscribers.ToArray();
        c.Deliver(node, other.Published[^1]);
        await other.Cache.RemoveAsync<string>(Key, Ct);
        return (observers, other.Published[^1]);
    }

    /// <summary>Runs <paramref name="act"/> on a thread of its own while another holds the key's local turn, and fails when it waits for it.</summary>
    private static void WhileTheTurnIsTaken(MultilayerCacheBase cache, string name, Action act)
    {
        var turns = LocalTurns(cache);
        var ended = false;
        Exception? failed = null;
        lock (turns[BackgroundWrites.Stripe(name) % turns.Length])
        {
            ended = Started(() => failed = Record.Exception(act)).Join(Bound);
        }

        ended.Should().BeTrue("a token's callback does not wait for the turn");
        failed.Should().BeNull();
    }

    private static void LandsOrWaits(Thread writer)
    {
        writer.Start();
        Until(() => writer.Join(0) || (writer.ThreadState & ThreadState.WaitSleepJoin) != 0).Should().BeTrue("the write lands or waits for the turn");
    }

    private static Thread Started(Action body, bool start = true)
    {
        var thread = new Thread(() => body()) { IsBackground = true };
        if (start)
        {
            thread.Start();
        }

        return thread;
    }

    /// <summary>Waits for a state of another thread that nothing signals, and gives up after a fixed number of looks.</summary>
    private static bool Until(Func<bool> reached)
    {
        for (var look = 0; look < 5_000_000; look++)
        {
            if (reached())
            {
                return true;
            }

            Thread.Yield();
        }

        return false;
    }

    private static BackgroundWrites WritesOf(MultilayerCacheBase cache) =>
        (BackgroundWrites)typeof(MultilayerCacheBase).GetField("_background", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(cache)!;

    private static Lock[] LocalTurns(MultilayerCacheBase cache) =>
        (Lock[])typeof(BackgroundWrites).GetField("_stripes", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(WritesOf(cache))!;

    private static bool Watched(MultilayerCacheBase cache) => WritesOf(cache).Filling;

    private static bool LocalTurnFree(MultilayerCacheBase cache, string name)
    {
        var turns = LocalTurns(cache);
        var turn = turns[BackgroundWrites.Stripe(name) % turns.Length];
        if (!turn.TryEnter())
        {
            return false;
        }

        turn.Exit();
        return true;
    }

    private static string KeyOfLock(int number) =>
        Enumerable.Range(0, 200_000).Select(i => $"k{i}").First(k => BackgroundWrites.Stripe(k) % 1024 == number);

    /// <summary>Runs a step inside the token the event is told to: the token reads the transport's id once it took the event and before it changes.</summary>
    private sealed class ReadEvent(ICacheEvent inner, Action read) : ICacheEvent
    {
        private Action? _read = read;

        public CacheEventData? Data => inner.Data;

        public string? Id => inner.Id;

        public string? TransportId
        {
            get
            {
                Interlocked.Exchange(ref _read, null)?.Invoke();
                return inner.TransportId;
            }
        }

        public string? Type => inner.Type;

        public Uri? Source => inner.Source;

        public string? Key => inner.Key;

        public bool IsValid() => inner.IsValid();

        public void AttachTransportId(string? transportId) => inner.AttachTransportId(transportId);
    }
}
