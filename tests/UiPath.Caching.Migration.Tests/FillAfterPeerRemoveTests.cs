using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.Tests;

/// <summary>A value generated before a peer's removal and stored after it is taken back once the removal is heard.</summary>
public sealed class FillAfterPeerRemoveTests : RouterTestBase
{
    private static readonly Item Old = new("old");
    private static readonly Item New = new("new");

    private readonly ConcurrentDictionary<Uri, ConcurrentQueue<Action>> _mail = [];

    [Fact]
    public async Task A_fill_stored_after_a_peers_removal_is_removed_when_the_event_arrives()
    {
        using var metrics = new MeterCollector(CacheName);
        var (node, peer) = LatePair();
        await StoreLateAsync(node, peer, "k");
        Stored("k").Should().Be(Old, "the store won, since the removal came first");

        await HearAsync(node);

        Stored("k").Should().BeNull();
        metrics.Count(RouterTelemetry.RouterFillUndone, "result", RecentFills.Undone).Should().Be(1);
    }

    [Fact]
    public async Task A_removal_heard_while_the_store_is_on_its_way_takes_it_back()
    {
        var (node, peer) = (NewNode(), NewNode());
        var landing = Gate();
        node.LibraryBackend.InFlight = _ => landing.Task;
        var load = LoadAsync(node, "k", Old);
        await SpinAsync(() => node.LibraryBackend.Writes == 1);
        node.LibraryBackend.InFlight = null;

        await peer.Cache.RemoveAsync("k", Ct);
        landing.SetResult();
        await load;
        await node.Core.DrainAsync().WaitAsync(Ct);

        Stored("k").Should().BeNull();
        node.LibraryBackend.Removes.Should().Be(1);
    }

    [Fact]
    public async Task A_store_whose_outcome_is_not_known_is_taken_back_too()
    {
        var (node, peer) = LatePair();
        node.LibraryBackend.WriteOutcome = WriteOutcome.Unknown;
        await StoreLateAsync(node, peer, "k");
        node.LibraryBackend.WriteOutcome = WriteOutcome.Committed;
        Put("k", Old);

        // Not drained: the key stays pending on a clock that does not move.
        Hear(node);

        await SpinAsync(() => Stored("k") is null);
        Stored("k").Should().BeNull();
    }

    [Fact]
    public async Task A_removal_heard_before_the_store_refuses_it_and_sends_nothing_more()
    {
        var (node, peer) = (NewNode(), NewNode());

        await node.Cache.GetOrAddAsync(
            "k",
            async _ =>
            {
                await peer.Cache.RemoveAsync("k", Ct);
                return Old;
            },
            default,
            Ct);
        await node.Core.DrainAsync().WaitAsync(Ct);

        Stored("k").Should().BeNull();
        node.LibraryBackend.Writes.Should().Be(0);
        node.LibraryBackend.Removes.Should().Be(0);
        node.Cache.StoredFills!.Any.Should().BeFalse();
    }

    [Fact]
    public async Task A_third_node_that_read_the_old_value_drops_it()
    {
        var (node, peer) = LatePair();
        var third = NewNode();
        await StoreLateAsync(node, peer, "k");
        await HearAsync(third);
        (await third.Cache.TryGetAsync("k", Ct)).Should().Be(Old);
        third.IsLocal("k").Should().BeTrue();

        await HearAsync(node);
        await HearAsync(third);

        third.IsLocal("k").Should().BeFalse();
        (await third.Cache.TryGetAsync("k", Ct)).Should().BeNull();
    }

    [Fact]
    public async Task An_undo_makes_no_other_node_undo()
    {
        var (node, peer) = LatePair();
        var (second, third) = (NewNode(), NewNode());
        await StoreLateAsync(node, peer, "k");
        await HearAsync(second);
        await HearAsync(third);
        await HearAsync(node);

        // The next loads fill the key before the undo is heard, and hear of each other's stores.
        await LoadAsync(second, "k", New);
        await LoadAsync(third, "k", New);
        foreach (var each in new[] { second, third, peer, node, second, third })
        {
            await HearAsync(each);
        }

        Stored("k").Should().Be(New);
        new[] { node, peer, second, third }.Sum(each => each.LibraryBackend.Removes).Should().Be(2, "the removal and one undo");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_write_after_the_removal_is_not_replaced_by_the_older_value_of_a_third_node(bool takesBack)
    {
        var (late, other) = LatePair();
        var third = NewNode();
        if (!takesBack)
        {
            late.Cache.TakeNothingBack();
        }

        var (oldMade, middleMade) = (Gate(), Gate());

        // The database holds "old" while the first node loads it.
        var oldLoad = LoadAsync(late, "k", Old, oldMade.Task);

        // It moves to "middle", and the key is removed. The third node hears of it, misses and loads "middle".
        await other.Cache.RemoveAsync("k", Ct);
        await HearAsync(third);
        var middleLoad = LoadAsync(third, "k", new Item("middle"), middleMade.Task);
        oldMade.SetResult();
        await oldLoad;

        // It moves to "new", which another node stores over the old value.
        await other.Cache.SetAsync("k", New, default, Ct);
        Stored("k").Should().Be(New);

        // The first node hears of the removal only, and its undo takes the newer value.
        await HearAsync(late, 1);
        middleMade.SetResult();
        await middleLoad;
        await HearAllAsync(late, other, third);

        Stored("k").Should().BeOneOf(null, New);
    }

    [Fact]
    public async Task A_peers_write_alone_leaves_a_fill_that_asked_for_an_absent_key()
    {
        var (node, peer) = LatePair();
        await LoadAsync(node, "k", Old);

        await peer.Cache.SetAsync("k", New, default, Ct);
        await HearAsync(node);

        Stored("k").Should().Be(New);
        node.LibraryBackend.Removes.Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_batch_that_stores_with_no_check_gives_way_to_a_peers_write(bool heardWhileLoading)
    {
        var (node, peer) = LatePair();
        node.LibraryBackend.UsesPlainBatch = node.LibraryBackend.StoresBatchLoads = true;

        await BatchAsync(node, "k", async () =>
        {
            await peer.Cache.SetAsync("k", New, default, Ct);
            if (heardWhileLoading)
            {
                await HearAsync(node);
            }

            return Old;
        });
        await HearAsync(node);
        await node.Core.DrainAsync().WaitAsync(Ct);

        Stored("k").Should().BeNull();
    }

    [Theory]
    [InlineData(64)]
    [InlineData(65)]
    [InlineData(200)]
    public async Task A_change_heard_while_a_batch_loads_takes_back_its_key_alone(int count)
    {
        var (node, peer) = LatePair();
        node.LibraryBackend.UsesPlainBatch = node.LibraryBackend.StoresBatchLoads = true;

        // The first key is there twice, and a batch stores the first state of a key.
        KeyValuePair<CacheKey, string>[] entries = [.. Enumerable.Range(0, count - 1).Select(static i => new KeyValuePair<CacheKey, string>(new CacheKey($"k{i}"), $"s{i}")), new(new CacheKey("k0"), "again")];

        await ((ICache<Item>)node.Cache).GetOrAddAsync<string>(
            entries,
            async (states, _) =>
            {
                await peer.Cache.RemoveAsync("k0", Ct);
                await peer.Cache.RemoveAsync($"k{count - 2}", Ct);
                await peer.Cache.RemoveAsync("other", Ct);
                await HearAsync(node);
                return [.. states.Select(static state => new KeyValuePair<string, Item?>(state, Old))];
            },
            Ct);
        await node.Core.DrainAsync().WaitAsync(Ct);

        node.LibraryBackend.Removes.Should().Be(2);
        Stored("k0").Should().BeNull();
        Stored($"k{count - 2}").Should().BeNull();
        Stored("k1").Should().Be(Old);
    }

    [Fact]
    public async Task A_null_that_a_batch_stored_is_taken_back_too()
    {
        var (node, peer) = LatePair();
        node.LibraryBackend.UsesPlainBatch = node.LibraryBackend.StoresBatchLoads = node.LibraryBackend.StoresNull = true;
        node.Cache.CacheNullValues = true;
        await BatchAsync(node, "k", async () =>
        {
            await peer.Cache.RemoveAsync("k", Ct);
            return null;
        });
        Holds("k").Should().BeTrue();

        await HearAsync(node);

        Holds("k").Should().BeFalse();
    }

    [Theory]
    [InlineData(1)]
    [InlineData(20)]
    public async Task A_batch_remembers_only_the_keys_it_stored(int others)
    {
        var (node, peer) = LatePair();
        node.LibraryBackend.UsesPlainBatch = node.LibraryBackend.StoresBatchLoads = true;
        await LoadAsync(peer, "found", New);
        KeyValuePair<CacheKey, string>[] entries =
        [
            new(new CacheKey("twin"), "same"),
            new(new CacheKey("found"), "found"),
            .. Enumerable.Range(0, others).Select(static i => new KeyValuePair<CacheKey, string>(new CacheKey($"k{i}"), $"s{i}")),
            new(new CacheKey("twin2"), "same"),
        ];

        // It answers for a key that was found, and for a state nobody asked for.
        await ((ICache<Item>)node.Cache).GetOrAddAsync<string>(
            entries,
            (states, _) => Task.FromResult<KeyValuePair<string, Item?>[]>([.. states.Append("found").Append("nobody").Select(static state => new KeyValuePair<string, Item?>(state, Old))]),
            Ct);

        node.Cache.StoredFills!.Count.Should().Be(others + 1);
        await peer.Cache.SetAsync("found", New, default, Ct);
        await peer.Cache.SetAsync("twin2", New, default, Ct);
        await HearAsync(node);
        Stored("found").Should().Be(New);
        Stored("twin2").Should().Be(New);
    }

    [Fact]
    public async Task A_batch_that_stores_with_no_check_gives_way_to_a_write_of_its_own_node()
    {
        var node = NewNode();
        node.LibraryBackend.UsesPlainBatch = node.LibraryBackend.StoresBatchLoads = true;

        await BatchAsync(node, "k", async () =>
        {
            await node.Cache.SetAsync("k", New, default, Ct);
            return Old;
        });
        await node.Core.DrainAsync().WaitAsync(Ct);

        Stored("k").Should().BeNull();
    }

    [Fact]
    public async Task A_batch_that_stores_with_no_check_stays_after_a_refresh_by_its_own_node()
    {
        var node = NewNode();
        node.LibraryBackend.UsesPlainBatch = node.LibraryBackend.StoresBatchLoads = true;
        node.LibraryBackend.RefreshOutcome = WriteOutcome.Committed;

        await BatchAsync(node, "k", async () =>
        {
            (await node.Cache.RefreshAsync("k", default, Ct)).Should().BeTrue();
            return New;
        });
        await node.Core.DrainAsync().WaitAsync(Ct);

        Stored("k").Should().Be(New);
    }

    [Fact]
    public async Task A_clear_takes_back_every_fill()
    {
        var (node, peer) = LatePair();
        Task? clear = null;
        await LoadAsync(node, "a", Old);
        await node.Cache.GetOrAddAsync(
            "b",
            async _ =>
            {
                clear = peer.Cache.ClearAsync(Ct).AsTask();
                await clear;
                return Old;
            },
            default,
            Ct);
        await LoadAsync(node, "a", Old);
        Stored("b").Should().Be(Old);

        await HearAsync(node);

        Stored("a").Should().BeNull();
        Stored("b").Should().BeNull();
    }

    [Fact]
    public async Task A_merged_removal_takes_back_the_fills_of_the_keys_it_names()
    {
        var (node, peer) = LatePair();
        await LoadAsync(node, "a", Old);
        await LoadAsync(node, "b", Old);
        await LoadAsync(node, "c", Old);
        var attempts = Bus.Attempts;
        var hold = Bus.Hold = Gate();
        var removals = new List<Task> { peer.Cache.RemoveAsync("x", Ct).AsTask() };
        await SpinAsync(() => Bus.Attempts > attempts);
        removals.Add(peer.Cache.RemoveAsync("a", Ct).AsTask());
        removals.Add(peer.Cache.RemoveAsync("b", Ct).AsTask());

        // Both stores landed after the removals.
        Put("a", Old);
        Put("b", Old);
        Bus.Hold = null;
        hold.SetResult();
        await Task.WhenAll(removals).WaitAsync(Ct);
        Bus.Events.Should().Contain(ev => ev.Type == KnownEventTypes.TopicInvalidated && ev.Data!.Properties!.ContainsKey(RemovalMerger.KeysProperty));

        await HearAsync(node);

        Stored("a").Should().BeNull();
        Stored("b").Should().BeNull();
        Stored("c").Should().Be(Old);
        node.LibraryBackend.Removes.Should().Be(2);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_change_by_the_node_itself_after_its_fill_ends_the_undo(bool writes)
    {
        var (node, peer) = LatePair();
        await StoreLateAsync(node, peer, "k");
        if (writes)
        {
            await node.Cache.SetAsync("k", New, default, Ct);
        }
        else
        {
            await node.Cache.RemoveAsync("k", Ct);
        }

        var removes = node.LibraryBackend.Removes;
        await HearAsync(node);

        node.LibraryBackend.Removes.Should().Be(removes);
        Stored("k").Should().Be(writes ? New : null);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_refresh_by_the_node_itself_after_its_fill_keeps_the_undo(bool uncertain)
    {
        var (node, peer) = LatePair();
        await StoreLateAsync(node, peer, "k");
        node.LibraryBackend.RefreshOutcome = uncertain ? WriteOutcome.Unknown : null;
        (await node.Cache.RefreshAsync("k", default, Ct)).Should().Be(!uncertain);

        // Not drained: a key with an unknown outcome stays pending on a clock that does not move.
        Hear(node);

        await SpinAsync(() => Stored("k") is null);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_change_by_the_node_itself_of_unknown_outcome_keeps_the_undo(bool writes)
    {
        var (node, peer) = LatePair();
        await StoreLateAsync(node, peer, "k");
        node.LibraryBackend.WriteOutcome = WriteOutcome.Unknown;
        (writes ? await node.Cache.SetAsync("k", New, default, Ct) : await node.Cache.RemoveAsync("k", Ct)).Should().Be(WriteOutcome.Unknown);
        node.LibraryBackend.WriteOutcome = WriteOutcome.Committed;
        Stored("k").Should().NotBeNull();

        Hear(node);

        await SpinAsync(() => Stored("k") is null);
    }

    [Fact]
    public async Task A_refresh_by_a_peer_leaves_the_fill()
    {
        var (node, peer) = LatePair();
        await LoadAsync(node, "k", New);
        (await peer.Cache.RefreshAsync("k", default, Ct)).Should().BeTrue();

        await HearAsync(node);

        Stored("k").Should().Be(New);
        node.IsLocal("k").Should().BeFalse();
    }

    [Theory]
    [InlineData("write", nameof(PeerChangeKinds.Write))]
    [InlineData("fill", nameof(PeerChangeKinds.None))]
    [InlineData("refresh", nameof(PeerChangeKinds.None))]
    [InlineData("remove", nameof(PeerChangeKinds.Removal))]
    [InlineData("write fill", nameof(PeerChangeKinds.Removal))]
    [InlineData("write remove", nameof(PeerChangeKinds.Removal))]
    [InlineData("write refresh", nameof(PeerChangeKinds.Removal))]
    [InlineData("write write", nameof(PeerChangeKinds.Write))]
    public async Task A_change_that_could_not_be_published_is_told_again_with_its_cause(string changes, string told)
    {
        var node = NewNode();
        Put("k", Old);
        foreach (var change in changes.Split(' '))
        {
            if (change == "fill")
            {
                Take("k");
            }

            Bus.FailNext = 1;
            await ChangeAsync(node, change);
        }

        await RunBackgroundAsync(node, TimeSpan.FromMilliseconds(100));

        Bus.Events[^1].Type.Should().Be(KnownEventTypes.CacheRemoved, "it is told again as an eviction");
        PeerChanges.Of(Bus.Events[^1]).ToString().Should().Be(told);
    }

    [Theory]
    [InlineData("write", nameof(PeerChangeKinds.Write))]
    [InlineData("fill", nameof(PeerChangeKinds.None))]
    [InlineData("refresh", nameof(PeerChangeKinds.None))]
    [InlineData("remove", nameof(PeerChangeKinds.Removal))]
    [InlineData("write remove", nameof(PeerChangeKinds.Removal))]
    public async Task A_change_whose_outcome_is_not_known_is_told_with_its_cause_once_it_has_settled(string changes, string told)
    {
        var node = NewNode();
        node.LibraryBackend.WriteOutcome = WriteOutcome.Unknown;
        node.LibraryBackend.RefreshOutcome = WriteOutcome.Unknown;
        foreach (var change in changes.Split(' '))
        {
            await ChangeAsync(node, change);
        }

        var before = Bus.Events.Count;
        await RunBackgroundAsync(node, TimeSpan.FromSeconds(30));

        PeerChanges.Of(Bus.Events.Skip(before).Should().ContainSingle().Subject).ToString().Should().Be(told);
    }

    [Fact]
    public async Task An_undo_whose_outcome_is_not_known_is_told_as_an_undo_once_it_has_settled()
    {
        var (node, peer) = LatePair();
        await StoreLateAsync(node, peer, "k");
        node.LibraryBackend.WriteOutcome = WriteOutcome.Unknown;
        Hear(node);
        await SpinAsync(() => node.Cache.PendingKeyCount == 1 && node.Cache.StoredFills!.Undoing == 0);
        var before = Bus.Events.Count;

        await RunBackgroundAsync(node, TimeSpan.FromSeconds(30));

        PeerChanges.Of(Bus.Events.Skip(before).Should().ContainSingle().Subject).Should().Be(PeerChangeKinds.Undo);
    }

    [Fact]
    public async Task An_undo_that_waits_for_a_write_of_its_own_node_leaves_that_write()
    {
        using var metrics = new MeterCollector(CacheName);
        var (node, peer) = LatePair();
        await StoreLateAsync(node, peer, "k");
        var landing = Gate();
        node.LibraryBackend.InFlight = _ => landing.Task;
        var writes = node.LibraryBackend.Writes;
        var write = node.Cache.SetAsync("k", New, default, Ct).AsTask();
        await SpinAsync(() => node.LibraryBackend.Writes > writes);

        Hear(node);
        node.LibraryBackend.InFlight = null;
        landing.SetResult();
        await write;
        await node.Core.DrainAsync().WaitAsync(Ct);

        Stored("k").Should().Be(New);
        metrics.Count(RouterTelemetry.RouterFillUndone, "result", RecentFills.Superseded).Should().Be(1);
    }

    [Fact]
    public async Task A_removal_heard_after_ten_seconds_leaves_the_fill()
    {
        var (node, peer) = LatePair();
        await StoreLateAsync(node, peer, "k");
        Clock.Advance(RecentFills.Lifetime);

        await HearAsync(node);

        Stored("k").Should().Be(Old);
        node.LibraryBackend.Removes.Should().Be(0);
    }

    [Fact]
    public async Task Lost_events_take_nothing_back()
    {
        var node = NewNode();
        await LoadAsync(node, "k", Old);

        Bus.Gap(node.Source, MissedEventsReason.SubscriptionGap);
        await node.Core.DrainAsync().WaitAsync(Ct);

        Stored("k").Should().Be(Old);
        node.IsLocal("k").Should().BeFalse();
    }

    [Fact]
    public async Task A_cache_that_hears_nobody_or_has_no_origin_remembers_nothing()
    {
        var noOrigin = new FakeBackend(Store, Clock) { NoOrigin = true };
        NewNode(library: noOrigin).Cache.StoredFills.Should().BeNull();
        Bus.Off = true;
        NewNode().Cache.StoredFills.Should().BeNull();
    }

    [Fact]
    public async Task A_cache_with_no_local_tier_hears_removals_and_takes_its_fill_back()
    {
        Bus.Carry = Carry;
        var (node, peer) = (NewNode(localCap: TimeSpan.Zero), NewNode(localCap: TimeSpan.Zero));
        await StoreLateAsync(node, peer, "k");

        await HearAsync(node);

        Stored("k").Should().BeNull();
        Bus.Events.Should().HaveCount(3, "a store, a removal and an undo, each told once");
    }

    [Fact]
    public async Task A_removal_in_bypass_is_told_when_the_cache_has_no_local_tier()
    {
        Bus.Carry = Carry;
        var (node, peer) = (NewNode(localCap: TimeSpan.Zero), NewNode(localCap: TimeSpan.Zero));
        await peer.Router.EnterBypassAsync(Ct);
        await StoreLateAsync(node, peer, "k");
        Stored("k").Should().Be(Old);

        await RunBackgroundAsync(peer, TimeSpan.FromMilliseconds(100));
        await HearAsync(node);

        Stored("k").Should().BeNull();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_event_that_a_peer_may_need_is_sent_again_for_as_long_as_the_peer_remembers_its_fills(bool undo)
    {
        Bus.Carry = Carry;
        var (node, peer) = (NewNode(localCap: TimeSpan.FromSeconds(1)), NewNode(localCap: TimeSpan.FromSeconds(1)));
        if (undo)
        {
            await StoreLateAsync(node, peer, "k");
        }

        // The last of them is more than three seconds after the first.
        var before = Bus.Events.Count;
        Bus.FailNext = 6;
        if (undo)
        {
            Hear(node);
        }
        else
        {
            await node.Cache.RemoveAsync("k", Ct);
        }

        await RunBackgroundAsync(node, TimeSpan.FromMilliseconds(100));

        PeerChanges.Of(Bus.Events.Skip(before).Should().ContainSingle().Subject).Should().Be(undo ? PeerChangeKinds.Undo : PeerChangeKinds.Removal);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_store_that_lands_after_its_undo_is_taken_back_again_unless_the_node_has_written_since(bool writes)
    {
        var (node, peer) = LatePair();
        node.LibraryBackend.WriteOutcome = WriteOutcome.Unknown;
        await StoreLateAsync(node, peer, "k");
        node.LibraryBackend.WriteOutcome = WriteOutcome.Committed;
        Hear(node);
        await SpinAsync(() => node.LibraryBackend.Removes == 1 && node.Cache.StoredFills!.Undoing == 0);
        node.Cache.PendingKeyCount.Should().Be(1);
        Put("k", Old);
        if (writes)
        {
            await node.Cache.SetAsync("k", New, default, Ct);
        }

        await RunBackgroundAsync(node, TimeSpan.FromSeconds(30));

        Stored("k").Should().Be(writes ? New : null);
        node.LibraryBackend.Removes.Should().Be(writes ? 1 : 2);
    }

    [Fact]
    public async Task A_refused_undo_is_counted_and_logged()
    {
        using var metrics = new MeterCollector(CacheName);
        var logger = new RecordingLogger();
        Bus.Carry = Carry;
        await using var node = TestNode.Create(Bus, Clock, Store, CacheName, logger: logger);
        var peer = NewNode();
        await StoreLateAsync(node, peer, "k");
        node.LibraryBackend.WriteOutcome = node.SourceBackend.WriteOutcome = WriteOutcome.NotSent;

        await HearAsync(node);

        Stored("k").Should().Be(Old);
        metrics.Count(RouterTelemetry.RouterFillUndone, "result", RecentFills.Refused).Should().Be(1);
        logger.Entries.Should().ContainSingle(entry => entry.Message.Contains("taking it back was refused", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task An_undo_in_bypass_goes_to_the_library_client_that_stored_the_value(bool withoutSource)
    {
        Bus.Carry = Carry;
        await using var node = TestNode.Create(Bus, Clock, Store, CacheName, withoutSource: withoutSource);
        var peer = NewNode();
        await StoreLateAsync(node, peer, "k");
        await node.Router.EnterBypassAsync(Ct);

        await HearAsync(node);

        Stored("k").Should().BeNull();
        node.LibraryBackend.Removes.Should().Be(1);
        node.SourceBackend.Removes.Should().Be(0);
    }

    [Fact]
    public async Task An_undo_that_the_library_client_refuses_is_not_sent_by_the_source_client()
    {
        using var metrics = new MeterCollector(CacheName);
        var (node, peer) = LatePair();
        await StoreLateAsync(node, peer, "k");
        node.LibraryBackend.WriteOutcome = WriteOutcome.NotSent;

        await HearAsync(node);

        node.SourceBackend.Removes.Should().Be(0);
        metrics.Count(RouterTelemetry.RouterFillUndone, "result", RecentFills.Refused).Should().Be(1);
    }

    [Fact]
    public async Task A_slow_undo_does_not_hold_back_the_next_event()
    {
        var (node, peer) = LatePair();
        await StoreLateAsync(node, peer, "k");
        await LoadAsync(node, "other", Old);
        await peer.Cache.RemoveAsync("other", Ct);
        var landing = Gate();
        node.LibraryBackend.RemoveInFlight = _ => landing.Task;

        try
        {
            await BoundedAsync(Task.Run(() => Hear(node), Ct), "both events, while no undo can end", TimeSpan.FromSeconds(5));
            node.IsLocal("other").Should().BeFalse();
            await SpinAsync(() => node.LibraryBackend.Removes == 2);
        }
        finally
        {
            landing.SetResult();
        }

        await node.Core.DrainAsync().WaitAsync(Ct);
    }

    [Fact]
    public async Task A_load_begun_while_an_undo_runs_does_not_store()
    {
        var (node, peer) = LatePair();
        await StoreLateAsync(node, peer, "k");
        var (landing, made) = (Gate(), Gate());
        node.LibraryBackend.RemoveInFlight = _ => landing.Task;
        Hear(node);
        await SpinAsync(() => node.LibraryBackend.Removes == 1);
        Take("k");
        var load = LoadAsync(node, "k", new Item("middle"), made.Task);

        // The write that the undo is about to take is newer than what the load has read.
        await peer.Cache.SetAsync("k", New, default, Ct);
        landing.SetResult();
        await node.Core.DrainAsync().WaitAsync(Ct);
        made.SetResult();
        await load;

        Stored("k").Should().BeNull();
    }

    [Fact]
    public async Task A_stop_ends_while_an_undo_runs_and_the_undo_ends_with_its_command()
    {
        var (node, peer) = LatePair();
        await StoreLateAsync(node, peer, "k");
        var landing = Gate();
        node.LibraryBackend.RemoveInFlight = _ => landing.Task;
        Hear(node);
        await SpinAsync(() => node.LibraryBackend.Removes == 1);

        await node.Time.AdvanceUntilAsync(node.StartStop(Ct), TimeSpan.FromSeconds(1), Ct);

        node.Cache.StoredFills!.Undoing.Should().Be(1, "the stop did not wait for a client that does not answer");

        // The rest of the stop waits for the command, as for any other, so the node's dispose ends once the client gives up.
        landing.SetResult();
        await SpinAsync(() => node.Cache.StoredFills.Undoing == 0);
    }

    [Fact]
    public async Task An_undo_that_could_not_be_published_is_told_again_as_an_undo()
    {
        var (node, peer) = LatePair();
        await StoreLateAsync(node, peer, "k");
        Bus.FailNext = 1;

        Hear(node);
        await RunBackgroundAsync(node, TimeSpan.FromMilliseconds(100));

        PeerChanges.Of(Bus.Events[^1]).Should().Be(PeerChangeKinds.Undo);
    }

    private static Task ChangeAsync(TestNode node, string change) => change switch
    {
        "write" => node.Cache.SetAsync("k", New, default, Ct).AsTask(),
        "fill" => LoadAsync(node, "k", New),
        "refresh" => node.Cache.RefreshAsync("k", default, Ct).AsTask(),
        _ => node.Cache.RemoveAsync("k", Ct).AsTask(),
    };

    private static TaskCompletionSource Gate() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static Task<Item?> LoadAsync(TestNode node, string key, Item value, Task? made = null) =>
        node.Cache.GetOrAddAsync(
            key,
            async _ =>
            {
                await (made ?? Task.CompletedTask);
                return value;
            },
            default,
            Ct).AsTask();

    private static Task<KeyValuePair<string, Item?>[]> BatchAsync(TestNode node, string key, Func<Task<Item?>> make) =>
        ((ICache<Item>)node.Cache).GetOrAddAsync<string>(
            [new KeyValuePair<CacheKey, string>(new CacheKey(key), key)],
            async (keys, _) => [new KeyValuePair<string, Item?>(keys[0], await make())],
            Ct).AsTask();

    private static async Task SpinAsync(Func<bool> condition)
    {
        // The bound only turns a condition that never comes true into a failure; it is not a delay.
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        bound.CancelAfter(TimeSpan.FromSeconds(5));
        while (!condition())
        {
            bound.Token.ThrowIfCancellationRequested();
            await Task.Yield();
        }
    }

    /// <summary>The node loads the old value, the peer removes the key while the generator runs, and the store wins before the removal is heard.</summary>
    private static Task<Item?> StoreLateAsync(TestNode node, TestNode peer, string key) =>
        node.Cache.GetOrAddAsync(
            key,
            async _ =>
            {
                await peer.Cache.RemoveAsync(key, Ct);
                return Old;
            },
            default,
            Ct).AsTask();

    /// <summary>Two nodes whose events wait until a test lets a node hear them.</summary>
    private (TestNode Node, TestNode Peer) LatePair()
    {
        Bus.Carry = Carry;
        return (NewNode(), NewNode());
    }

    private void Carry(ICacheEvent @event, Uri to, Action deliver) => _mail.GetOrAdd(to, static _ => []).Enqueue(deliver);

    private void Hear(TestNode node, int count = int.MaxValue)
    {
        for (; count > 0 && _mail.TryGetValue(node.Source, out var mail) && mail.TryDequeue(out var deliver); count--)
        {
            deliver();
        }
    }

    private async Task HearAsync(TestNode node, int count = int.MaxValue)
    {
        Hear(node, count);
        await node.Core.DrainAsync().WaitAsync(Ct);
    }

    private async Task HearAllAsync(params TestNode[] nodes)
    {
        while (nodes.Any(node => _mail.TryGetValue(node.Source, out var mail) && !mail.IsEmpty))
        {
            foreach (var node in nodes)
            {
                await HearAsync(node);
            }
        }
    }

    private Item? Stored(string key)
    {
        lock (Store)
        {
            return Store.GetValueOrDefault(key);
        }
    }

    private bool Holds(string key)
    {
        lock (Store)
        {
            return Store.ContainsKey(key);
        }
    }

    private void Put(string key, Item value)
    {
        lock (Store)
        {
            Store[key] = value;
        }
    }

    private void Take(string key)
    {
        lock (Store)
        {
            Store.Remove(key);
        }
    }
}
