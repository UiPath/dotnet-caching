using UiPath.Caching.Tests.Fakes;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests;

/// <summary>A value generated before a peer's removal and stored after it is taken back once the removal is heard.</summary>
public class FillAfterPeerRemoveTests
{
    private static readonly CacheKey Key = new("k");
    private static readonly CachePolicy Policy = new() { DistributedExpiration = TimeSpan.FromMinutes(10), LocalExpiration = TimeSpan.FromMinutes(10) };

    private static readonly CachePolicy Background = new() { DistributedExpiration = TimeSpan.FromMinutes(10), LocalExpiration = TimeSpan.FromMinutes(10), BackgroundDistributedWrite = true };

    private static readonly CachePolicy FailSafe = new() { DistributedExpiration = TimeSpan.FromMinutes(10), LocalExpiration = TimeSpan.FromMinutes(10), FailSafeEnabled = true, FailSafeDistributedEnabled = true };

    private readonly List<TaskCompletionSource> _gates = [];
    private readonly ManualTimeProvider _clock = new(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_fill_stored_after_a_peers_removal_is_removed_when_the_event_arrives()
    {
        using var peers = Late();
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        async Task<string?> Generate(CancellationToken token)
        {
            await b.Cache.RemoveAsync<string>(Key, token);
            return "old";
        }

        await a.Cache.GetOrAddAsync<string>(Key, Generate, Policy, Ct);
        peers.Store.Values["k"].Should().Be("old", "the store won, since the removal came first");

        peers.Deliver(a, b.Published.Single());

        await SpinAsync(() => peers.Store.Values.IsEmpty);
    }

    [Fact]
    public async Task A_hash_fill_stored_after_a_peers_removal_is_removed_when_the_event_arrives()
    {
        using var peers = new PeerCluster(_clock) { AutoDeliver = false };
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        async Task<IDictionary<string, string?>> Generate(CancellationToken token)
        {
            await b.Cache.RemoveAsync<string>("k", token);
            return new Dictionary<string, string?> { ["f"] = "old" };
        }

        await a.Cache.GetOrAddAsync<string>("k", Generate, Policy, Ct);
        peers.Redis.Fields().Should().NotBeNull("the store won, since the removal came first");

        peers.Deliver(a, b.Published.Single());

        await SpinAsync(() => peers.Redis.Fields() is null);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_write_after_the_removal_is_not_replaced_by_the_older_value_of_a_third_node(bool takesBack)
    {
        using var peers = Late();
        var (late, other, third) = (peers.Add("late"), peers.Add("other"), peers.Add("third"));
        if (!takesBack)
        {
            late.Cache.TakeNothingBack();
        }

        var (oldMade, middleMade) = (Gate(), Gate());

        // The database holds "old" while the first node loads it.
        var oldLoad = late.Cache.GetOrAddAsync<string>(Key, async _ => { await oldMade.Task; return "old"; }, Policy, Ct).AsTask();

        // It moves to "middle", and the key is removed. The third node hears of it, misses and loads "middle".
        await other.Cache.RemoveAsync<string>(Key, Ct);
        var removal = other.Published.Single();
        peers.Deliver(third, removal);
        var middleLoad = third.Cache.GetOrAddAsync<string>(Key, async _ => { await middleMade.Task; return "middle"; }, Policy, Ct).AsTask();
        oldMade.SetResult();
        await oldLoad;

        // It moves to "new", which another node stores over the old value.
        await other.Cache.SetAsync<string>(Key, "new", Policy, Ct);
        peers.Store.Values["k"].Should().Be("new");

        // The first node hears of the removal, and takes back what it believes to be its own value.
        peers.Deliver(late, removal);
        if (takesBack)
        {
            await SpinAsync(() => late.Published.Count > 0);
        }

        middleMade.SetResult();
        await middleLoad;

        // Every event arrives in the end.
        peers.Deliver(third, other.Published[^1]);
        peers.Deliver(late, other.Published[^1]);
        foreach (var undone in late.Published)
        {
            peers.Deliver(third, undone);
            peers.Deliver(other, undone);
        }

        await SpinAsync(() => third.Cache.StoredFills is { Undoing: 0 });
        new object?[] { null, "new" }.Should().Contain(peers.Store.Values.GetValueOrDefault("k"));
    }

    [Fact]
    public async Task A_write_after_the_removal_of_a_hash_is_not_replaced_by_the_older_value_of_a_third_node()
    {
        using var peers = new PeerCluster(_clock) { AutoDeliver = false };
        var (late, other, third) = (peers.Add("late"), peers.Add("other"), peers.Add("third"));
        var (oldMade, middleMade) = (Gate(), Gate());
        Task<IDictionary<string, string?>> Load(PeerCluster.Node node, string value, Task made) => node.Cache.GetOrAddAsync<string>(
            "k",
            async _ =>
            {
                await made;
                return new Dictionary<string, string?> { ["f"] = value };
            },
            Policy,
            Ct).AsTask();
        var oldLoad = Load(late, "old", oldMade.Task);
        await other.Cache.RemoveAsync<string>("k", Ct);
        var removal = other.Published.Single();
        peers.Deliver(third, removal);
        var middleLoad = Load(third, "middle", middleMade.Task);
        oldMade.SetResult();
        await oldLoad;
        await other.Cache.SetAsync<string>("k", new Dictionary<string, string?> { ["f"] = "new" }, Policy, Ct);
        peers.Redis.Fields()!["f"].Should().Be("new");

        peers.Deliver(late, removal);
        await SpinAsync(() => late.Published.Count > 0);
        middleMade.SetResult();
        await middleLoad;
        peers.Redis.Fields()!["f"].Should().Be("middle", "the undo took the newer value, and the older load found no key");
        peers.Deliver(third, other.Published[^1]);
        peers.Deliver(third, late.Published.Single());

        await SpinAsync(() => peers.Redis.Fields() is null);
    }

    [Fact]
    public async Task A_removal_heard_while_the_store_is_on_its_way_takes_it_back()
    {
        using var peers = Late();
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        var landing = Gate();
        a.Inner.Sending = removal => removal ? null : landing.Task;
        var load = LoadAsync(a, "old");
        await SpinAsync(() => CachePeers.WriteInFlight(a.Cache, "k"));

        await b.Cache.RemoveAsync<string>(Key, Ct);
        peers.Deliver(a, b.Published.Single());
        landing.SetResult();
        await load;

        await SpinAsync(() => a.Published.Count == 1);
        peers.Store.Values.Should().BeEmpty();
    }

    [Fact]
    public async Task A_store_that_failed_after_it_landed_is_taken_back_too()
    {
        using var peers = Late();
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        a.Inner.DuringFill = key =>
        {
            peers.Store.WriteQuietly(key, "old");
            throw new TimeoutException();
        };
        await StoreLateAsync(a, b);
        peers.Store.Values.Should().ContainKey("k");

        peers.Deliver(a, b.Published.Single());

        await SpinAsync(() => peers.Store.Values.IsEmpty);
    }

    [Fact]
    public async Task Lost_events_take_nothing_back()
    {
        using var peers = Late();
        var a = peers.Add("a");
        await LoadAsync(a, "old");

        a.Subject.Invalidate(MissedEventsReason.SubscriptionGap);
        await a.Settled();

        a.Cache.StoredFills!.Undoing.Should().Be(0);
        peers.Store.Values["k"].Should().Be("old");
        a.Published.Should().BeEmpty();
    }

    [Fact]
    public async Task A_removal_heard_before_the_store_refuses_it_and_sends_nothing_more()
    {
        using var peers = new CachePeers(_clock);
        var (a, b) = (peers.Add("a"), peers.Add("b"));

        await StoreLateAsync(a, b);
        await a.Settled();

        peers.Store.Values.Should().BeEmpty();
        a.Inner.Fills.Should().Be(0);
        a.Published.Should().BeEmpty();
        a.Cache.StoredFills!.Any.Should().BeFalse();
    }

    [Fact]
    public async Task A_third_node_that_read_the_old_value_drops_it()
    {
        using var peers = Late();
        var (a, b, third) = (peers.Add("a"), peers.Add("b"), peers.Add("third"));
        await StoreLateAsync(a, b);
        peers.Deliver(third, b.Published.Single());
        (await third.Cache.GetAsync<string>(Key, Policy, Ct)).Should().Be("old");

        peers.Deliver(a, b.Published.Single());
        await SpinAsync(() => a.Published.Count == 1);
        peers.Deliver(third, a.Published.Single());

        await SpinAsync(() => !third.Local.TryGetValue("k", out _));
        (await third.Cache.GetAsync<string>(Key, Policy, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task An_undo_makes_no_other_node_undo()
    {
        using var peers = Late();
        var (a, b, second) = (peers.Add("a"), peers.Add("b"), peers.Add("second"));
        await StoreLateAsync(a, b);
        peers.Deliver(second, b.Published.Single());
        peers.Deliver(a, b.Published.Single());
        await SpinAsync(() => a.Published.Count == 1);
        await LoadAsync(second, "new");

        peers.Deliver(second, a.Published.Single());
        peers.Deliver(b, a.Published.Single());
        await second.Settled();

        peers.Store.Values["k"].Should().Be("new");
        second.Cache.StoredFills!.Undoing.Should().Be(0);
        second.Published.Should().BeEmpty();
        b.Published.Should().ContainSingle();
    }

    [Fact]
    public async Task A_peers_write_alone_leaves_the_fill()
    {
        using var peers = Late();
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await LoadAsync(a, "old");
        await b.Cache.SetAsync<string>(Key, "new", Policy, Ct);
        await b.Cache.SetManyAsync<string>([new("k", "new"), new("m", "new")], Policy, Ct);

        foreach (var written in b.Published)
        {
            peers.Deliver(a, written);
        }

        a.Cache.StoredFills!.Undoing.Should().Be(0);
        a.Cache.StoredFills.Count.Should().Be(1);
        peers.Store.Values["k"].Should().Be("new");
    }

    [Fact]
    public async Task One_event_for_a_topic_takes_back_every_fill_when_it_tells_of_removals_and_none_when_it_tells_of_writes()
    {
        using var peers = Late();
        var (a, b) = (peers.Add("a"), peers.Add("b", new InMemoryRedisCacheOptions { BatchTopicInvalidationThreshold = 1 }));
        await LoadAsync(a, "old");
        await a.Cache.GetOrAddAsync<string>("m", _ => Task.FromResult<string?>("old"), Policy, Ct);

        await b.Cache.SetManyAsync<string>([new("x", "new"), new("y", "new")], Policy, Ct);
        b.Published.Single().Type.Should().Be(KnownEventTypes.TopicInvalidated);
        peers.Deliver(a, b.Published.Single());
        a.Cache.StoredFills!.Count.Should().Be(2);

        await b.Cache.RemoveManyAsync<string>([new("x"), new("y")], Ct);
        b.Published[^1].Type.Should().Be(KnownEventTypes.TopicInvalidated);
        peers.Deliver(a, b.Published[^1]);

        await SpinAsync(() => a.Published.Count == 2);
        peers.Store.Values.Should().BeEmpty();
    }

    [Fact]
    public async Task One_event_for_a_batch_of_hashes_tells_of_the_removals_that_were_sent()
    {
        var options = new InMemoryRedisCacheOptions { BatchTopicInvalidationThreshold = 1, CacheNullValues = true };
        using var peers = new PeerCluster(_clock) { AutoDeliver = false };
        var (a, b, plain) = (peers.Add("a"), peers.Add("b", options: options), peers.Add("plain", options: new InMemoryRedisCacheOptions { BatchTopicInvalidationThreshold = 1 }));
        await a.Cache.GetOrAddAsync<string>("k", _ => Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?> { ["f"] = "old" }), Policy, Ct);
        var empty = new Dictionary<string, string?>();
        var full = new Dictionary<string, string?> { ["f"] = "new" };

        await b.Cache.SetManyAsync<string>([new("x", empty), new("y", empty)], default, Policy, Ct);
        await plain.Cache.SetManyAsync<string>([new("x", empty), new("x", full), new("y", full)], default, Policy, Ct);
        PeerChanges.Of(b.Published.Single()).Should().Be(PeerChangeKinds.Write, "an empty hash was stored");
        PeerChanges.Of(plain.Published.Single()).Should().Be(PeerChangeKinds.Write, "the last value of a key counts");
        peers.Deliver(a, b.Published.Single());
        peers.Deliver(a, plain.Published.Single());
        a.Cache.StoredFills!.Count.Should().Be(1);

        await plain.Cache.SetManyAsync<string>([new("x", full), new("x", empty), new("y", full)], default, Policy, Ct);
        PeerChanges.Of(plain.Published[^1]).Should().Be(PeerChangeKinds.Removal);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task One_event_for_a_batch_tells_of_the_removals_that_were_sent(bool removes)
    {
        using var peers = Late();
        var node = peers.Add("a", new InMemoryRedisCacheOptions { BatchTopicInvalidationThreshold = 1 });

        await node.Cache.SetManyAsync<string>([new("x", removes ? "new" : null), new("x", removes ? null : "new"), new("y", "new")], Policy, Ct);

        PeerChanges.Of(node.Published.Single()).Should().Be(removes ? PeerChangeKinds.Removal : PeerChangeKinds.Write);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_clear_of_another_topic_while_the_store_is_on_its_way_leaves_it(bool hash)
    {
        using var peers = Late();
        using var hashes = new PeerCluster(_clock) { AutoDeliver = false };
        var (landing, sent) = (Gate(), false);
        Task? Sending(bool removal)
        {
            Volatile.Write(ref sent, true);
            return removal ? null : landing.Task;
        }

        MultilayerCacheBase cache;
        Task load;
        if (hash)
        {
            var node = hashes.Add("a");
            (cache, node.Inner.Sending) = (node.Cache, Sending);
            load = node.Cache.GetOrAddAsync<string>("k", _ => Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?> { ["f"] = "new" }), Policy, Ct).AsTask();
        }
        else
        {
            var node = peers.Add("a");
            (cache, node.Inner.Sending) = (node.Cache, Sending);
            load = LoadAsync(node, "new");
        }

        await SpinAsync(() => Volatile.Read(ref sent));
        CachePeers.BackgroundOf(cache).HeardAll();
        CachePeers.BackgroundOf(cache).HeardChange(new TopicKey("another"), PeerChangeKinds.Removal);
        landing.SetResult();
        await load;

        cache.StoredFills!.Count.Should().Be(1);
        cache.StoredFills.Undoing.Should().Be(0);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_clear_by_prefix_takes_back_only_the_fills_of_its_keys(bool inFlight)
    {
        using var peers = new CachePeers(_clock) { AutoDeliver = false, Scans = true, ListableLocal = true };
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        Task<string?> Load(string key) => a.Cache.GetOrAddAsync<string>(key, _ => Task.FromResult<string?>("old"), Policy, Ct).AsTask();
        await b.Cache.ClearAsync<string>("users:", Ct);
        var clear = b.Published.Single();
        clear.Type.Should().Be(KnownEventTypes.TopicInvalidated);
        var landing = Gate();
        var sent = 0;
        a.Inner.Sending = removal =>
        {
            Interlocked.Increment(ref sent);
            return !removal && inFlight ? landing.Task : null;
        };
        Task[] loads = [Load("users:1"), Load("roles:1")];
        await SpinAsync(() => Volatile.Read(ref sent) == 2);
        if (!inFlight)
        {
            await Task.WhenAll(loads);
        }

        peers.Deliver(a, clear);
        landing.SetResult();
        await Task.WhenAll(loads);

        await SpinAsync(() => !peers.Store.Values.ContainsKey("users:1") && a.Cache.StoredFills!.Undoing == 0);
        peers.Store.Values.Should().ContainKey("roles:1");
        a.Local.TryGetValue("roles:1", out _).Should().BeFalse("the local copies of the whole topic go");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_change_by_the_node_itself_after_its_fill_ends_the_undo(bool writes)
    {
        using var peers = Late();
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await StoreLateAsync(a, b);
        if (writes)
        {
            await a.Cache.SetAsync<string>(Key, "new", Policy, Ct);
        }
        else
        {
            await a.Cache.RemoveAsync<string>(Key, Ct);
        }

        peers.Deliver(a, b.Published.Single());

        a.Cache.StoredFills!.Undoing.Should().Be(0);
        a.Published.Should().ContainSingle("only the change itself was told");
        peers.Store.Values.GetValueOrDefault("k").Should().Be(writes ? "new" : null);
    }

    [Theory]
    [InlineData("set array")]
    [InlineData("set many")]
    [InlineData("set in background")]
    [InlineData("add")]
    [InlineData("compare")]
    [InlineData("create")]
    [InlineData("remove array")]
    [InlineData("remove many")]
    public async Task A_change_that_replaces_the_stored_value_ends_the_undo(string change)
    {
        using var peers = Late();
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await StoreLateAsync(a, b);
        switch (change)
        {
            case "set array":
                await a.Cache.SetAsync<string>([new(Key, "new")], Policy, Ct);
                break;
            case "set many":
                await a.Cache.SetManyAsync<string>([new(Key, "new")], Policy, Ct);
                break;
            case "set in background":
                await a.Cache.SetAsync<string>(Key, "new", Background, Ct);
                await a.Settled();
                break;
            case "add":
                a.Local.Remove("k");
                peers.Store.RemoveQuietly("k");
                (await a.Cache.TryAddAsync<string>(Key, "new", Policy, Ct)).Should().BeTrue();
                break;
            case "create":
                a.Local.Remove("k");
                peers.Store.RemoveQuietly("k");
                (await a.Cache.AsMigrationCache().TryCreateAsync("k", "new", _clock.GetUtcNow().AddMinutes(10), Policy, Ct)).Should().Be(AddOutcome.Added);
                break;
            case "compare":
                peers.Store.WriteQuietly("k", "new");
                a.Inner.ChangeGate = Task.FromResult(new ChangeResult<string>(ChangeOutcome.Replaced, "new"));
                await a.Cache.SetIfChangedAsync<string>(Key, "new", EqualityComparer<string>.Default, TimeSpan.FromMinutes(10), Policy, Ct);
                break;
            case "remove array":
                await a.Cache.RemoveAsync<string>([Key], Ct);
                break;
            default:
                await a.Cache.RemoveManyAsync<string>([Key], Ct);
                break;
        }

        a.Cache.StoredFills!.Any.Should().BeFalse();
        peers.Deliver(a, b.Published.Single());

        a.Cache.StoredFills.Undoing.Should().Be(0);
        peers.Store.Values.GetValueOrDefault("k").Should().Be(change.StartsWith("remove", StringComparison.Ordinal) ? null : "new");
    }

    [Theory]
    [InlineData("set")]
    [InlineData("set many")]
    [InlineData("set in background")]
    [InlineData("remove")]
    [InlineData("remove many")]
    public async Task A_change_that_replaces_the_stored_hash_ends_the_undo(string change)
    {
        using var peers = new PeerCluster(_clock) { AutoDeliver = false };
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await StoreHashLateAsync(a, b);
        var fresh = new Dictionary<string, string?> { ["f"] = "new" };
        _ = change switch
        {
            "set" => await a.Cache.SetAsync<string>("k", fresh, Policy, Ct),
            "set many" => (await a.Cache.SetManyAsync<string>([new("k", fresh)], new HashCacheEntryOptions(SetOption: HashCacheSetOption.KeyReplace), Policy, Ct)).Count == 0,
            "set in background" => await a.Cache.SetAsync<string>("k", fresh, Background, Ct),
            "remove" => await a.Cache.RemoveAsync<string>("k", Ct),
            _ => (await a.Cache.RemoveManyAsync<string>(["k"], Ct)).Count == 0,
        };
        await CachePeers.BackgroundSettled(a.Cache);

        a.Cache.StoredFills!.Any.Should().BeFalse();
        peers.Deliver(a, b.Published.Single());

        a.Cache.StoredFills.Undoing.Should().Be(0);
        peers.Redis.Fields()?["f"].Should().Be("new");
    }

    [Theory]
    [InlineData("refresh")]
    [InlineData("add")]
    [InlineData("compare")]
    [InlineData("create")]
    [InlineData("create of unknown outcome")]
    [InlineData("refused")]
    public async Task A_change_that_leaves_the_stored_value_in_place_keeps_the_undo(string change)
    {
        using var peers = Late();
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await StoreLateAsync(a, b);
        a.Inner.OnRefresh = static (_, _) => Task.FromResult(true);
        switch (change)
        {
            case "refresh":
                (await a.Cache.RefreshAsync<string>(Key, _clock.GetUtcNow().AddHours(1), Policy, Ct)).Should().BeTrue();
                break;
            case "add":
                a.Local.Remove("k");
                (await a.Cache.TryAddAsync<string>(Key, "new", Policy, Ct)).Should().BeFalse();
                break;
            case "compare":
                a.Inner.ChangeGate = Task.FromResult(new ChangeResult<string>(ChangeOutcome.Unchanged, "old"));
                (await a.Cache.SetIfChangedAsync<string>(Key, "old", EqualityComparer<string>.Default, TimeSpan.FromMinutes(10), Policy, Ct)).Outcome.Should().Be(ChangeOutcome.Unchanged);
                break;
            case "create":
                (await a.Cache.AsMigrationCache().TryCreateAsync("k", "new", _clock.GetUtcNow().AddMinutes(10), Policy, Ct)).Should().Be(AddOutcome.Exists);
                break;
            case "create of unknown outcome":
                a.Inner.CreateOutcome = AddOutcome.Unknown;
                (await a.Cache.AsMigrationCache().TryCreateAsync("k", "new", _clock.GetUtcNow().AddMinutes(10), Policy, Ct)).Should().Be(AddOutcome.Unknown);
                break;
            default:
                a.Inner.WritesFail = true;
                (await a.Cache.SetAsync<string>(Key, "new", Policy, Ct)).Should().BeFalse();
                break;
        }

        peers.Store.Values["k"].Should().Be("old");

        peers.Deliver(a, b.Published.Single());

        await SpinAsync(() => peers.Store.Values.IsEmpty);
    }

    [Theory]
    [InlineData("refresh")]
    [InlineData("merge")]
    [InlineData("merge many")]
    [InlineData("fields")]
    [InlineData("metadata")]
    public async Task A_change_that_leaves_fields_of_the_stored_hash_in_place_keeps_the_undo(string change)
    {
        using var peers = new PeerCluster(_clock) { AutoDeliver = false };
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await StoreHashLateAsync(a, b);
        var merge = new HashCacheEntryOptions(null, null, null, HashCacheSetOption.HashReplace);
        var other = new Dictionary<string, string?> { ["g"] = "new" };
        var done = change switch
        {
            "refresh" => await a.Cache.RefreshAsync<string>("k", _clock.GetUtcNow().AddHours(1), Policy, Ct),
            "merge" => await a.Cache.SetAsync<string>("k", other, merge, Policy, Ct),
            "merge many" => (await a.Cache.SetManyAsync<string>([new("k", other)], merge, Policy, Ct)).Count == 0,
            "fields" => await a.Cache.RemoveFieldsAsync<string>("k", ["g"], Ct),
            _ => await a.Cache.SetMetadataAsync<string>("k", new Dictionary<string, string?> { ["m"] = "1" }, Ct),
        };
        done.Should().BeTrue();
        peers.Redis.Fields()!["f"].Should().Be("old");

        peers.Deliver(a, b.Published.Single());

        await SpinAsync(() => peers.Redis.Fields() is null);
    }

    [Fact]
    public async Task A_write_that_waited_for_the_fill_ends_the_undo()
    {
        using var peers = Late();
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await a.Cache.SetAsync<string>("other", "x", Background, Ct);
        await a.Settled();
        var landing = Gate();
        var sent = false;
        a.Inner.Sending = removal =>
        {
            Volatile.Write(ref sent, true);
            return removal ? null : landing.Task;
        };
        var load = StoreLateAsync(a, b);
        await SpinAsync(() => Volatile.Read(ref sent));
        await a.Cache.SetAsync<string>(Key, "new", Background, Ct);
        landing.SetResult();
        await load;
        await a.Settled();
        peers.Store.Values["k"].Should().Be("new");

        peers.Deliver(a, b.Published.Single());

        await SpinAsync(() => a.Cache.StoredFills is { Undoing: 0 });
        peers.Store.Values.GetValueOrDefault("k").Should().Be("new");
    }

    [Fact]
    public async Task A_cache_that_hears_nobody_or_whose_shared_tier_leaves_tombstones_remembers_nothing()
    {
        using var peers = new CachePeers(_clock);
        peers.Add("alone", shared: false).Cache.StoredFills.Should().BeNull();
        peers.Fenced = true;
        peers.Add("fenced").Cache.StoredFills.Should().BeNull();
    }

    [Theory]
    [InlineData("write", nameof(PeerChangeKinds.Write))]
    [InlineData("merge", nameof(PeerChangeKinds.Write))]
    [InlineData("merge of metadata", nameof(PeerChangeKinds.Write))]
    [InlineData("empty", nameof(PeerChangeKinds.Removal))]
    [InlineData("empty with metadata", nameof(PeerChangeKinds.Removal))]
    [InlineData("renew", nameof(PeerChangeKinds.None))]
    [InlineData("renew expiry", nameof(PeerChangeKinds.None))]
    [InlineData("delete", nameof(PeerChangeKinds.Removal))]
    [InlineData("fields", nameof(PeerChangeKinds.Removal))]
    public async Task A_change_of_a_hash_through_the_migration_surface_tells_its_cause(string change, string told)
    {
        using var peers = new PeerCluster(_clock) { AutoDeliver = false };
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await a.Cache.GetOrAddAsync<string>("k", _ => Task.FromResult<IDictionary<string, string?>>(new Dictionary<string, string?> { ["f"] = "new", ["g"] = "new" }), Policy, Ct);
        var fields = new Dictionary<string, string?> { ["f"] = "new" };
        IMigrationHashCache Migration() => b.Cache;
        _ = change switch
        {
            "write" => await Migration().WriteAsync("k", fields, new HashCacheEntryOptions(SetOption: HashCacheSetOption.KeyReplace), Policy, Ct),
            "merge" => await Migration().WriteAsync("k", fields, new HashCacheEntryOptions(SetOption: HashCacheSetOption.HashReplace), Policy, Ct),
            "merge of metadata" => await Migration().WriteAsync("k", new Dictionary<string, string?>(), new HashCacheEntryOptions(Metadata: new Dictionary<string, string?> { ["m"] = "1" }, SetOption: HashCacheSetOption.HashReplace), Policy, Ct),
            "empty with metadata" => await Migration().WriteAsync("k", new Dictionary<string, string?>(), new HashCacheEntryOptions(Metadata: new Dictionary<string, string?> { ["m"] = "1" }, SetOption: HashCacheSetOption.KeyReplace), Policy, Ct),
            "empty" => await Migration().WriteAsync("k", new Dictionary<string, string?>(), new HashCacheEntryOptions(SetOption: HashCacheSetOption.KeyReplace), Policy, Ct),
            "renew" => await Migration().RenewAsync<string>("k", new HashCacheEntryOptions(), Policy, Ct),
            "renew expiry" => await Migration().RenewExpiryAsync<string>("k", new HashCacheEntryOptions(), Policy, Ct),
            "delete" => await Migration().DeleteAsync<string>("k", Ct),
            _ => await Migration().DeleteFieldsAsync<string>("k", ["g"], Ct),
        };
        var sent = b.Published.Single();
        PeerChanges.Of(sent).ToString().Should().Be(told);

        peers.Deliver(a, sent);

        if (told == nameof(PeerChangeKinds.Removal))
        {
            await SpinAsync(() => peers.Redis.Fields() is null && a.Published.Count == 1);
            return;
        }

        a.Cache.StoredFills!.Undoing.Should().Be(0);
        peers.Redis.Fields()!["f"].Should().Be("new");
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_write_that_the_undo_removes_leaves_no_local_copy(bool hash, bool answeredLater)
    {
        var (landing, answered) = (Gate(), Gate());
        if (!answeredLater)
        {
            answered.SetResult();
        }

        if (hash)
        {
            using var hashes = new PeerCluster(_clock) { AutoDeliver = false };
            var (c, d) = (hashes.Add("a"), hashes.Add("b"));
            await StoreHashLateAsync(c, d);
            c.Inner.Sending = removes => removes ? landing.Task : null;
            hashes.Deliver(c, d.Published.Single());
            await SpinAsync(() => c.Cache.StoredFills is { Waiting: 0, Undoing: 1 });
            c.Inner.AfterWrite = _ => answered.Task;
            var stored = c.Cache.SetAsync<string>("k", new Dictionary<string, string?> { ["f"] = "new" }, Policy, Ct).AsTask();
            await SpinAsync(() => answeredLater ? hashes.Redis.Fields()?["f"] == "new" : stored.IsCompleted);
            c.Local.TryGetValue("k", out _).Should().BeFalse("the removal in flight may land after the write");

            landing.SetResult();
            await SpinAsync(() => c.Cache.StoredFills!.Undoing == 0);
            answered.TrySetResult();
            (await stored).Should().BeTrue();

            hashes.Redis.Fields().Should().BeNull();
            c.Local.TryGetValue("k", out _).Should().BeFalse();
            return;
        }

        using var peers = Late();
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await StoreLateAsync(a, b);
        a.Inner.RemoveHold = landing.Task;
        peers.Deliver(a, b.Published.Single());
        await SpinAsync(() => a.Cache.StoredFills is { Waiting: 0, Undoing: 1 });
        a.Inner.AfterWrite = answered.Task;
        var written = a.Cache.SetAsync<string>(Key, "new", Policy, Ct).AsTask();
        await SpinAsync(() => answeredLater ? peers.Store.Values.TryGetValue("k", out var held) && Equals(held, "new") : written.IsCompleted);
        a.Local.TryGetValue("k", out _).Should().BeFalse("the removal in flight may land after the write");

        landing.SetResult();
        await SpinAsync(() => a.Cache.StoredFills!.Undoing == 0);
        answered.TrySetResult();
        (await written).Should().BeTrue();

        peers.Store.Values.Should().BeEmpty();
        a.Local.TryGetValue("k", out _).Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_generated_value_that_is_announced_is_told_as_a_fill(bool anchored)
    {
        using var peers = new CachePeers(_clock) { AutoDeliver = false, StaleCopies = true };
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        a.Inner.TakesAnchor = b.Inner.TakesAnchor = anchored;
        await a.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("mine"), Policy, Ct);
        peers.Store.RemoveQuietly("k");
        peers.Store.Stale["k"] = ("older", _clock.GetUtcNow().AddSeconds(-1), _clock.GetUtcNow().AddMinutes(5));

        await b.Cache.GetOrAddAsync<string>(Key, _ => Task.FromResult<string?>("theirs"), FailSafe, Ct);

        var set = b.Published.Should().ContainSingle().Subject;
        set.Type.Should().Be(KnownEventTypes.CacheSet);
        PeerChanges.Of(set).Should().Be(PeerChangeKinds.None);

        // A peer's fill and its undo leave the fill of this node, which either of the two would have found.
        peers.Deliver(a, set);
        await a.Settled();
        a.Cache.StoredFills!.Hear("k", PeerChangeKinds.Undo);
        a.Cache.StoredFills.Undoing.Should().Be(0);
        a.Cache.StoredFills.Count.Should().Be(1);
    }

    [Fact]
    public async Task A_slow_undo_does_not_hold_back_the_next_event()
    {
        using var peers = Late();
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await StoreLateAsync(a, b);
        await a.Cache.GetOrAddAsync<string>("m", _ => Task.FromResult<string?>("old"), Policy, Ct);
        await b.Cache.RemoveAsync<string>("m", Ct);
        var landing = Gate();
        a.Inner.RemoveHold = landing.Task;

        peers.Deliver(a, b.Published[0]);
        peers.Deliver(a, b.Published[1]);

        await SpinAsync(() => !a.Local.TryGetValue("m", out _));
        a.Published.Should().BeEmpty("no undo has ended");
        landing.SetResult();
        await SpinAsync(() => a.Published.Count == 2);
    }

    [Fact]
    public async Task A_load_begun_while_an_undo_runs_does_not_store()
    {
        using var peers = Late();
        var (a, b) = (peers.Add("a"), peers.Add("b"));
        await StoreLateAsync(a, b);
        var (landing, made) = (Gate(), Gate());
        a.Inner.RemoveHold = landing.Task;
        peers.Deliver(a, b.Published.Single());
        await SpinAsync(() => a.Cache.StoredFills is { Waiting: 0, Undoing: 1 });
        peers.Store.RemoveQuietly("k");
        await SpinAsync(() => !a.Local.TryGetValue("k", out _));
        var reads = a.Inner.SingleReads;
        var load = LoadAsync(a, "middle", made.Task);
        await SpinAsync(() => a.Inner.SingleReads > reads);

        // The write that the undo is about to take is newer than what the load has read.
        peers.Store.WriteQuietly("k", "new");
        landing.SetResult();
        await SpinAsync(() => a.Published.Count == 1);
        made.SetResult();
        await load;
        await a.Settled();

        peers.Store.Values.Should().BeEmpty();
    }

    [Fact]
    public async Task A_dispose_ends_the_undos_that_wait()
    {
        var telemetry = new RecordingTelemetryProvider();
        using var peers = Late();
        var (a, b) = (peers.Add("a", telemetry: telemetry), peers.Add("b"));
        await StoreLateAsync(a, b);
        var landing = Gate();
        a.Inner.Sending = removal => removal ? landing.Task : null;
        var stored = a.Cache.StoredFills!;
        peers.Deliver(a, b.Published.Single());
        await SpinAsync(() => stored is { Waiting: 0, Undoing: 1 });

        a.Cache.Dispose();
        landing.SetResult();

        await SpinAsync(() => stored.Undoing == 0);
        telemetry.Metrics.Where(metric => metric.Name == "uipath.caching.fill.undone").Should().ContainSingle();
    }

    private static Task<string?> LoadAsync(CachePeers.Node node, string value, Task? made = null) =>
        node.Cache.GetOrAddAsync<string>(
            Key,
            async _ =>
            {
                await (made ?? Task.CompletedTask);
                return value;
            },
            Policy,
            Ct).AsTask();

    /// <summary>The node loads the old value, and the peer removes the key while the generator runs.</summary>
    private static Task<string?> StoreLateAsync(CachePeers.Node node, CachePeers.Node peer) =>
        node.Cache.GetOrAddAsync<string>(
            Key,
            async token =>
            {
                await peer.Cache.RemoveAsync<string>(Key, token);
                return "old";
            },
            Policy,
            Ct).AsTask();

    private static Task<IDictionary<string, string?>> StoreHashLateAsync(PeerCluster.Node node, PeerCluster.Node peer) =>
        node.Cache.GetOrAddAsync<string>(
            "k",
            async token =>
            {
                await peer.Cache.RemoveAsync<string>("k", token);
                return new Dictionary<string, string?> { ["f"] = "old" };
            },
            Policy,
            Ct).AsTask();

    private CachePeers Late() => new(_clock) { AutoDeliver = false };

    private TaskCompletionSource Gate()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _gates.Add(gate);
        return gate;
    }

    private async Task SpinAsync(Func<bool> condition)
    {
        // The bound only turns a condition that never comes true into a failure; it is not a delay.
        using var bound = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        bound.CancelAfter(TimeSpan.FromSeconds(5));
        while (!condition())
        {
            if (bound.IsCancellationRequested)
            {
                // What a closed gate holds would keep the failed test from ending.
                _gates.ForEach(static gate => gate.TrySetResult());
                bound.Token.ThrowIfCancellationRequested();
            }

            await Task.Yield();
        }
    }
}
