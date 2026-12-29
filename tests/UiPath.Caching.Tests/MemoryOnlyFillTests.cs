using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

/// <summary>A cache with no distributed tier: a value whose key changed while its generator ran goes to its callers and is not kept.</summary>
public sealed class MemoryOnlyFillTests : IDisposable
{
    private const string Succeeded = "uipath.caching.rehydrate.succeeded";
    private const string RemoveKey = "remove";
    private const string RemoveManyKeys = "remove many";
    private const string ClearKeys = "clear";
    private const string PeerRemoves = "peer remove";
    private const string PeerSets = "peer set";
    private const string PeerClears = "peer clear";
    private const string EventsLost = "events lost";
    private const string RefreshPast = "refresh past";
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Lifetime = TimeSpan.FromHours(1);
    private static readonly CacheKey Key = "a";
    private static readonly CachePolicy FailSafe = new() { FailSafeEnabled = true };
    private static readonly CachePolicy Rehydrating = new()
    {
        DistributedExpiration = Lifetime,
        RehydrateEnabled = true,
        Rehydrate = new RehydrateOptions { Threshold = 0.5 },
    };

    private readonly ManualTimeProvider _clock = new();
    private readonly MemoryOnlyNodes _nodes;
    private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public MemoryOnlyFillTests() => _nodes = new MemoryOnlyNodes(_clock);

    public static TheoryData<string> Shapes =>
    [
        "key", "key ttl", "span", "state key", "state span", "generated key", "generated span", "generated state key", "memory only",
        "result key", "result span", "result state span", "context", "background write", "fail-safe", "own run",
    ];

    public static TheoryData<string> LocalChanges => [RemoveKey, RemoveManyKeys, ClearKeys, RefreshPast];

    public static TheoryData<string> PeerChangesOfTheKey => [PeerRemoves, PeerSets, PeerClears, EventsLost];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public void Dispose()
    {
        _release.TrySetResult();
        _nodes.Dispose();
    }

    [Theory]
    [MemberData(nameof(Shapes))]
    public async Task A_value_whose_key_was_removed_while_its_generator_ran_is_returned_and_not_kept(string shape)
    {
        var cache = _nodes.Add("a").Cache;
        var slow = Call(shape, cache, GenerateAsync).AsTask();

        await cache.RemoveAsync<string>(Key, Ct);
        _release.SetResult();

        (await slow).Should().Be("generated");
        (await cache.GetAsync<string>(Key, Ct)).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(Shapes))]
    public async Task A_value_whose_key_was_set_while_its_generator_ran_leaves_the_set_value(string shape)
    {
        var cache = _nodes.Add("a").Cache;
        var slow = Call(shape, cache, GenerateAsync).AsTask();

        (await cache.SetAsync<string>(Key, "set", Ct)).Should().BeTrue();
        _release.SetResult();

        (await slow).Should().Be("generated");
        (await cache.GetAsync<string>(Key, Ct)).Should().Be("set");
    }

    [Theory]
    [MemberData(nameof(Shapes))]
    public async Task A_value_whose_key_did_not_change_is_kept(string shape)
    {
        var cache = _nodes.Add("a").Cache;
        var slow = Call(shape, cache, GenerateAsync).AsTask();

        await cache.RemoveAsync<string>("other", Ct);
        await cache.RefreshAsync<string>(Key, Lifetime, Ct);
        _release.SetResult();

        (await slow).Should().Be("generated");
        (await cache.GetAsync<string>(Key, Ct)).Should().Be("generated");
    }

    [Theory]
    [MemberData(nameof(LocalChanges))]
    public async Task A_change_by_this_node_while_the_generator_ran_keeps_the_value_out(string change)
    {
        var cache = _nodes.Add("a").Cache;
        var slow = cache.GetOrAddAsync<string>(Key, GenerateAsync, null, Ct).AsTask();

        await ChangeAsync(cache, change);
        _release.SetResult();

        (await slow).Should().Be("generated");
        (await cache.GetAsync<string>(Key, Ct)).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(PeerChangesOfTheKey))]
    public async Task A_change_by_a_peer_while_the_generator_ran_keeps_the_value_out(string change)
    {
        var (node, peer) = (_nodes.Add("a", broadcast: true), _nodes.Add("b", broadcast: true));
        var slow = node.Cache.GetOrAddAsync<string>(Key, GenerateAsync, null, Ct).AsTask();

        await PeerChangeAsync(node, peer.Cache, change);
        _release.SetResult();

        (await slow).Should().Be("generated");
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeNull();
        ((MultilayerCache)node.Cache).FillsTracked.Should().BeFalse("listening for peers does not move later writes off the fast path");
    }

    [Theory]
    [MemberData(nameof(PeerChangesOfTheKey))]
    public async Task A_change_by_a_peer_while_the_generators_ran_keeps_the_values_of_a_batch_and_a_hash_out(string change)
    {
        var (node, peer) = (_nodes.Add("a", broadcast: true), _nodes.Add("b", broadcast: true));
        var batch = node.Cache.GetOrAddAsync<string, string>([new(Key, "a")], GenerateEachAsync, null, Ct).AsTask();
        var hash = node.Hashes.GetOrAddAsync<string>(Key, GenerateHashAsync, null, Ct).AsTask();

        await PeerChangeAsync(node, peer.Cache, change);
        _release.SetResult();

        (await batch)[0].Value.Should().Be("generated a");
        (await hash).Should().ContainKey("f");
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeNull();
        (await node.Hashes.GetAsync<string>(Key, Ct)).Should().BeNullOrEmpty();
    }

    [Fact]
    public async Task A_value_with_broadcast_on_is_kept_when_no_peer_changed_its_key()
    {
        var (node, peer) = (_nodes.Add("a", broadcast: true), _nodes.Add("b", broadcast: true));
        var slow = node.Cache.GetOrAddAsync<string>(Key, GenerateAsync, null, Ct).AsTask();

        await peer.Cache.RemoveAsync<string>("other", Ct);
        _release.SetResult();
        await slow;

        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("generated");
        await peer.Cache.RemoveAsync<string>(Key, Ct);
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeNull("the kept value still hears its own removal");
    }

    [Fact]
    public async Task A_value_generated_while_the_node_still_starts_to_listen_is_not_kept()
    {
        var node = _nodes.Add("a", broadcast: true);
        var beside = Task.FromResult<string?>(null);
        node.BeforeWatch = () => beside = node.Cache.GetOrAddAsync<string>("beside", GenerateAsync, null, Ct).AsTask();

        await node.Cache.GetOrAddAsync<string>(Key, static _ => Task.FromResult<string?>("first"), null, Ct);
        _release.SetResult();

        (await beside).Should().Be("generated");
        (await node.Cache.GetAsync<string>("beside", Ct)).Should().BeNull("a peer's removal may have passed unheard");
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be("first");
    }

    [Fact]
    public async Task A_set_made_while_the_node_starts_to_listen_is_kept()
    {
        var node = _nodes.Add("a", broadcast: true);
        await node.Cache.SetIfChangedAsync<string>("other", "v", EqualityComparer<string>.Default, Lifetime, Ct);
        ((MultilayerCache)node.Cache).FillsTracked.Should().BeTrue();
        var set = Task.FromResult(false);
        node.BeforeWatch = () => set = node.Cache.SetAsync<string>("beside", "set", Ct).AsTask();

        await node.Cache.GetOrAddAsync<string>(Key, static _ => Task.FromResult<string?>("generated"), null, Ct);

        (await set).Should().BeTrue();
        (await node.Cache.GetAsync<string>("beside", Ct)).Should().Be("set", "no shared tier can give it back");
    }

    [Theory]
    [InlineData(1, null)]
    [InlineData(3, "generated")]
    public async Task A_peer_s_refresh_keeps_the_value_out_only_when_its_deadline_has_passed(int hours, string? expected)
    {
        // The peer's clock is two hours behind, as an event that arrives late is.
        var behind = new ManualTimeProvider(_clock.GetUtcNow().AddHours(-2));
        var (node, peer) = (_nodes.Add("a", broadcast: true), _nodes.Add("b", broadcast: true, ownClock: behind));
        var slow = node.Cache.GetOrAddAsync<string>(Key, GenerateAsync, null, Ct).AsTask();

        await node.Cache.SetAsync<string>("held", "generated", Ct);
        await peer.Cache.RefreshAsync<string>("held", behind.GetUtcNow().AddHours(hours), Ct);
        await peer.Cache.RefreshAsync<string>(Key, behind.GetUtcNow().AddHours(hours), Ct);
        _release.SetResult();

        (await slow).Should().Be("generated");
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().Be(expected);
        (await node.Cache.GetAsync<string>("held", Ct)).Should().Be(expected, "the event does the same to an entry");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_removal_while_the_topic_is_down_keeps_the_value_out(bool batch)
    {
        var node = _nodes.Add("a", broadcast: true);
        node.IsConnected = false;
        var slow = batch
            ? FirstOf(node.Cache.GetOrAddAsync<string, string>([new(Key, "a")], GenerateEachAsync, null, Ct))
            : node.Cache.GetOrAddAsync<string>(Key, GenerateAsync, null, Ct).AsTask();

        await node.Cache.RemoveAsync<string>(Key, Ct);
        _release.SetResult();

        (await slow).Should().StartWith("generated");
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Only_the_removed_key_of_a_batch_is_not_kept(bool argument)
    {
        var cache = _nodes.Add("a").Cache;
        KeyValuePair<CacheKey, string>[] entries = [new("a", "a"), new("b", "b"), new("c", "c")];
        var slow = argument
            ? cache.GetOrAddAsync<string, string, MemoryOnlyFillTests>(entries, this, static (tests, states, token) => tests.GenerateEachAsync(states, token), null, Ct).AsTask()
            : cache.GetOrAddAsync<string, string>(entries, GenerateEachAsync, null, Ct).AsTask();

        await cache.RemoveAsync<string>("b", Ct);
        await cache.SetAsync<string>("c", "set", Ct);
        _release.SetResult();

        (await slow).Select(static r => r.Value).Should().Equal("generated a", "generated b", "generated c");
        (await cache.GetAsync<string>("a", Ct)).Should().Be("generated a");
        (await cache.GetAsync<string>("b", Ct)).Should().BeNull();
        (await cache.GetAsync<string>("c", Ct)).Should().Be("set");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_generator_that_finishes_at_once_and_removes_its_own_key_keeps_nothing(bool batch)
    {
        var cache = _nodes.Add("a").Cache;

        async Task<string?> Generate(CancellationToken token)
        {
            await cache.RemoveAsync<string>(Key, token);
            return "generated";
        }

        var value = batch
            ? await FirstOf(cache.GetOrAddAsync<string, string>([new(Key, "a")], async (states, token) => [new(states[0], await Generate(token))], null, Ct))
            : await cache.GetOrAddAsync<string>(Key, Generate, null, Ct);

        value.Should().Be("generated");
        (await cache.GetAsync<string>(Key, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task Both_callers_of_one_load_get_the_value_that_is_not_kept()
    {
        var cache = _nodes.Add("a").Cache;
        var first = cache.GetOrAddAsync<string>(Key, GenerateAsync, null, Ct).AsTask();
        var second = cache.GetOrAddAsync<string>(Key, static _ => Task.FromResult<string?>("second"), null, Ct).AsTask();

        await cache.RemoveAsync<string>(Key, Ct);
        _release.SetResult();

        (await Task.WhenAll(first, second)).Should().Equal("generated", "generated");
        (await cache.GetAsync<string>(Key, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_null_whose_key_was_removed_while_its_generator_ran_is_not_kept()
    {
        var cache = _nodes.Add("a", configure: static o => o.CacheNullValues = true).Cache;
        async Task<string?> Generate(CancellationToken token)
        {
            await _release.Task.WaitAsync(token);
            return null;
        }

        var slow = cache.GetOrAddAsync<string>(Key, Generate, null, Ct).AsTask();

        await cache.RemoveAsync<string>(Key, Ct);
        _release.SetResult();

        (await slow).Should().BeNull();
        (await cache.GetOrAddAsync<string>(Key, static _ => Task.FromResult<string?>("again"), null, Ct)).Should().Be("again", "no null answers for the key");
    }

    [Fact]
    public async Task A_removal_after_the_store_removes_the_value_and_leaves_the_cache_on_its_fast_path()
    {
        var cache = _nodes.Add("a").Cache;
        await cache.GetOrAddAsync<string>(Key, static _ => Task.FromResult<string?>("generated"), null, Ct);
        (await cache.GetAsync<string>(Key, Ct)).Should().Be("generated");

        (await cache.RemoveAsync<string>(Key, Ct)).Should().BeTrue();

        (await cache.GetAsync<string>(Key, Ct)).Should().BeNull();
        ((MultilayerCache)cache).FillsTracked.Should().BeFalse("a miss does not move later writes off the fast path");
        ((MultilayerCache)cache).FillsWatched.Should().BeFalse("the watch ends with the generator");
    }

    [Theory]
    [InlineData("remove", null)]
    [InlineData("set", "set")]
    [InlineData("set many", "set")]
    [InlineData("scoped remove", null)]
    [InlineData("scoped set", "set")]
    [InlineData("hash remove", null)]
    [InlineData("hash set", "set")]
    public async Task A_change_that_arrives_between_the_check_and_the_store_wins(string change, string? expected)
    {
        var sizes = new HookedSizes();
        var node = _nodes.Add("a", configure: o => (o.SizeLimit, o.SizeProvider) = (100, sizes));
        var hash = change.StartsWith("hash", StringComparison.Ordinal);
        Thread? beside = null;
        sizes.Before = () =>
        {
            // The value is checked and not yet stored: the change must wait for the store, or the store would undo it.
            beside = Started(() => BesideAsync(node, change).AsTask().GetAwaiter().GetResult());
            Until(() => !beside.IsAlive || (beside.ThreadState & ThreadState.WaitSleepJoin) != 0).Should().BeTrue();
        };

        if (hash)
        {
            await node.Hashes.GetOrAddAsync<string>(Key, static _ => Task.FromResult<IDictionary<string, string?>>(HashOf("generated")), null, Ct);
        }
        else if (change.StartsWith("scoped", StringComparison.Ordinal))
        {
            await node.Cache.GetOrAddWithExpirationAsync<string>(Key, static _ => Task.FromResult(new GeneratedValue<string>("generated") { Storage = GeneratedStorage.MemoryOnly }), null, Ct);
        }
        else
        {
            await node.Cache.GetOrAddAsync<string>(Key, static _ => Task.FromResult<string?>("generated"), null, Ct);
        }

        beside!.Join(Bound).Should().BeTrue();
        var kept = hash ? (await node.Hashes.GetAsync<string>(Key, Ct))?.Values.SingleOrDefault() : await node.Cache.GetAsync<string>(Key, Ct);
        kept.Should().Be(expected);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_refresh_to_a_passed_deadline_waits_for_a_value_that_is_being_stored(bool hash)
    {
        var sizes = new HookedSizes();
        var node = _nodes.Add("a", configure: o => (o.SizeLimit, o.SizeProvider) = (100, sizes));
        var past = new CachePolicy { LocalExpiration = TimeSpan.Zero };
        Thread? beside = null;
        var held = false;
        sizes.Before = () =>
        {
            beside = Started(() =>
            {
                if (hash)
                {
                    node.Hashes.RefreshAsync<string>(Key, past, CancellationToken.None).AsTask().GetAwaiter().GetResult();
                    held = node.Hashes.GetAsync<string>(Key, CancellationToken.None).AsTask().GetAwaiter().GetResult() is { Count: > 0 };
                }
                else
                {
                    node.Cache.RefreshAsync<string>(Key, past, CancellationToken.None).AsTask().GetAwaiter().GetResult();
                    held = node.Cache.GetAsync<string>(Key, CancellationToken.None).AsTask().GetAwaiter().GetResult() is not null;
                }
            });
            Until(() => !beside.IsAlive || (beside.ThreadState & ThreadState.WaitSleepJoin) != 0).Should().BeTrue();
        };

        if (hash)
        {
            await node.Hashes.GetOrAddAsync<string>(Key, static _ => Task.FromResult<IDictionary<string, string?>>(HashOf("generated")), null, Ct);
        }
        else
        {
            await node.Cache.GetOrAddAsync<string>(Key, static _ => Task.FromResult<string?>("generated"), null, Ct);
        }

        beside!.Join(Bound).Should().BeTrue();
        held.Should().BeTrue("the value passed its check, so the refresh finds it as it finds any entry");
    }

    // Not a peer's set: an entry of the in-memory provider ignores one that comes after its store.
    [Theory]
    [InlineData(PeerRemoves)]
    [InlineData(PeerClears)]
    [InlineData(EventsLost)]
    public async Task A_change_by_a_peer_that_arrives_between_the_check_and_the_store_wins(string change)
    {
        var (node, peer) = (_nodes.Add("a", broadcast: true), _nodes.Add("b", broadcast: true));
        Thread? beside = null;
        node.BeforeEntry = () =>
        {
            // Nothing holds the key and the entry does not listen yet: the event must wait until it does.
            beside = Started(() => PeerChangeAsync(node, peer.Cache, change).AsTask().GetAwaiter().GetResult());
            Until(() => !beside.IsAlive || (beside.ThreadState & ThreadState.WaitSleepJoin) != 0).Should().BeTrue();
        };

        await node.Cache.GetOrAddAsync<string>(Key, static _ => Task.FromResult<string?>("generated"), null, Ct);

        beside!.Join(Bound).Should().BeTrue();
        (await node.Cache.GetAsync<string>(Key, Ct)).Should().BeNull();
    }

    [Theory]
    [InlineData("set")]
    [InlineData("counted set")]
    [InlineData("set if changed")]
    public async Task A_set_that_was_storing_when_the_generator_started_keeps_the_set_value(string change)
    {
        var sizes = new HookedSizes();
        var cache = _nodes.Add("a", configure: o => (o.SizeLimit, o.SizeProvider) = (100, sizes)).Cache;
        if (change == "counted set")
        {
            // Changes are counted from here on, so the set takes a turn.
            await cache.SetIfChangedAsync<string>("other", "v", EqualityComparer<string>.Default, Lifetime, Ct);
            ((MultilayerCache)cache).FillsTracked.Should().BeTrue();
        }

        var slow = Task.FromResult<string?>(null);
        sizes.Before = () => slow = cache.GetOrAddAsync<string>(Key, GenerateAsync, null, Ct).AsTask();
        if (change == "set if changed")
        {
            (await cache.SetIfChangedAsync<string>(Key, "set", EqualityComparer<string>.Default, Lifetime, Ct)).Outcome.Should().Be(ChangeOutcome.Filled);
        }
        else
        {
            (await cache.SetAsync<string>(Key, "set", Ct)).Should().BeTrue();
        }

        _release.SetResult();

        (await slow).Should().Be("generated");
        (await cache.GetAsync<string>(Key, Ct)).Should().Be("set");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_hash_whose_key_changed_while_its_generator_ran_is_returned_and_not_kept(bool backgroundWrite)
    {
        var hashes = _nodes.Add("a").Hashes;
        var policy = backgroundWrite ? new CachePolicy { BackgroundDistributedWrite = true } : null;
        var slow = hashes.GetOrAddAsync<string>(Key, GenerateHashAsync, policy, Ct).AsTask();
        var overwritten = hashes.GetOrAddAsync<string>("b", GenerateHashAsync, policy, Ct).AsTask();
        var untouched = hashes.GetOrAddAsync<string>("c", GenerateHashAsync, policy, Ct).AsTask();

        await hashes.RemoveAsync<string>(Key, Ct);
        await hashes.SetAsync<string>("b", HashOf("set"), null, Ct);
        _release.SetResult();

        (await slow)["f"].Should().Be("generated");
        (await overwritten)["f"].Should().Be("generated");
        await untouched;
        (await hashes.GetAsync<string>(Key, Ct)).Should().BeNullOrEmpty();
        (await hashes.GetAsync<string>("b", Ct))!["f"].Should().Be("set");
        (await hashes.GetAsync<string>("c", Ct))!["f"].Should().Be("generated");
    }

    [Fact]
    public async Task A_hash_refreshed_to_a_passed_deadline_while_its_generator_ran_is_not_kept()
    {
        var hashes = _nodes.Add("a").Hashes;
        var slow = hashes.GetOrAddAsync<string>(Key, GenerateHashAsync, null, Ct).AsTask();

        await hashes.RefreshAsync<string>(Key, new CachePolicy { LocalExpiration = TimeSpan.Zero }, Ct);
        _release.SetResult();
        await slow;

        (await hashes.GetAsync<string>(Key, Ct)).Should().BeNullOrEmpty();
    }

    [Theory]
    [InlineData("key", true)]
    [InlineData("key", false)]
    [InlineData("batch", true)]
    [InlineData("batch", false)]
    [InlineData("context", true)]
    [InlineData("context", false)]
    [InlineData("hash", true)]
    [InlineData("hash", false)]
    public async Task A_background_refresh_does_not_bring_back_a_key_removed_while_its_generator_ran(string shape, bool removed)
    {
        var node = _nodes.Add("a");
        await node.Cache.SetAsync<string>(Key, "old", Lifetime, Rehydrating, Ct);
        await node.Hashes.SetAsync<string>(Key, HashOf("old"), Lifetime, Rehydrating, Ct);
        _clock.Advance(Lifetime * 0.75);
        (await RehydrateAsync(shape, node)).Should().Be("old");
        await _entered.Task.WaitAsync(Bound, Ct);

        if (removed)
        {
            await node.Cache.RemoveAsync<string>(Key, Ct);
            await node.Hashes.RemoveAsync<string>(Key, Ct);
        }

        _release.SetResult();
        await node.Telemetry.Signal.UntilAsync(() => node.Telemetry.Events.Any(static e => e.Name == Succeeded), Ct);
        var kept = shape == "hash" ? (await node.Hashes.GetAsync<string>(Key, Ct))?.Values.SingleOrDefault() : await node.Cache.GetAsync<string>(Key, Ct);
        kept.Should().Be(removed ? null : shape == "batch" ? "generated a" : "generated");
    }

    private static Dictionary<string, string?> HashOf(string value) => new Dictionary<string, string?> { ["f"] = value };

    private static async Task<string?> FirstOf(ValueTask<KeyValuePair<string, string?>[]> batch) => (await batch)[0].Value;

    private static async ValueTask<string?> ValueOf(ValueTask<CacheResult<string>> result) => (await result).Value;

    private static async ValueTask ChangeAsync(ICache cache, string change)
    {
        switch (change)
        {
            case RemoveKey:
                await cache.RemoveAsync<string>(Key, Ct);
                break;
            case RemoveManyKeys:
                await cache.RemoveAsync<string>([Key, "other"], Ct);
                break;
            case ClearKeys:
                await ((IPrefixClearCache)cache).ClearAsync<string>(Key.Name, Ct);
                break;
            default:
                (await cache.RefreshAsync<string>(Key, new CachePolicy { LocalExpiration = TimeSpan.Zero }, Ct)).Should().BeFalse();
                break;
        }
    }

    private static async ValueTask PeerChangeAsync(MemoryOnlyNodes.Node node, ICache peer, string change)
    {
        switch (change)
        {
            case PeerSets:
                await peer.SetAsync<string>(Key, "peer", Ct);
                break;
            case EventsLost:
                node.Lose();
                break;
            default:
                await ChangeAsync(peer, change == PeerRemoves ? RemoveKey : ClearKeys);
                break;
        }
    }

    private static async ValueTask BesideAsync(MemoryOnlyNodes.Node node, string change)
    {
        switch (change)
        {
            case "remove" or "scoped remove":
                await node.Cache.RemoveAsync<string>(Key, CancellationToken.None);
                break;
            case "set" or "scoped set":
                await node.Cache.SetAsync<string>(Key, "set", CancellationToken.None);
                break;
            case "set many":
                await node.Cache.SetAsync<string>([new(Key, "set")], null, CancellationToken.None);
                break;
            case "hash remove":
                await node.Hashes.RemoveAsync<string>(Key, CancellationToken.None);
                break;
            default:
                await node.Hashes.SetAsync<string>(Key, HashOf("set"), null, CancellationToken.None);
                break;
        }
    }

    private static Thread Started(Action body)
    {
        var thread = new Thread(() => body()) { IsBackground = true };
        thread.Start();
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

    private async Task<string?> RehydrateAsync(string shape, MemoryOnlyNodes.Node node) => shape switch
    {
        "key" => await node.Cache.GetOrAddAsync<string>(Key, GenerateAsync, Rehydrating, Ct),
        "batch" => await FirstOf(node.Cache.GetOrAddAsync<string, string>([new(Key, "a")], GenerateEachAsync, Rehydrating, Ct)),
        "context" => await node.Cache.GetOrAddAsync<string, MemoryOnlyFillTests>(Key, this, static async (tests, context, token) => context.Modified(await tests.GenerateAsync(token)), Rehydrating, Ct),
        _ => (await node.Hashes.GetOrAddAsync<string>(Key, GenerateHashAsync, Rehydrating, Ct))["f"],
    };

    private async Task<string?> GenerateAsync(CancellationToken token)
    {
        _entered.TrySetResult();
        await _release.Task.WaitAsync(token);
        return "generated";
    }

    private async Task<IDictionary<string, string?>> GenerateHashAsync(CancellationToken token) => HashOf((await GenerateAsync(token))!);

    private async Task<KeyValuePair<string, string?>[]> GenerateEachAsync(string[] states, CancellationToken token)
    {
        var value = await GenerateAsync(token);
        return Array.ConvertAll(states, state => new KeyValuePair<string, string?>(state, $"{value} {state}"));
    }

    private ValueTask<string?> Call(string shape, ICache cache, Func<CancellationToken, Task<string?>> generate) => shape switch
    {
        "key" => cache.GetOrAddAsync<string>(Key, generate, null, Ct),
        "key ttl" => cache.GetOrAddAsync<string>(Key, generate, Lifetime, null, Ct),
        "span" => ((ISpanKeyCache)cache).GetOrAddAsync<string>("a".ToCharArray().AsSpan(), generate, null, Ct),
        "state key" => cache.GetOrAddAsync<string, Func<CancellationToken, Task<string?>>>(Key, generate, static (g, ct) => g(ct), null, Ct),
        "state span" => ((ISpanKeyCache)cache).GetOrAddAsync<string, Func<CancellationToken, Task<string?>>>("a".ToCharArray().AsSpan(), generate, static (g, ct) => g(ct), null, Ct),
        "generated key" => cache.GetOrAddWithExpirationAsync<string>(Key, async ct => new GeneratedValue<string>(await generate(ct), _clock.GetUtcNow() + Lifetime), null, Ct),
        "generated span" => ((ISpanKeyCache)cache).GetOrAddWithExpirationAsync<string>("a".ToCharArray().AsSpan(), async ct => new GeneratedValue<string>(await generate(ct), _clock.GetUtcNow() + Lifetime), null, Ct),
        "generated state key" => cache.GetOrAddWithExpirationAsync<string, Func<CancellationToken, Task<string?>>>(Key, generate, static async (g, ct) => new GeneratedValue<string>(await g(ct)), null, Ct),
        "memory only" => cache.GetOrAddWithExpirationAsync<string>(Key, async ct => new GeneratedValue<string>(await generate(ct)) { Storage = GeneratedStorage.MemoryOnly }, null, Ct),
        "result key" => ValueOf(cache.GetOrAddResultAsync<string>(Key, generate, null, Ct)),
        "result span" => ValueOf(((MultilayerCache)cache).GetOrAddResultAsync<string>("a".ToCharArray().AsSpan(), generate, null, Ct)),
        "result state span" => ValueOf(((MultilayerCache)cache).GetOrAddResultAsync<string, Func<CancellationToken, Task<string?>>>("a".ToCharArray().AsSpan(), generate, static (g, ct) => g(ct), null, Ct)),
        "context" => cache.GetOrAddAsync<string, Func<CancellationToken, Task<string?>>>(Key, generate, static async (g, context, ct) => context.Modified(await g(ct)), new CachePolicy(), Ct),
        "background write" => cache.GetOrAddAsync<string>(Key, generate, new CachePolicy { BackgroundDistributedWrite = true }, Ct),
        "fail-safe" => cache.GetOrAddAsync<string>(Key, generate, FailSafe, Ct),
        "own run" => cache.GetOrAddAsync<string>(Key, generate, new CachePolicy { Lock = new LockProfile { LocalSingleFlightEnabled = false } }, Ct),
        _ => throw new ArgumentOutOfRangeException(nameof(shape), shape, null),
    };

    /// <summary>Asked for the size of each entry as it is stored, inside the store.</summary>
    private sealed class HookedSizes : ICacheEntrySizeProvider
    {
        public Action? Before { get; set; }

        public long GetSize(ICacheEntry entry)
        {
            var before = Before;
            Before = null;
            before?.Invoke();
            return 1;
        }
    }
}
