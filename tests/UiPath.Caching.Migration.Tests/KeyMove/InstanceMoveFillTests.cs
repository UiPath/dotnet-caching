using System.Collections.Concurrent;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using static UiPath.Caching.Migration.Tests.KeyMove.InstanceFillKey;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>What a routed cache does with a generated value while an instance move runs: where it goes, what the caller gets, and what stays on the node.</summary>
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveFillTests(TwoServerFixture fixture) : RouterTestBase
{
    private const string Key = "m";
    private const string Newer = "newer";
    private const string Overtaken = "overtaken";
    private const string StageChanged = "stage_changed";
    private const string NoEvidence = "no_evidence";
    private const int Cap = 60;

    public static TheoryData<string, bool, bool> TwoCopies => Stages();

    public static TheoryData<string, bool> StringStages
    {
        get
        {
            var rows = new TheoryData<string, bool>();
            foreach (var row in Stages(withHash: false))
            {
                rows.Add(row.Data.Item1, row.Data.Item2);
            }

            return rows;
        }
    }

    // The states whose reads compare two copies, for a call for one key and for one for many.
    public static TheoryData<string, bool, bool> StringForms
    {
        get
        {
            var rows = new TheoryData<string, bool, bool>();
            foreach (var row in Stages(withHash: false))
            {
                rows.Add(row.Data.Item1, row.Data.Item2, false);
                rows.Add(row.Data.Item1, row.Data.Item2, true);
            }

            return rows;
        }
    }

    public static TheoryData<string, bool, int, bool> EveryStage()
    {
        var rows = new TheoryData<string, bool, int, bool>();
        foreach (var row in InstanceMoveClientTests.Stages)
        {
            foreach (var batch in new[] { false, true })
            {
                rows.Add(row.Data.Item1, row.Data.Item2, 0, batch);
                rows.Add(row.Data.Item1, row.Data.Item2, Cap, batch);
            }
        }

        return rows;
    }

    [Theory]
    [MemberData(nameof(EveryStage))]
    public async Task Five_calls_run_the_generator_once(string stage, bool reverse, int cap, bool batch)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var node = Node(rig, cap);
        var runs = 0;

        for (var i = 0; i < 5; i++)
        {
            (await CallAsync(node, batch, () => "v" + ++runs)).Should().Be(new Item("v1"));
        }

        runs.Should().Be(1);
        (await HeldAsync(rig)).Should().Be("v1");
        node.Cache.IsSubscribed.Should().BeTrue();
    }

    [Theory]
    [MemberData(nameof(InstanceMoveClientTests.Stages), MemberType = typeof(InstanceMoveClientTests))]
    public async Task Five_calls_of_a_hash_cache_run_the_generator_once(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var cache = HashNode(rig).Cache;
        var runs = 0;

        for (var i = 0; i < 5; i++)
        {
            var made = await cache.GetOrAddAsync(new CacheKey(Key), _ => MadeHash("v" + ++runs), Ct);
            made["f"].Should().Be(new Item("v1"));
        }

        runs.Should().Be(1);
    }

    // The other node's removal is acknowledged while this node's generator runs, and no event tells this node of it.
    [Theory]
    [MemberData(nameof(StringForms))]
    public async Task A_removal_while_the_generator_ran_leaves_no_copy_of_the_older_value_anywhere(string stage, bool reverse, bool batch)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var node = Node(rig, Cap);
        using var counted = Counting(rig);

        (await CallAsync(node, batch, "older", () => new InstanceFillKey(rig, hash: false).RemoveAsync())).Should().Be(new Item("older"));

        (await HeldAsync(rig)).Should().BeNull();
        (await node.Cache.TryGetAsync(Key, Ct)).Should().BeNull("the older value is kept in no tier");
        Reasons(counted).Should().Equal(Overtaken);
        node.Source.Should().BeEmpty();
    }

    [Theory]
    [MemberData(nameof(TwoCopies))]
    public async Task A_write_while_the_generator_ran_is_what_the_call_returns(string stage, bool reverse, bool hash)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var key = new InstanceFillKey(rig, hash);
        if (hash)
        {
            var node = HashNode(rig);
            var made = await node.Cache.GetOrAddAsync(
                new CacheKey(Key),
                async _ =>
                {
                    await key.SetAsync(Newer);
                    return await MadeHash("older");
                },
                Ct);
            made["f"].Should().Be(new Item(Newer));
            node.Source.Should().BeEmpty();
        }
        else
        {
            var node = Node(rig, Cap);
            (await CallAsync(node, batch: false, "older", () => key.SetAsync(Newer))).Should().Be(new Item(Newer));
            node.Source.Should().BeEmpty();
        }

        (await key.ReadAsync()).Should().Be(Newer);
    }

    [Theory]
    [MemberData(nameof(StringStages))]
    public async Task Each_key_of_a_batch_is_held_to_its_own_read(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var (removed, written, quiet, twice) = (new InstanceFillKey(rig, hash: false, "removed"), new InstanceFillKey(rig, hash: false, "written"), new InstanceFillKey(rig, hash: false, "quiet"), new InstanceFillKey(rig, hash: false, "twice"));
        var node = Node(rig, Cap);
        using var counted = Counting(rig);

        var made = await ((ICache<Item>)node.Cache).GetOrAddAsync(
            [KeyValuePair.Create(new CacheKey("removed"), "1"), KeyValuePair.Create(new CacheKey("written"), "2"), KeyValuePair.Create(new CacheKey("quiet"), "3"), KeyValuePair.Create(new CacheKey("twice"), "4"), KeyValuePair.Create(new CacheKey("twice"), "5")],
            async (states, _) =>
            {
                await removed.RemoveAsync();
                await written.SetAsync(Newer);
                return [.. states.Select(state => KeyValuePair.Create(state, (Item?)new Item("v" + state)))];
            },
            Ct);

        made.Select(pair => pair.Value!.Name).Should().Equal("v1", Newer, "v3", "v4", "v4");
        (await removed.ReadAsync()).Should().BeNull();
        (await written.ReadAsync()).Should().Be(Newer);
        (await quiet.ReadAsync()).Should().Be("v3");
        (await twice.ReadAsync()).Should().Be("v4");
        Reasons(counted).Should().Equal(Overtaken, Overtaken);
    }

    // The fill has no other client to go to: the source client would store the value with no check, once the move is over.
    [Theory]
    [InlineData(KeyMoveStates.Copying, false, KeyMoveStates.Copied, true)]
    [InlineData(KeyMoveStates.Copied, false, InstanceMoveRig.DoneSwept, false)]
    [InlineData(KeyMoveStates.Copied, true, KeyMoveStates.Off, false)]
    [InlineData(KeyMoveStates.Preparing, false, KeyMoveStates.Copying, true)]
    public async Task A_state_that_changed_while_the_generator_ran_leaves_the_value_with_the_caller_alone(string stage, bool reverse, string next, bool newIdentity)
    {
        foreach (var (hash, batch) in new[] { (false, false), (false, true), (true, false) })
        {
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
            var state = await rig.UseAsync(stage, reverse);
            using var counted = Counting(rig);
            var after = InstanceMoveRig.At(state, next) with { Direction = state.Direction, Id = newIdentity ? "next" : state.Id };
            var runs = 0;
            IEnumerable<string> source;
            if (hash)
            {
                var node = HashNode(rig);
                (await node.Cache.GetOrAddAsync(new CacheKey(Key), _ => { Move(); return MadeHash("v"); }, Ct))["f"].Should().Be(new Item("v"));
                source = node.Source.Keys;
            }
            else
            {
                var node = Node(rig, Cap);
                (await CallAsync(node, batch, () => { Move(); return "v"; })).Should().Be(new Item("v"));
                (await CallAsync(node, batch, () => { runs++; return "w"; })).Should().Be(new Item("w"), "the first value is kept in no tier");
                runs.Should().Be(1);
                source = node.Source.Keys;
            }

            Reasons(counted).First().Should().Be(StageChanged);
            source.Should().BeEmpty();

            void Move() => rig.Runtime.Current = after;
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_value_made_after_a_read_with_no_evidence_is_kept_on_the_node_up_to_its_cap(bool batch)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Copying);
        var key = new InstanceFillKey(rig, hash: false);
        await rig.Raw(RecordSide.Dst).SetAddAsync(key.On(RecordSide.Dst).Effect.Tokens, "w/dead");
        var node = Node(rig, Cap);
        using var counted = Counting(rig);
        var runs = 0;

        for (var i = 0; i < 3; i++)
        {
            (await CallAsync(node, batch, () => "v" + ++runs)).Should().Be(new Item("v1"));
        }

        Reasons(counted).Should().Equal(NoEvidence);
        (await HeldAsync(rig)).Should().BeNull();
    }

    // What the node did itself, or heard of a peer, stops the store before any command.
    [Theory]
    [MemberData(nameof(StringForms))]
    public async Task A_removal_or_clear_the_node_knows_of_refuses_the_older_value(string stage, bool reverse, bool batch)
    {
        foreach (var (own, clear) in new[] { (true, false), (true, true), (false, false), (false, true) })
        {
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
            await rig.UseAsync(stage, reverse);
            var runtime = InstanceMoveClearRedisTests.ScanningRuntime(rig);
            var (node, peer) = (Node(rig, Cap, runtime), Node(rig, cap: 0, runtime));
            var changing = own ? node : peer;
            using var counted = Counting(rig);

            (await CallAsync(node, batch, "older", async () =>
            {
                if (clear)
                {
                    await changing.Cache.ClearAsync(Ct);
                }
                else
                {
                    await changing.Cache.RemoveAsync(Key, Ct);
                }
            })).Should().Be(new Item("older"));

            (await HeldAsync(rig)).Should().BeNull();
            (await node.Cache.TryGetAsync(Key, Ct)).Should().BeNull();
            Reasons(counted).Should().BeEmpty("the store was never sent");
            node.Cache.HeldKeys.Should().Be(0);
        }
    }

    // A clear deletes the keys it finds, so it leaves no trace of one that is absent. Its event takes the older value back.
    [Theory]
    [MemberData(nameof(StringForms))]
    public async Task A_clear_by_a_peer_while_the_generator_ran_takes_the_older_value_back_once_it_is_heard(string stage, bool reverse, bool batch)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var (node, peer) = (Node(rig, Cap), Node(rig, cap: 0, InstanceMoveClearRedisTests.ScanningRuntime(rig)));
        var late = new ConcurrentQueue<Action>();
        Bus.Carry = (_, _, deliver) => late.Enqueue(deliver);

        (await CallAsync(node, batch, "older", () => peer.Cache.ClearAsync(Ct).AsTask())).Should().Be(new Item("older"));
        (await HeldAsync(rig)).Should().Be("older", "nothing on the servers tells the fill of the clear");

        Deliver(late);
        await node.Core.DrainAsync().WaitAsync(Ct);

        (await HeldAsync(rig)).Should().BeNull();
        (await node.Cache.TryGetAsync(Key, Ct)).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(StringForms))]
    public async Task A_clear_that_is_heard_while_the_value_is_on_its_way_takes_it_back(string stage, bool reverse, bool batch)
    {
        var late = new ConcurrentQueue<Action>();
        IDatabase OnTheWay(IDatabase database) => DatabaseHooks.BeforeFirst(database, () =>
        {
            Deliver(late);
            return Task.CompletedTask;
        });
        var options = SideOf(stage, reverse) == RecordSide.Src ? new InstanceMoveRig.RigOptions { EffectsOnSrc = OnTheWay } : new InstanceMoveRig.RigOptions { EffectsOnDst = OnTheWay };
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, options);
        await rig.UseAsync(stage, reverse);
        var (node, peer) = (Node(rig, Cap), Node(rig, cap: 0, InstanceMoveClearRedisTests.ScanningRuntime(rig)));
        Bus.Carry = (_, _, deliver) => late.Enqueue(deliver);

        await CallAsync(node, batch, "older", () => peer.Cache.ClearAsync(Ct).AsTask());
        await node.Core.DrainAsync().WaitAsync(Ct);

        (await HeldAsync(rig)).Should().BeNull();
        (await node.Cache.TryGetAsync(Key, Ct)).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(InstanceMoveClientTests.Stages), MemberType = typeof(InstanceMoveClientTests))]
    public async Task A_stored_value_is_remembered_for_the_undo_in_every_state(string stage, bool reverse)
    {
        foreach (var batch in new[] { false, true })
        {
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
            await rig.UseAsync(stage, reverse);
            var node = Node(rig, cap: 0);

            await CallAsync(node, batch, "v");

            (await HeldAsync(rig)).Should().Be("v");
            node.Cache.StoredFills!.Any.Should().BeTrue();
        }
    }

    // A pending state has an identity of its own, so a read under the state it leaves cannot stand for a store under it.
    [Theory]
    [MemberData(nameof(StringForms))]
    public async Task A_state_that_went_pending_while_the_generator_ran_leaves_the_value_with_the_caller_alone(string stage, bool reverse, bool batch)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        var state = await rig.UseAsync(stage, reverse);
        var node = Node(rig, Cap);
        using var counted = Counting(rig);

        (await CallAsync(node, batch, () =>
        {
            rig.Runtime.Current = Pending(state, state);
            return "v1";
        })).Should().Be(new Item("v1"));
        rig.Runtime.Current = state;

        Reasons(counted).Should().Equal(StageChanged);
        (await HeldAsync(rig)).Should().BeNull();
        (await CallAsync(node, batch, "v2")).Should().Be(new Item("v2"), "the first value is kept in no tier");
    }

    // Once the controls hold the identity of a pending state, its reads run under the state it becomes and not under the one it leaves.
    [Theory]
    [InlineData(KeyMoveStates.Switching, KeyMoveStates.Copying, false)]
    [InlineData(KeyMoveStates.Preparing, KeyMoveStates.Copying, false)]
    [InlineData(KeyMoveStates.Copied, KeyMoveStates.Preparing, true)]
    public async Task A_call_that_read_a_pending_state_as_the_two_copies_it_becomes_stores_nothing_after_the_move(string from, string to, bool reverse)
    {
        foreach (var batch in new[] { false, true })
        {
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
            var next = await rig.UseAsync(to, reverse);
            rig.Runtime.Current = Pending(InstanceMoveRig.At(next, from) with { Ep = next.Ep - 1, Id = "older", Direction = MoverPasses.Forward }, next);
            (await rig.Runtime.CommitCheck(rig.Kit.Group).SeenAsync(rig.Runtime, rig.Kit.Group, rig.Kit.LibraryPrefix + Key)).Should().BeTrue();
            var node = Node(rig, Cap);
            using var counted = Counting(rig);

            (await CallAsync(node, batch, () =>
            {
                rig.Runtime.Current = InstanceMoveRig.At(next, InstanceMoveRig.DoneSwept) with { Direction = MoverPasses.Forward };
                return "v1";
            })).Should().Be(new Item("v1"));

            (await HeldAsync(rig)).Should().BeNull();
            Reasons(counted).Should().Equal(StageChanged);
        }
    }

    // Until the controls commit, a pending state is read as the one it leaves.
    [Theory]
    [InlineData(false, InstanceMoveRig.DoneSwept)]
    [InlineData(true, KeyMoveStates.Off)]
    public async Task A_call_that_read_a_pending_end_as_the_two_copies_it_leaves_stores_nothing_after_the_move(bool reverse, string end)
    {
        foreach (var batch in new[] { false, true })
        {
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
            var copied = await rig.UseAsync(KeyMoveStates.Copied, reverse);
            var pending = Pending(copied, InstanceMoveRig.At(copied, end));
            rig.Runtime.Current = reverse ? copied : pending;
            var node = Node(rig, Cap);
            using var counted = Counting(rig);

            (await CallAsync(node, batch, () =>
            {
                rig.Runtime.Current = pending with { Durable = true, Swept = pending.Id };
                return "v1";
            })).Should().Be(new Item("v1"));

            (await HeldAsync(rig)).Should().BeNull();
            Reasons(counted).Should().Equal(StageChanged);
        }
    }

    // Where such a cache takes no fill, its values are kept on no node either.
    [Theory]
    [MemberData(nameof(InstanceMoveClientTests.Stages), MemberType = typeof(InstanceMoveClientTests))]
    public async Task A_batch_of_a_cache_with_no_origin_ends_as_a_call_for_one_key(string stage, bool reverse)
    {
        foreach (var durable in new[] { false, true })
        {
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, new InstanceMoveRig.RigOptions { NoOrigin = true, Durable = durable });
            await rig.UseAsync(stage, reverse);
            var node = Node(rig, Cap, noOrigin: true, durable: durable);

            var ends = new List<string>();
            foreach (var batch in new[] { false, true })
            {
                using var counted = Counting(rig);
                var key = batch ? "many" : "one";
                var first = await CallAsync(node, batch, "v1", key: key);
                var second = await CallAsync(node, batch, "v2", key: key);
                var held = new InstanceFillKey(rig, hash: false, key);
                ends.Add($"{first?.Name} {second?.Name} src:{await held.HeldAsync(RecordSide.Src)} dst:{await held.HeldAsync(RecordSide.Dst)} {string.Join(',', Reasons(counted))}");
            }

            TestContext.Current.TestOutputHelper!.WriteLine($"{stage} {reverse} durable {durable}: {ends[0]}");
            ends[1].Should().Be(ends[0]);
        }
    }

    // One read for all keys and one store for each missing key. Preparing and Switching forward read each key by itself.
    [Theory]
    [MemberData(nameof(InstanceMoveClientTests.Stages), MemberType = typeof(InstanceMoveClientTests))]
    public async Task A_batch_shares_one_read_and_stores_each_missing_key(string stage, bool reverse)
    {
        var sent = 0;
        IDatabase Count(IDatabase database) => DatabaseHooks.Counting(database, () => Interlocked.Increment(ref sent));
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, new InstanceMoveRig.RigOptions { ReadsOnSrc = Count, ReadsOnDst = Count, EffectsOnSrc = Count, EffectsOnDst = Count });
        await rig.UseAsync(stage, reverse);
        var node = Node(rig, cap: 0);
        await CallAsync(node, batch: false, "v", key: "warm");

        var miss = await SentAsync(() => CallAsync(node, batch: false, "v", key: "one"));
        var hit = await SentAsync(() => CallAsync(node, batch: false, "w", key: "one"));
        var batchMisses = await SentAsync(() => ManyAsync("two", "three"));
        var batchHits = await SentAsync(() => ManyAsync("two", "three"));

        TestContext.Current.TestOutputHelper!.WriteLine($"{stage} {(reverse ? "reverse" : "forward")}: a miss {miss}, a hit {hit}, a batch of two misses {batchMisses}, of two hits {batchHits}");
        var saved = !reverse && stage is KeyMoveStates.Preparing or KeyMoveStates.Switching ? 0 : hit;
        batchMisses.Should().Be((2 * miss) - saved);
        batchHits.Should().Be((2 * hit) - saved);

        async Task<int> SentAsync(Func<Task> call)
        {
            var before = Volatile.Read(ref sent);
            await call();
            return Volatile.Read(ref sent) - before;
        }

        async Task ManyAsync(params string[] keys) => await ((ICache<Item>)node.Cache).GetOrAddAsync(
            [.. keys.Select(key => KeyValuePair.Create(new CacheKey(key), key))],
            (states, _) => Task.FromResult<KeyValuePair<string, Item?>[]>([.. states.Select(state => KeyValuePair.Create(state, (Item?)new Item("v")))]),
            Ct);
    }

    private static StateRecord Pending(StateRecord from, StateRecord next) => next with
    {
        Durable = false,
        Id = from.Id == next.Id ? "pending" : next.Id,
        Ep = from.Id == next.Id ? next.Ep + 1 : next.Ep,
        Prev = StateRecord.FormatPrev(from.State, from.Direction, from.NPop, from.Ep, from.Id),
    };

    private static void Deliver(ConcurrentQueue<Action> late)
    {
        while (late.TryDequeue(out var deliver))
        {
            deliver();
        }
    }

    private static KeyMoveMeterRecorder Counting(InstanceMoveRig rig) => new("uipath.caching.keymove.fill_not_stored", rig.Kit.Group);

    private static IEnumerable<string?> Reasons(KeyMoveMeterRecorder counted) => counted.Measured.Select(measured => measured.Tags["reason"]);

    private static Task<IDictionary<string, Item?>> MadeHash(string value) => Task.FromResult<IDictionary<string, Item?>>(new Dictionary<string, Item?> { ["f"] = new Item(value) });

    private static Task<Item?> CallAsync(RoutedNode node, bool batch, string value, Func<Task>? during = null, string key = Key) =>
        CallAsync(
            node,
            batch,
            async () =>
            {
                await (during?.Invoke() ?? Task.CompletedTask);
                return value;
            },
            key);

    private static Task<Item?> CallAsync(RoutedNode node, bool batch, Func<string> make) => CallAsync(node, batch, () => Task.FromResult(make()), Key);

    // A get-or-add of one key, alone or as a batch.
    private static async Task<Item?> CallAsync(RoutedNode node, bool batch, Func<Task<string>> make, string key)
    {
        if (!batch)
        {
            return await node.Cache.GetOrAddAsync(key, async _ => new Item(await make()), cancellationToken: Ct);
        }

        var made = await ((ICache<Item>)node.Cache).GetOrAddAsync(
            [KeyValuePair.Create(new CacheKey(key), key)],
            async (states, _) => [KeyValuePair.Create(states.Single(), (Item?)new Item(await make()))],
            Ct);
        return made.Single().Value;
    }

    // The value on either server.
    private static async Task<string?> HeldAsync(InstanceMoveRig rig)
    {
        var key = new InstanceFillKey(rig, hash: false);
        return await key.HeldAsync(RecordSide.Src) ?? await key.HeldAsync(RecordSide.Dst);
    }

    private RoutedNode Node(InstanceMoveRig rig, int cap, IInstanceMoveRuntime? runtime = null, bool noOrigin = false, bool durable = false)
    {
        var source = new Dictionary<string, Item>(StringComparer.Ordinal);
        var registration = new RouterCacheRegistration<Item>
        {
            Name = InstanceMoveRig.Name,
            Group = rig.Kit.Group,
            Source = new FakeBackend(source, Clock),
            RedisKey = key => key,
            LocalCap = TimeSpan.FromSeconds(cap),
            KeyMove = new KeyMoveBinding<Item>(ItemCodec.Instance, ItemCodec.Instance, key => key, key => rig.Kit.LibraryPrefix + key, noOrigin) { Durable = durable },
        };
        var core = new RouterCore(Clock, TestSettings.Of(_ => true, groups: rig.Kit.Group), NullLogger.Instance);
        var routed = new RoutedCache<Item>(core, registration);
        var router = Own(new Router(core, [(InstanceMoveRig.Name, typeof(Item), routed)]));
        core.UseLibrary(_ => Task.FromResult(Parts(new FakeMigrationCache()) with { InstanceMoves = _ => runtime ?? rig.Runtime }));
        router.Start();
        router.Mode.Should().Be(RouterMode.Library);
        return new RoutedNode(core, routed, source);
    }

    private RoutedHashNode HashNode(InstanceMoveRig rig)
    {
        var source = new Dictionary<string, StoredHash>(StringComparer.Ordinal);
        var registration = new RouterHashCacheRegistration<Item>
        {
            Name = InstanceMoveRig.Name,
            Group = rig.Kit.Group,
            Source = new FakeHashBackend(source, Clock),
            RedisKey = key => key,
            KeyMove = new KeyMoveHashBinding<Item>(new ItemHashCodec(), new ItemHashCodec(systemFields: true), key => key, key => rig.Kit.LibraryPrefix + key, NoOrigin: false, MaxHashFields: 64),
        };
        var core = new RouterCore(Clock, TestSettings.Of(_ => true, groups: rig.Kit.Group), NullLogger.Instance);
        var routed = new RoutedHashCache<Item>(core, registration);
        var router = Own(new Router(core, [(InstanceMoveRig.Name, typeof(IHashCache<Item>), routed)]));
        core.UseLibrary(_ => Task.FromResult(Parts(new FakeMigrationCache()) with { HashStore = new FakeMigrationHashCache(), InstanceMoves = _ => rig.Runtime }));
        router.Start();
        return new RoutedHashNode(routed, source);
    }

    // A node over the rig, and what its source client was given to store.
    private sealed record RoutedNode(RouterCore Core, RoutedCache<Item> Cache, Dictionary<string, Item> Source);

    private sealed record RoutedHashNode(IHashCache<Item> Cache, Dictionary<string, StoredHash> Source);
}
