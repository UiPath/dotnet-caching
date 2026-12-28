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
    private const string Batch = "batch";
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

    public static TheoryData<string, bool, int> EveryStage()
    {
        var rows = new TheoryData<string, bool, int>();
        foreach (var row in InstanceMoveClientTests.Stages)
        {
            rows.Add(row.Data.Item1, row.Data.Item2, 0);
            rows.Add(row.Data.Item1, row.Data.Item2, Cap);
        }

        return rows;
    }

    [Theory]
    [MemberData(nameof(EveryStage))]
    public async Task Five_calls_run_the_generator_once(string stage, bool reverse, int cap)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var node = Node(rig, cap);
        var runs = 0;

        for (var i = 0; i < 5; i++)
        {
            (await node.Cache.GetOrAddAsync(Key, _ => Made("v" + ++runs), cancellationToken: Ct)).Should().Be(new Item("v1"));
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
    [MemberData(nameof(StringStages))]
    public async Task A_removal_while_the_generator_ran_leaves_no_copy_of_the_older_value_anywhere(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var node = Node(rig, Cap);
        using var counted = Counting(rig);

        (await node.Cache.GetOrAddAsync(Key, During("older", () => new InstanceFillKey(rig, hash: false).RemoveAsync()), cancellationToken: Ct)).Should().Be(new Item("older"));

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
            (await node.Cache.GetOrAddAsync(Key, During("older", () => key.SetAsync(Newer)), cancellationToken: Ct)).Should().Be(new Item(Newer));
            node.Source.Should().BeEmpty();
        }

        (await key.ReadAsync()).Should().Be(Newer);
    }

    // The fill has no other client to go to: the source client would store the value with no check, once the move is over.
    [Theory]
    [InlineData(KeyMoveStates.Copying, false, KeyMoveStates.Copied, true)]
    [InlineData(KeyMoveStates.Copied, false, InstanceMoveRig.DoneSwept, false)]
    [InlineData(KeyMoveStates.Copied, true, KeyMoveStates.Off, false)]
    [InlineData(KeyMoveStates.Preparing, false, KeyMoveStates.Copying, true)]
    public async Task A_state_that_changed_while_the_generator_ran_leaves_the_value_with_the_caller_alone(string stage, bool reverse, string next, bool newIdentity)
    {
        foreach (var hash in new[] { false, true })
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
                (await node.Cache.GetOrAddAsync(Key, _ => { Move(); return Made("v"); }, cancellationToken: Ct)).Should().Be(new Item("v"));
                (await node.Cache.GetOrAddAsync(Key, _ => { runs++; return Made("w"); }, cancellationToken: Ct)).Should().Be(new Item("w"), "the first value is kept in no tier");
                runs.Should().Be(1);
                source = node.Source.Keys;
            }

            Reasons(counted).First().Should().Be(StageChanged);
            source.Should().BeEmpty();

            void Move() => rig.Runtime.Current = after;
        }
    }

    [Fact]
    public async Task A_value_made_after_a_read_with_no_evidence_is_kept_on_the_node_up_to_its_cap()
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
            (await node.Cache.GetOrAddAsync(Key, _ => Made("v" + ++runs), cancellationToken: Ct)).Should().Be(new Item("v1"));
        }

        Reasons(counted).Should().Equal(NoEvidence);
        (await HeldAsync(rig)).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(StringStages))]
    public async Task A_batch_stores_nothing_and_keeps_nothing_while_there_are_two_copies(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var node = Node(rig, Cap);
        using var counted = Counting(rig);

        (await BatchAsync(node, "v1")).Should().Be(new Item("v1"));
        (await BatchAsync(node, "v2")).Should().Be(new Item("v2"), "the first value is kept in no tier");

        Reasons(counted).Should().Equal(Batch, Batch);
        (await HeldAsync(rig)).Should().BeNull();
        node.Source.Should().BeEmpty();
    }

    // The read before the generator ran with two copies, so the read after it, in the state with one, cannot stand for it.
    [Theory]
    [InlineData(KeyMoveStates.Copied, InstanceMoveRig.DoneSwept, false)]
    [InlineData(KeyMoveStates.Preparing, KeyMoveStates.Copying, false)]
    [InlineData(KeyMoveStates.Preparing, KeyMoveStates.Preparing, true)]
    [InlineData(InstanceMoveRig.DoneSwept, InstanceMoveRig.DoneSwept, true)]
    public async Task A_batch_is_stored_only_when_both_its_reads_ran_with_one_copy(string stage, string next, bool stored)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        var state = await rig.UseAsync(stage);
        var node = Node(rig, Cap);
        using var counted = Counting(rig);

        (await BatchAsync(node, "v1", () => rig.Runtime.Current = InstanceMoveRig.At(state, next))).Should().Be(new Item("v1"));

        (await HeldAsync(rig)).Should().Be(stored ? "v1" : null);
        Reasons(counted).Should().Equal(stored ? [] : [Batch]);
        node.Source.Should().BeEmpty();
    }

    // A clear deletes the keys it finds, so it leaves no trace of one that is absent. Its event takes the older value back.
    [Theory]
    [MemberData(nameof(StringStages))]
    public async Task A_clear_by_a_peer_while_the_generator_ran_takes_the_older_value_back_once_it_is_heard(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var (node, peer) = (Node(rig, Cap), Node(rig, cap: 0, InstanceMoveClearRedisTests.ScanningRuntime(rig)));
        var late = new ConcurrentQueue<Action>();
        Bus.Carry = (_, _, deliver) => late.Enqueue(deliver);

        (await node.Cache.GetOrAddAsync(Key, During("older", () => peer.Cache.ClearAsync(Ct).AsTask()), cancellationToken: Ct)).Should().Be(new Item("older"));
        (await HeldAsync(rig)).Should().Be("older", "nothing on the servers tells the fill of the clear");

        Deliver(late);
        await node.Core.DrainAsync().WaitAsync(Ct);

        (await HeldAsync(rig)).Should().BeNull();
        (await node.Cache.TryGetAsync(Key, Ct)).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(StringStages))]
    public async Task A_clear_that_is_heard_while_the_value_is_on_its_way_takes_it_back(string stage, bool reverse)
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

        await node.Cache.GetOrAddAsync(Key, During("older", () => peer.Cache.ClearAsync(Ct).AsTask()), cancellationToken: Ct);
        await node.Core.DrainAsync().WaitAsync(Ct);

        (await HeldAsync(rig)).Should().BeNull();
        (await node.Cache.TryGetAsync(Key, Ct)).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(InstanceMoveClientTests.Stages), MemberType = typeof(InstanceMoveClientTests))]
    public async Task A_stored_value_is_remembered_for_the_undo_in_every_state(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var node = Node(rig, cap: 0);

        await node.Cache.GetOrAddAsync(Key, _ => Made("v"), cancellationToken: Ct);

        (await HeldAsync(rig)).Should().Be("v");
        node.Cache.StoredFills!.Any.Should().BeTrue();
    }

    // The mark of a batch value is taken after its generator, so no local copy of it can be held to what came before.
    [Theory]
    [MemberData(nameof(StringStages))]
    public async Task A_batch_value_whose_second_read_or_fill_got_no_answer_is_kept_in_no_tier(string stage, bool reverse)
    {
        foreach (var admitted in new[] { false, true })
        {
            var down = false;
            IDatabase Reads(IDatabase database) => DatabaseHooks.Counting(database, () =>
            {
                if (down)
                {
                    throw DatabaseHooks.Down();
                }
            });
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse, new InstanceMoveRig.RigOptions { ReadsOnSrc = Reads, ReadsOnDst = Reads });
            var state = await rig.UseAsync(stage, reverse);
            var node = Node(rig, Cap);

            (await BatchAsync(node, "v1", () =>
            {
                // The pending form of the next state is read as the one it leaves, and admits no write.
                down = admitted;
                rig.Runtime.Current = admitted ? state : Pending(state, state);
            })).Should().Be(new Item("v1"));
            down = false;
            rig.Runtime.Current = state;

            (await BatchAsync(node, "v2")).Should().Be(new Item("v2"), "the first value is kept in no tier");
            (await HeldAsync(rig)).Should().BeNull();
        }
    }

    // Once the controls hold the identity of a pending state, its reads run under the state it becomes and not under the one it leaves.
    [Theory]
    [InlineData(KeyMoveStates.Switching, KeyMoveStates.Copying, false)]
    [InlineData(KeyMoveStates.Preparing, KeyMoveStates.Copying, false)]
    [InlineData(KeyMoveStates.Copied, KeyMoveStates.Preparing, true)]
    public async Task A_batch_that_read_a_pending_state_as_the_two_copies_it_becomes_is_not_stored_after_the_move(string from, string to, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        var next = await rig.UseAsync(to, reverse);
        rig.Runtime.Current = Pending(InstanceMoveRig.At(next, from) with { Ep = next.Ep - 1, Id = "older", Direction = MoverPasses.Forward }, next);
        (await rig.Runtime.CommitCheck(rig.Kit.Group).SeenAsync(rig.Runtime, rig.Kit.Group, rig.Kit.LibraryPrefix + Key)).Should().BeTrue();
        var node = Node(rig, Cap);
        using var counted = Counting(rig);

        (await BatchAsync(node, "v1", () => rig.Runtime.Current = InstanceMoveRig.At(next, InstanceMoveRig.DoneSwept) with { Direction = MoverPasses.Forward })).Should().Be(new Item("v1"));

        (await HeldAsync(rig)).Should().BeNull();
        Reasons(counted).Should().Equal(Batch);
    }

    // Until the controls commit, a pending state is read as the one it leaves.
    [Theory]
    [InlineData(false, InstanceMoveRig.DoneSwept)]
    [InlineData(true, KeyMoveStates.Off)]
    public async Task A_batch_that_read_a_pending_end_as_the_two_copies_it_leaves_is_not_stored_after_the_move(bool reverse, string end)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        var copied = await rig.UseAsync(KeyMoveStates.Copied, reverse);
        var pending = Pending(copied, InstanceMoveRig.At(copied, end));
        rig.Runtime.Current = reverse ? copied : pending;
        var node = Node(rig, Cap);
        using var counted = Counting(rig);

        (await BatchAsync(node, "v1", () => rig.Runtime.Current = pending with { Durable = true, Swept = pending.Id })).Should().Be(new Item("v1"));

        (await HeldAsync(rig)).Should().BeNull();
        Reasons(counted).Should().Equal(Batch);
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

    private static Task<Item?> Made(string value) => Task.FromResult<Item?>(new Item(value));

    private static Task<IDictionary<string, Item?>> MadeHash(string value) => Task.FromResult<IDictionary<string, Item?>>(new Dictionary<string, Item?> { ["f"] = new Item(value) });

    private static Func<CancellationToken, Task<Item?>> During(string value, Func<Task> change) => async _ =>
    {
        await change();
        return new Item(value);
    };

    private static async Task<Item?> BatchAsync(RoutedNode node, string value, Action? during = null)
    {
        var made = await ((ICache<Item>)node.Cache).GetOrAddAsync(
            [KeyValuePair.Create(new CacheKey(Key), Key)],
            (states, _) =>
            {
                during?.Invoke();
                return Task.FromResult<KeyValuePair<string, Item?>[]>([KeyValuePair.Create(states[0], (Item?)new Item(value))]);
            },
            Ct);
        return made.Single().Value;
    }

    // The value on either server.
    private static async Task<string?> HeldAsync(InstanceMoveRig rig)
    {
        var key = new InstanceFillKey(rig, hash: false);
        return await key.HeldAsync(RecordSide.Src) ?? await key.HeldAsync(RecordSide.Dst);
    }

    private RoutedNode Node(InstanceMoveRig rig, int cap, IInstanceMoveRuntime? runtime = null)
    {
        var source = new Dictionary<string, Item>(StringComparer.Ordinal);
        var registration = new RouterCacheRegistration<Item>
        {
            Name = InstanceMoveRig.Name,
            Group = rig.Kit.Group,
            Source = new FakeBackend(source, Clock),
            RedisKey = key => key,
            LocalCap = TimeSpan.FromSeconds(cap),
            KeyMove = new KeyMoveBinding<Item>(ItemCodec.Instance, ItemCodec.Instance, key => key, key => rig.Kit.LibraryPrefix + key, false),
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
