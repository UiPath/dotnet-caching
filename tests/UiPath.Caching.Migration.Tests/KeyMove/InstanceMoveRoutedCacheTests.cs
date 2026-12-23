using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Migration.Tests.Support.SurfaceRules;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveRoutedCacheTests(TwoServerFixture fixture) : RouterTestBase
{
    private const string First = "v1";
    private const string Newer = "newer";

    // What every hash member answers on a hash nothing holds, in every stage.
    private const string HashSurfaceAnswers =
        "ContainsAsync=false ExpireTimeAsync=miss GetAsync=miss GetCacheEntryAsync=miss GetItemAsync=miss GetMetadataAsync=miss GetOrAddAsync=made Name=name RefreshAsync=false RemoveAsync=true SetAsync=true SetMetadataAsync=refused TimeToLiveAsync=miss";

    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);

    public static TheoryData<string, bool> OneCopyStages => new()
    {
        { KeyMoveStates.Off, true },
        { KeyMoveStates.Done, false },
        { InstanceMoveRig.DoneSwept, false },
    };

    // Durable, no origin, at most once, hard expiry, and whether a write is let through while the move runs.
    public static TheoryData<bool, bool, bool, bool, bool> Traits => new()
    {
        { false, false, false, false, true },
        { false, false, false, true, false },
        { false, true, false, false, false },
        { true, true, false, false, true },
        { false, false, true, false, false },
        { true, true, true, false, true },
    };

    public static TheoryData<string, bool, bool> SurfaceStages()
    {
        var rows = new TheoryData<string, bool, bool>();
        foreach (var noOrigin in new[] { false, true })
        {
            foreach (var row in InstanceMoveClientTests.Stages)
            {
                rows.Add(row.Data.Item1, row.Data.Item2, noOrigin);
            }
        }

        return rows;
    }

    [Theory]
    [MemberData(nameof(SurfaceStages))]
    public async Task Every_ICache_member_answers_without_an_exception_in_every_stage_of_a_move_between_two_servers(string stage, bool reverse, bool noOrigin)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var routed = Routed(rig, Binding(rig, noOrigin));

        var answers = await SurfaceRun.AnswersAsync(CacheMemberCalls.Table, (ICache<Item>)routed, Clock.GetUtcNow(), Ct);

        answers.Split(' ').Should().Equal(SurfaceAnswers(stage, noOrigin).Split(' '));
    }

    [Theory]
    [MemberData(nameof(InstanceMoveClientTests.Stages), MemberType = typeof(InstanceMoveClientTests))]
    public async Task Every_IHashCache_member_answers_without_an_exception_in_every_stage_of_a_move_between_two_servers(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var routed = RoutedHash(rig);

        var answers = await SurfaceRun.AnswersAsync(HashMemberCalls.Table, (IHashCache<Item>)routed, Clock.GetUtcNow(), Ct);

        answers.Split(' ').Should().Equal(HashSurfaceAnswers.Split(' '));
    }

    [Theory]
    [MemberData(nameof(InstanceMoveClientTests.Stages), MemberType = typeof(InstanceMoveClientTests))]
    public async Task A_value_set_through_the_routed_cache_is_read_back_in_every_state(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var routed = Routed(rig);

        (await routed.SetAsync("k", new Item(First), cancellationToken: Ct)).Should().Be(WriteOutcome.Committed);
        (await routed.TryGetAsync("k", Ct)).Should().Be(new Item(First));
        (await routed.RemoveAsync("k", Ct)).Should().Be(WriteOutcome.Committed);
        (await routed.TryGetAsync("k", Ct)).Should().BeNull();
    }

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task Off_and_done_leave_the_cache_where_a_plain_client_would(string stage, bool onSource)
    {
        var side = onSource ? RecordSide.Src : RecordSide.Dst;
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var routed = Routed(rig);
        var other = side == RecordSide.Src ? RecordSide.Dst : RecordSide.Src;

        (await routed.SetAsync("k", new Item(First), CacheExpiry.After(Life), Ct)).Should().Be(WriteOutcome.Committed);
        (await routed.TryCreateAsync("k", new Item("again"), cancellationToken: Ct)).Should().Be(AddOutcome.Exists);
        (await routed.TryAddAsync("a", new Item(First), CacheExpiry.After(Life), Ct)).Should().BeTrue();
        (await routed.TryAddAsync("a", new Item("again"), CacheExpiry.After(Life), Ct)).Should().BeFalse();
        (await routed.RefreshAsync("k", CacheExpiry.After(TimeSpan.FromMinutes(1)), Ct)).Should().BeTrue();

        (await rig.Raw(side).StringGetAsync(rig.Data(side, "k"))).Should().Be((RedisValue)First);
        (await rig.Raw(side).KeyTimeToLiveAsync(rig.Data(side, "k")))!.Value.Should().BeGreaterThan(Life);
        (await rig.Raw(side).KeyTimeToLiveAsync(rig.Data(side, "a")))!.Value.Should().BeGreaterThan(TimeSpan.Zero).And.BeLessThanOrEqualTo(Life);
        (await rig.Raw(other).KeyExistsAsync(rig.Data(other, "k"))).Should().BeFalse();
    }

    // The way back at copied announces on the source alone once its leader stamped it, so the destination stream its retire drains stops growing under a
    // steady write load; before the stamp it announces on both, for a node of an older build left behind at forward copied.
    [Theory]
    [InlineData(KeyMoveStates.Copying, false, false, 2, 2)]
    [InlineData(InstanceMoveRig.DoneSwept, false, false, 0, 2)]
    [InlineData(KeyMoveStates.Off, false, false, 2, 0)]
    [InlineData(KeyMoveStates.Copying, true, false, 2, 2)]
    [InlineData(KeyMoveStates.Copied, true, false, 2, 2)]
    [InlineData(KeyMoveStates.Copied, true, true, 2, 0)]
    public async Task A_set_and_a_remove_are_announced_on_the_instances_the_state_publishes_on(string stage, bool reverse, bool sourceOnly, int onSource, int onDestination)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        var state = await rig.UseAsync(stage, reverse);
        if (sourceOnly)
        {
            rig.Runtime.Current = state.With((StateFields.WayBackSourceOnly, state.Id));
        }

        var destination = new FakeBus();
        var routed = Routed(rig, destination: destination);

        (await routed.SetAsync("k", new Item(First), cancellationToken: Ct)).Should().Be(WriteOutcome.Committed);
        (await routed.RemoveAsync("k", Ct)).Should().Be(WriteOutcome.Committed);

        Bus.Events.Count(e => e.Data?.Key == "k").Should().Be(onSource);
        destination.Events.Count(e => e.Data?.Key == "k" && e.Type == UiPath.Caching.Broadcast.KnownEventTypes.CacheRemoved).Should().Be(onDestination);
    }

    [Fact]
    public async Task A_transport_with_the_source_topics_announces_on_them_in_place_of_the_library_topics()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Off);
        var source = new FakeBus();
        var routed = Routed(rig, destination: new FakeBus(), source: source);

        (await routed.RemoveAsync("k", Ct)).Should().Be(WriteOutcome.Committed);

        source.Events.Count(e => e.Data?.Key == "k").Should().Be(1);
        Bus.Events.Should().NotContain(e => e.Data != null && e.Data.Key == "k");
    }

    [Fact]
    public async Task After_a_forward_move_the_direct_topic_still_takes_each_change_on_the_source()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(InstanceMoveRig.DoneSwept);
        var destination = new FakeBus();
        var routed = Routed(rig, destination: destination, direct: true);

        (await routed.SetAsync("k", new Item(First), cancellationToken: Ct)).Should().Be(WriteOutcome.Committed);
        (await routed.RemoveAsync("k", Ct)).Should().Be(WriteOutcome.Committed);

        Bus.Events.Select((e, i) => (e.Data?.Key, Topic: Bus.Topics[i])).Where(e => e.Key == "k").Select(e => e.Topic).Should().Equal(ItemTopic.Key.Name, ItemTopic.Key.Name);
        destination.Events.Count(e => e.Data?.Key == "k").Should().Be(2);
    }

    [Fact]
    public async Task A_conditional_create_and_a_refresh_are_refused_while_the_move_runs()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Copying);
        var routed = Routed(rig);
        (await routed.SetAsync("k", new Item(First), cancellationToken: Ct)).Should().Be(WriteOutcome.Committed);

        var create = () => routed.TryAddAsync("a", new Item(First), default, Ct).AsTask();

        await create.Should().ThrowAsync<CacheUnavailableException>();
        (await routed.RefreshAsync("k", CacheExpiry.After(Life), Ct)).Should().BeFalse();
        (await rig.Raw(RecordSide.Dst).KeyExistsAsync(rig.Data(RecordSide.Dst, "a"))).Should().BeFalse();
    }

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task An_older_origin_load_does_not_replace_a_value_written_while_it_ran(string stage, bool onSource)
    {
        var side = onSource ? RecordSide.Src : RecordSide.Dst;
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var routed = Routed(rig);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<Item?>(TaskCreationOptions.RunContinuationsAsynchronously);

        var load = routed.GetOrAddAsync("k", Origin, cancellationToken: Ct).AsTask();
        await started.Task.WaitAsync(Ct);
        (await rig.Client.SetAsync("k", new Item(Newer), null, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        release.SetResult(new Item("older"));

        (await load)!.Name.Should().Be(Newer);
        (await rig.Raw(side).StringGetAsync(rig.Data(side, "k"))).Should().Be((RedisValue)Newer);

        Task<Item?> Origin(CancellationToken token)
        {
            started.SetResult();
            return release.Task;
        }
    }

    [Theory]
    [MemberData(nameof(Traits))]
    public async Task A_write_is_let_through_while_the_move_runs_by_the_traits_of_the_cache(bool durable, bool noOrigin, bool atMostOnce, bool hardExpiry, bool written)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Preparing);
        var binding = Binding(rig, noOrigin) with { Durable = durable, AtMostOnce = atMostOnce, HardExpiry = hardExpiry };
        var routed = Routed(rig, binding);

        await routed.SetAsync("k", new Item(First), cancellationToken: Ct);

        (await rig.Raw(RecordSide.Src).KeyExistsAsync(rig.Data(RecordSide.Src, "k"))).Should().Be(written);
    }

    [Fact]
    public async Task A_miss_loaded_before_the_copy_is_filled_on_the_source_and_not_over_a_newer_value()
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(KeyMoveStates.Preparing);
        var routed = Routed(rig);

        var loaded = await routed.GetOrAddAsync("k", _ => Task.FromResult<Item?>(new Item(First)), cancellationToken: Ct);
        var again = await routed.GetOrAddAsync("k", _ => Task.FromResult<Item?>(new Item("second")), cancellationToken: Ct);

        loaded.Should().Be(new Item(First));
        again.Should().Be(new Item(First));
        (await rig.Raw(RecordSide.Src).KeyExistsAsync(rig.Data(RecordSide.Src, "k"))).Should().BeTrue();
    }

    [Fact]
    public async Task A_batch_factory_over_the_origin_cap_waits_for_a_slot_while_the_source_is_down()
    {
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1, SrcDownOriginCap = 1 }, Clock, _ => Task.CompletedTask);
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { Breaker = breaker });
        await rig.UseAsync(KeyMoveStates.Preparing);
        var routed = Routed(rig);
        breaker.Failed();
        var held = new TaskCompletionSource<KeyValuePair<string, Item?>[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var overlapped = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var runs = 0;
        var cache = (ICache<Item>)routed;

        var first = Load("a");
        await entered.Task.WaitAsync(Ct);
        var timers = Clock.TimersCreated;
        var second = Load("b");

        // The second load either waits for the slot, which starts a timer, or runs its factory while the first still holds the cap.
        await Task.WhenAny(overlapped.Task, Clock.WhenTimersCreatedAsync(timers)).WaitAsync(Ct);
        held.SetResult([KeyValuePair.Create("a", (Item?)new Item("a"))]);
        (await first).Single().Value.Should().Be(new Item("a"));
        (await second).Single().Value.Should().Be(new Item("b"));
        (await overlapped.Task).Should().BeFalse("a load over the cap runs no factory until a slot is free");
        runs.Should().Be(2);

        async Task<KeyValuePair<string, Item?>[]> Load(string key) =>
            await cache.GetOrAddAsync([KeyValuePair.Create(new CacheKey(key), key)], (states, _) => Held(states), Ct);

        Task<KeyValuePair<string, Item?>[]> Held(string[] states)
        {
            if (Interlocked.Increment(ref runs) == 1)
            {
                entered.TrySetResult();
                return held.Task;
            }

            overlapped.TrySetResult(!held.Task.IsCompleted);
            return Task.FromResult<KeyValuePair<string, Item?>[]>([KeyValuePair.Create(states[0], (Item?)new Item(states[0]))]);
        }
    }

    [Fact]
    public async Task A_hash_factory_over_the_origin_cap_waits_for_a_slot_while_the_source_is_down()
    {
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1, SrcDownOriginCap = 1 }, Clock, _ => Task.CompletedTask);
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { Breaker = breaker });
        await rig.UseAsync(KeyMoveStates.Preparing);
        var cache = (IHashCache<Item>)RoutedHash(rig);
        breaker.Failed();
        var held = new TaskCompletionSource<IDictionary<string, Item?>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var overlapped = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var runs = 0;

        var first = Load("a");
        await entered.Task.WaitAsync(Ct);
        var timers = Clock.TimersCreated;
        var second = Load("b");

        // The second load either waits for the slot, which starts a timer, or runs its factory while the first still holds the cap.
        await Task.WhenAny(overlapped.Task, Clock.WhenTimersCreatedAsync(timers)).WaitAsync(Ct);
        held.SetResult(new Dictionary<string, Item?> { ["f"] = new Item("a") });
        (await first)["f"].Should().Be(new Item("a"));
        (await second)["f"].Should().Be(new Item("b"));
        (await overlapped.Task).Should().BeFalse("a load over the cap runs no factory until a slot is free");
        runs.Should().Be(2);

        async Task<IDictionary<string, Item?>> Load(string key) => await cache.GetOrAddAsync(new CacheKey(key), _ => Held(), Ct);

        Task<IDictionary<string, Item?>> Held()
        {
            if (Interlocked.Increment(ref runs) == 1)
            {
                entered.TrySetResult();
                return held.Task;
            }

            overlapped.TrySetResult(!held.Task.IsCompleted);
            return Task.FromResult<IDictionary<string, Item?>>(new Dictionary<string, Item?> { ["f"] = new Item("b") });
        }
    }

    // What every member answers on a key nothing holds. While the copy runs the conditional members have no checked form, and a cache with no origin that is not durable takes no write.
    private static string SurfaceAnswers(string stage, bool noOrigin)
    {
        var moving = stage is not (KeyMoveStates.Off or KeyMoveStates.Done or InstanceMoveRig.DoneSwept);
        var write = SurfaceResults.Of(!(moving && noOrigin));
        return string.Join(
            ' ',
            "ContainsAsync=false",
            "ExpireTimeAsync=miss",
            "GetAsync=miss",
            "GetOrAddAsync=made",
            "GetOrAddWithExpirationAsync=made",
            "Name=name",
            "RefreshAsync=false",
            $"RemoveAsync={write}",
            $"SetAsync={write}",
            $"SetIfChangedAsync={(moving ? SurfaceResults.Failed : nameof(ChangeOutcome.Filled))}",
            "TimeToLiveAsync=miss",
            $"TryAddAsync={SurfaceResults.Of(!moving)}",
            $"TryFillAsync={(moving ? SurfaceResults.Failed : nameof(FillOutcome.Added))}");
    }

    private static KeyMoveBinding<Item> Binding(InstanceMoveRig rig, bool noOrigin) =>
        new(ItemCodec.Instance, ItemCodec.Instance, key => key, key => rig.Kit.LibraryPrefix + key, noOrigin);

    private RoutedCache<Item> Routed(InstanceMoveRig rig, KeyMoveBinding<Item>? binding = null, FakeBus? destination = null, bool direct = false, FakeBus? source = null)
    {
        var registration = new RouterCacheRegistration<Item>
        {
            Name = InstanceMoveRig.Name,
            Group = rig.Kit.Group,
            Source = new FakeBackend([], Clock),
            RedisKey = key => key,
            KeyMove = binding ?? Binding(rig, noOrigin: false),
        };
        var core = new RouterCore(Clock, TestSettings.Of(_ => true, groups: rig.Kit.Group), NullLogger.Instance);
        var routed = new RoutedCache<Item>(core, registration);
        var router = Own(new Router(core, [(InstanceMoveRig.Name, typeof(Item), routed)]));
        var parts = Parts(new FakeMigrationCache()) with
        {
            InstanceMoves = _ => rig.Runtime,
            InstanceTransports = destination is null ? null : _ => new InstanceTransport(destination.For(new Uri("urn:self")), new InstanceListening(), source?.For(new Uri("urn:self"))),
            DirectTopics = direct ? new ItemTopic() : null,
        };
        core.UseLibrary(_ => Task.FromResult(parts));
        router.Start();
        router.Mode.Should().Be(RouterMode.Library);
        return routed;
    }

    private RoutedHashCache<Item> RoutedHash(InstanceMoveRig rig)
    {
        var registration = new RouterHashCacheRegistration<Item>
        {
            Name = InstanceMoveRig.Name,
            Group = rig.Kit.Group,
            Source = new FakeHashBackend([], Clock),
            RedisKey = key => key,
            KeyMove = new KeyMoveHashBinding<Item>(new ItemHashCodec(), new ItemHashCodec(systemFields: true), key => key, key => rig.Kit.LibraryPrefix + key, NoOrigin: false, MaxHashFields: 64),
        };
        var core = new RouterCore(Clock, TestSettings.Of(_ => true, groups: rig.Kit.Group), NullLogger.Instance);
        var routed = new RoutedHashCache<Item>(core, registration);
        var router = Own(new Router(core, [(InstanceMoveRig.Name, typeof(IHashCache<Item>), routed)]));
        core.UseLibrary(_ => Task.FromResult(Parts(new FakeMigrationCache()) with { HashStore = new FakeMigrationHashCache(), InstanceMoves = _ => rig.Runtime }));
        router.Start();
        router.Mode.Should().Be(RouterMode.Library);
        return routed;
    }

    private sealed class ItemTopic : UiPath.Caching.Broadcast.ITopicKeyStrategy
    {
        public static readonly UiPath.Caching.Broadcast.TopicKey Key = new("Item");

        public KeyLayout Layout => KeyLayout.Opaque;

        public UiPath.Caching.Broadcast.TopicKey GetTopicKey(Type topicType) => Key;
    }
}
