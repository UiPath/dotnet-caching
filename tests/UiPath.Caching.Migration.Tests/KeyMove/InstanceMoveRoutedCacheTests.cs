using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Tests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveRoutedCacheTests(TwoServerFixture fixture) : RouterTestBase
{
    private const string First = "v1";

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
    public async Task A_batch_factory_takes_the_origin_cap_while_the_source_is_down()
    {
        var breaker = new InstanceSourceBreaker(new InstanceSourceBreakerOptions { SrcDownBreaker = 1, SrcDownOriginCap = 1 }, Clock, _ => Task.CompletedTask);
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { Breaker = breaker });
        await rig.UseAsync(KeyMoveStates.Preparing);
        var routed = Routed(rig);
        breaker.Failed();
        var held = new TaskCompletionSource<KeyValuePair<string, Item?>[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var runs = 0;
        var cache = (ICache<Item>)routed;

        var first = Load("a");
        await entered.Task.WaitAsync(Ct);
        var second = () => Load("b");

        await second.Should().ThrowAsync<CacheUnavailableException>();
        held.SetResult([KeyValuePair.Create("a", (Item?)new Item("a"))]);
        await first;
        runs.Should().Be(1);

        async Task Load(string key) =>
            await cache.GetOrAddAsync([KeyValuePair.Create(new CacheKey(key), key)], (states, _) => Held(states), Ct);

        Task<KeyValuePair<string, Item?>[]> Held(string[] states)
        {
            runs++;
            entered.TrySetResult();
            return runs == 1 ? held.Task : Task.FromResult<KeyValuePair<string, Item?>[]>([KeyValuePair.Create(states[0], (Item?)new Item(states[0]))]);
        }
    }

    private static KeyMoveBinding<Item> Binding(InstanceMoveRig rig, bool noOrigin) =>
        new(ItemCodec.Instance, ItemCodec.Instance, key => key, key => rig.Kit.LibraryPrefix + key, noOrigin);

    private RoutedCache<Item> Routed(InstanceMoveRig rig, KeyMoveBinding<Item>? binding = null)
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
        var parts = Parts(new FakeMigrationCache()) with { InstanceMoves = _ => rig.Runtime };
        core.UseLibrary(_ => Task.FromResult(parts));
        router.Start();
        router.Mode.Should().Be(RouterMode.Library);
        return routed;
    }
}
