using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.Support.SurfaceRules;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The router's key move operations rely on the local fill mark, the dirty flag, and an NX fill that returns the existing value.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveRouterTests(RedisFixture fixture)
{
    private const string Forward = "fwd";
    private const string Reverse = "rev";

    public static TheoryData<string, string, bool, bool> SurfaceStages
    {
        get
        {
            var rows = new TheoryData<string, string, bool, bool>();
            foreach (var noOrigin in new[] { false, true })
            {
                foreach (var state in new[] { KeyMoveStates.Off, KeyMoveStates.Preparing, KeyMoveStates.Switching, KeyMoveStates.Copying, KeyMoveStates.Copied, KeyMoveStates.Done })
                {
                    rows.Add(state, Forward, false, noOrigin);
                }

                rows.Add(KeyMoveStates.Done, Forward, true, noOrigin);
                foreach (var state in new[] { KeyMoveStates.Preparing, KeyMoveStates.Switching, KeyMoveStates.Copying, KeyMoveStates.Copied })
                {
                    rows.Add(state, Reverse, false, noOrigin);
                }
            }

            return rows;
        }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    // The promotion runs inside the router's read, whose mark was taken before it. A write that lands during the promotion evicts the tier and moves the mark,
    // so the value the read returns cannot be cached after the write's eviction. Without the mark the tier would hold the value it was handed.
    [Fact]
    public async Task A_value_read_while_a_write_raced_the_promotion_is_not_cached_locally()
    {
        var clock = NewClock();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        await using var node = NodeOf(kit, clock, new FakeBus());
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        await kit.Db.StringSetAsync(kit.L("k"), "v0");
        kit.Schedule.Hook = async (step, nth) =>
        {
            if (step == SchedulePointStep.Publish && nth == 1)
            {
                await node.Cache.SetAsync("k", new Item("v1"), CacheExpiry.After(TimeSpan.FromMinutes(5)), Ct);
            }
        };

        var read = await node.Cache.TryGetAsync("k", Ct);

        read!.Name.Should().Be("v1");
        node.IsLocal("k").Should().BeFalse();

        // The control: a read that starts after the write may cache it, so the tier is not simply closed.
        kit.Schedule.Hook = null;
        (await node.Cache.TryGetAsync("k", Ct))!.Name.Should().Be("v1");
        node.IsLocal("k").Should().BeTrue();
    }

    // An NX fill that loses to another writer discards the factory's value and returns the stored one.
    [Theory]
    [InlineData("S3", true)]
    [InlineData("S3", false)]
    [InlineData("S1", true)]
    [InlineData("S1", false)]
    [InlineData("S5", true)]
    public async Task A_fill_that_loses_returns_the_stored_value_and_changes_nothing_on_the_scripts_and_the_fallback(string state, bool scripts)
    {
        var clock = NewClock();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, scripts, clock: clock);
        await using var node = NodeOf(kit, clock, new FakeBus());
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, nPop: state == "S1" ? 0 : 1);
        var side = state == "S1" ? kit.L("k") : kit.N("k");

        var got = await node.Cache.GetOrAddAsync(
            "k",
            async _ =>
            {
                await kit.Db.StringSetAsync(side, "other");
                return new Item("generated");
            },
            default,
            Ct);

        got!.Name.Should().Be("other");
        (await kit.GetAsync(side)).Should().Be("other");
        node.IsLocal("k").Should().BeTrue();
    }

    // A cached null is a stored value: nothing writes the standard key again on the way back, so the null is the answer.
    [Theory]
    [InlineData("S3", true)]
    [InlineData("S3", false)]
    [InlineData("S4", true)]
    [InlineData("S4", false)]
    public async Task A_fill_beside_a_cached_null_of_the_standard_key_returns_the_null_on_the_way_back(string state, bool noOrigin)
    {
        var clock = NewClock();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, noOrigin: noOrigin, clock: clock, standard: new ItemCodec("null:"u8.ToArray()));
        await using var node = NodeOf(kit, clock, new FakeBus());
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: Reverse);

        var got = await node.Cache.GetOrAddAsync(
            "k",
            async _ =>
            {
                await kit.Db.StringSetAsync(kit.N("k"), "null:");
                return new Item("generated");
            },
            default,
            Ct);
        var filled = await ((ICache<Item>)node.Cache).TryFillAsync(CacheKey.Verbatim("k"), new Item("generated"), TimeSpan.FromMinutes(5), Ct);

        got.Should().BeNull();
        filled.Should().Be(new FillResult<Item>(FillOutcome.Existed, null));
        (await kit.GetAsync(kit.N("k"))).Should().Be("null:");
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData("S3")]
    [InlineData("S4")]
    [InlineData("S5")]
    public async Task A_fill_beside_a_cached_null_of_the_standard_key_fails_on_the_way_forward(string state)
    {
        var clock = NewClock();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock, standard: new ItemCodec("null:"u8.ToArray()));
        await using var node = NodeOf(kit, clock, new FakeBus());
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state);
        await kit.Db.StringSetAsync(kit.N("k"), "null:");

        var filled = await ((ICache<Item>)node.Cache).TryFillAsync(CacheKey.Verbatim("k"), new Item("generated"), TimeSpan.FromMinutes(5), Ct);

        filled.Outcome.Should().Be(FillOutcome.Failed);
        (await kit.GetAsync(kit.N("k"))).Should().Be("null:");
    }

    [Fact]
    public async Task A_fill_that_wins_stores_the_value_and_replaces_the_fence_of_a_promoter_that_captured_earlier()
    {
        var clock = NewClock();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        await using var node = NodeOf(kit, clock, new FakeBus());
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        await kit.Db.StringSetAsync(kit.Names.ForwardFence(kit.N("k")), "captured-before");

        (await node.Cache.GetOrAddAsync("k", _ => Task.FromResult<Item?>(new Item("generated")), default, Ct))!.Name.Should().Be("generated");

        (await kit.GetAsync(kit.N("k"))).Should().Be("generated");
        (await kit.FenceAsync("k")).Should().NotBe("captured-before");
    }

    // The fence refuses a promotion that raced a delete, so the value cannot be resurrected even without a tombstone.
    [Fact]
    public async Task A_promotion_that_raced_a_delete_does_not_resurrect_the_value_without_a_tombstone()
    {
        var clock = NewClock();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        await using var node = NodeOf(kit, clock, new FakeBus());
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        await kit.Db.StringSetAsync(kit.L("k"), "v0");
        kit.Schedule.Hook = async (step, nth) =>
        {
            if (step == SchedulePointStep.Publish && nth == 1)
            {
                await node.Cache.RemoveAsync("k", Ct);
            }
        };

        var read = await node.Cache.TryGetAsync("k", Ct);

        read.Should().BeNull();
        (await kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        node.IsLocal("k").Should().BeFalse();
    }

    [Fact]
    public async Task An_own_write_is_visible_at_once_the_tier_is_evicted_and_the_event_goes_out_after_the_commit()
    {
        var clock = NewClock();
        var bus = new FakeBus();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        await using var node = NodeOf(kit, clock, bus);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        (await node.Cache.TryGetAsync("k", Ct)).Should().BeNull();
        await node.Cache.SetAsync("k", new Item("v0"), default, Ct);
        (await node.Cache.TryGetAsync("k", Ct))!.Name.Should().Be("v0");
        node.IsLocal("k").Should().BeTrue();
        string? atPublish = null;
        var evictedAtPublish = true;
        bus.OnPublish = _ =>
        {
            atPublish = kit.Db.StringGet(kit.N("k"));
            evictedAtPublish = !node.IsLocal("k");
        };

        await node.Cache.SetAsync("k", new Item("v1"), default, Ct);

        atPublish.Should().Be("v1", "published={0} steps={1}", bus.Published, string.Join(',', kit.Schedule.Steps));
        evictedAtPublish.Should().BeTrue();
        (await node.Cache.TryGetAsync("k", Ct))!.Name.Should().Be("v1");
    }

    [Fact]
    public async Task A_promotion_publishes_no_event_and_the_local_copy_is_held_to_the_cap()
    {
        var clock = NewClock();
        var bus = new FakeBus();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        await using var node = NodeOf(kit, clock, bus, TimeSpan.FromSeconds(2));
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");
        await kit.Db.StringSetAsync(kit.L("k"), "v0");
        var before = bus.Published;

        (await node.Cache.TryGetAsync("k", Ct))!.Name.Should().Be("v0");

        bus.Published.Should().Be(before);
        node.IsLocal("k").Should().BeTrue();
        clock.Advance(TimeSpan.FromSeconds(3));
        node.IsLocal("k").Should().BeFalse();
    }

    [Fact]
    public async Task A_gap_clears_the_tier_and_every_hint()
    {
        var clock = NewClock();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        await using var node = NodeOf(kit, clock, new FakeBus());
        await kit.PrepareAsync("a", "b");
        await kit.SetStateAsync("S3");
        await node.Cache.SetAsync("b", new Item("held"), default, Ct);
        await node.Cache.TryGetAsync("b", Ct);
        await node.Cache.TryGetAsync("a", Ct);
        node.IsLocal("b").Should().BeTrue();
        kit.Hints().Count.Should().Be(1);

        node.Cache.ResetLocal();

        node.IsLocal("b").Should().BeFalse();
        kit.Hints().Count.Should().Be(0);
    }

    [Fact]
    public async Task The_ICache_members_follow_their_rule_in_a_key_move_state()
    {
        var clock = NewClock();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        await using var node = NodeOf(kit, clock, new FakeBus());
        ICache<Item> cache = node.Cache;
        await kit.PrepareAsync("k", "t");
        await kit.SetStateAsync("S3");
        await kit.Db.StringSetAsync(kit.L("k"), "v0", TimeSpan.FromMinutes(10));

        // A routed read promotes, a conditional create is the key move form, the remaining life comes from the same read.
        (await cache.GetAsync("k", Ct))!.Name.Should().Be("v0");
        (await kit.GetAsync(kit.N("k"))).Should().Be("v0");
        (await cache.TryAddAsync("k", new Item("x"), Ct)).Should().BeFalse();
        (await cache.TryAddAsync("t", new Item("claim"), TimeSpan.FromMinutes(5), Ct)).Should().BeTrue();
        (await kit.GetAsync(kit.N("t"))).Should().Be("claim");
        (await cache.TimeToLiveAsync("k", Ct))!.Value.Should().BeGreaterThan(TimeSpan.FromMinutes(9));
        (await cache.ContainsAsync("t", Ct)).Should().BeTrue();

        // A refresh has no checked form while the keys move: it sends nothing and answers false.
        (await cache.RefreshAsync("k", TimeSpan.FromMinutes(1), Ct)).Should().BeFalse();
        (await cache.RemoveAsync("t", Ct)).Should().BeTrue();
        (await kit.ExistsAsync(kit.N("t"))).Should().BeFalse();
    }

    [Fact]
    public async Task The_router_refuses_to_clear_a_cache_while_its_group_moves_and_clears_it_again_after()
    {
        var clock = NewClock();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        await using var node = NodeOf(kit, clock, new FakeBus());
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S3");

        var clear = async () => await node.Router.ClearAsync(node.CacheName, Ct);

        await clear.Should().ThrowAsync<NotSupportedException>();
        node.SourceBackend.Clears.Should().Be(0, "nothing is cleared on either side: the move has its own clear");

        await kit.SetStateAsync("S0");
        await node.Router.ClearAsync(node.CacheName, Ct);
        node.SourceBackend.Clears.Should().Be(1);
    }

    [Fact]
    public async Task A_closed_reverse_write_never_falls_back_to_the_source()
    {
        var clock = NewClock();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, noOrigin: true, clock: clock);
        var backend = new Dictionary<string, Item>();
        await using var node = TestNode.Create(new FakeBus(), clock, backend, "kmr" + kit.Unique, library: kit.Client);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync("S1", direction: "rev");

        var write = async () => await node.Cache.SetAsync("k", new Item("v"), default, Ct);
        var delete = async () => await node.Cache.RemoveAsync("k", Ct);

        await write.Should().ThrowAsync<CacheUnavailableException>();
        await delete.Should().ThrowAsync<CacheUnavailableException>();
        node.SourceBackend.Writes.Should().Be(0);
        node.SourceBackend.Removes.Should().Be(0);
        backend.Should().BeEmpty();
    }

    [Theory]
    [MemberData(nameof(SurfaceStages))]
    public async Task Every_ICache_member_answers_without_an_exception_in_every_stage_of_a_move(string state, string direction, bool swept, bool noOrigin)
    {
        // The kit's own clock starts at the server's time: a marked write that is late by the server's clock is refused.
        await using var kit = await KeyMoveKit.CreateAsync(fixture, noOrigin: noOrigin);
        var clock = kit.Time.Manual;
        await using var node = NodeOf(kit, clock, new FakeBus(), TimeSpan.Zero);
        await kit.PrepareAsync(SurfaceRun.Keys(CacheMemberCalls.Table.Count));
        await kit.SetStateAsync(state, nPop: state is KeyMoveStates.Copying or KeyMoveStates.Copied or KeyMoveStates.Done ? 1 : 0, swept, direction);

        var answers = await SurfaceRun.AnswersAsync(CacheMemberCalls.Table, (ICache<Item>)node.Cache, clock.GetUtcNow(), Ct);

        answers.Split(' ').Should().Equal(SurfaceAnswers(state, direction, noOrigin).Split(' '));
    }

    // The removal of a generated value goes where any removal goes, so no side of the key keeps it.
    [Theory]
    [InlineData(KeyMoveStates.Preparing, Forward)]
    [InlineData(KeyMoveStates.Copying, Forward)]
    [InlineData(KeyMoveStates.Copied, Forward)]
    [InlineData(KeyMoveStates.Done, Forward)]
    [InlineData(KeyMoveStates.Preparing, Reverse)]
    [InlineData(KeyMoveStates.Copying, Reverse)]
    [InlineData(KeyMoveStates.Copied, Reverse)]
    public async Task A_factory_value_stored_after_a_peers_removal_leaves_every_side(string state, string direction)
    {
        var clock = NewClock();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var bus = new FakeBus();
        await using var node = NodeOf(kit, clock, bus);
        await using var peer = NodeOf(kit, clock, bus);
        var late = new List<Action>();
        bus.Carry = (_, to, deliver) =>
        {
            if (to == node.Source)
            {
                late.Add(deliver);
            }
        };
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(state, direction: direction);

        // The removal has landed when the store begins, and its event has not.
        await node.Cache.GetOrAddAsync(
            "k",
            async _ =>
            {
                await peer.Cache.RemoveAsync("k", Ct);
                return new Item("old");
            },
            CacheExpiry.After(TimeSpan.FromMinutes(5)),
            Ct);
        (await peer.Cache.TryGetAsync("k", Ct))!.Name.Should().Be("old");

        late.ForEach(static deliver => deliver());
        await node.Core.DrainAsync().WaitAsync(Ct);

        (await kit.Db.KeyExistsAsync([kit.L("k"), kit.N("k")])).Should().Be(0);
        (await node.Cache.TryGetAsync("k", Ct)).Should().BeNull();
    }

    // A stage that takes no write refuses the removal too, and nothing waits for the stage to end.
    [Fact]
    public async Task A_factory_value_stays_when_the_stage_refuses_its_removal()
    {
        var clock = NewClock();
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var bus = new FakeBus();
        await using var node = NodeOf(kit, clock, bus);
        await using var peer = NodeOf(kit, clock, bus);
        await kit.PrepareAsync("k");
        await kit.SetStateAsync(KeyMoveStates.Copied, direction: Reverse);
        await node.Cache.GetOrAddAsync("k", _ => Task.FromResult<Item?>(new Item("old")), CacheExpiry.After(TimeSpan.FromMinutes(5)), Ct);
        await kit.SetStateAsync(KeyMoveStates.Switching, direction: Reverse);
        using var metrics = new MeterCollector(node.CacheName);

        node.Cache.StoredFills!.Hear("k", PeerChangeKinds.Removal);
        await node.Core.DrainAsync().WaitAsync(Ct);

        metrics.Count(RouterTelemetry.RouterFillUndone, "result", RecentFills.Refused).Should().Be(1);
        (await kit.Db.KeyExistsAsync([kit.L("k"), kit.N("k")])).Should().BePositive();
    }

    private static ManualTimeProvider NewClock() => new(new DateTimeOffset(2026, 11, 18, 12, 0, 0, TimeSpan.Zero));

    private static TestNode NodeOf(KeyMoveKit kit, ManualTimeProvider clock, FakeBus bus, TimeSpan? localCap = null) =>
        TestNode.Create(bus, clock, [], "kmr" + kit.Unique, library: kit.Client, localCap: localCap ?? TimeSpan.FromMinutes(1));

    // What every member answers on a key nothing holds. Off is answered by the plain client, a stub here that takes every write.
    // Writes are closed in the switch and in the returning of a cache with no origin, and in a reverse switch of any cache.
    private static string SurfaceAnswers(string state, string direction, bool noOrigin)
    {
        var off = state == KeyMoveStates.Off;
        var closed = state == KeyMoveStates.Switching ? direction == Reverse || noOrigin : direction == Reverse && noOrigin && state == KeyMoveStates.Preparing;
        var write = SurfaceResults.Of(!closed);
        return string.Join(
            ' ',
            "ContainsAsync=false",
            "ExpireTimeAsync=miss",
            "GetAsync=miss",
            "GetOrAddAsync=made",
            "GetOrAddWithExpirationAsync=made",
            "Name=name",
            $"RefreshAsync={SurfaceResults.Of(off)}",
            $"RemoveAsync={write}",
            $"SetAsync={write}",
            $"SetIfChangedAsync={(off ? nameof(ChangeOutcome.Replaced) : SurfaceResults.Failed)}",
            "TimeToLiveAsync=miss",
            $"TryAddAsync={write}",
            $"TryFillAsync={(closed ? SurfaceResults.Failed : nameof(FillOutcome.Added))}");
    }
}
