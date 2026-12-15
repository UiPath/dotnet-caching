using System.Globalization;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class GroupRemovalTests(RedisContainerFixture fixture)
{
    private static readonly TimeSpan AdvertFresh = TimeSpan.FromMinutes(1);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task An_S0_group_that_never_moved_loses_its_state()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        await kit.InitAsync("a");

        (await Removal(kit).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.Removed);

        (await kit.Store.ReadAsync(kit.Group, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task An_S0_group_that_moved_and_came_back_loses_its_records_and_its_state()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        await Walk(kit, ("S1", "fwd", 0), ("S0", "none", 0));
        (await kit.ControlDb.KeyExistsAsync(kit.Names.Control(kit.Group, 0))).Should().BeTrue();

        (await Removal(kit).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.Removed);

        (await kit.ControlDb.KeyExistsAsync(kit.Names.Control(kit.Group, 0))).Should().BeFalse();
        (await kit.Store.ReadAsync(kit.Group, Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_done_group_whose_set_cache_still_keys_the_old_side_is_kept_until_the_cache_keys_the_new_side()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await Walk(kit, ("S1", "fwd", 0), ("S3", "fwd", 1), ("S4", "fwd", 1), ("S5", "fwd", 1));
        await kit.Scripts.FieldsAsync(kit.StateKey, state.Id, [(StateFields.Swept, state.Id)], []);
        var oldKeys = SetCache(kit.Group, k => "l:q:" + k);
        var otherGroup = SetCache("elsewhere", k => "l:q:" + k);

        (await Removal(kit, caches: [oldKeys]).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.SetCachesOnOldKeys, "a node without the group would read the old side");
        (await kit.Store.ReadAsync(kit.Group, Ct)).Should().NotBeNull();
        (await Removal(kit, caches: [otherGroup]).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.Removed, "only the group's own set caches count");
    }

    [Fact]
    public async Task A_done_group_whose_set_cache_keys_the_new_side_is_removed()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await Walk(kit, ("S1", "fwd", 0), ("S3", "fwd", 1), ("S4", "fwd", 1), ("S5", "fwd", 1));
        await kit.Scripts.FieldsAsync(kit.StateKey, state.Id, [(StateFields.Swept, state.Id)], []);

        (await Removal(kit, caches: [SetCache(kit.Group, k => "n:q:" + k)]).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.Removed);
    }

    [Fact]
    public async Task An_off_group_with_a_set_cache_on_the_old_side_is_removed()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        await kit.InitAsync("a");

        (await Removal(kit, caches: [SetCache(kit.Group, k => "l:q:" + k)]).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.Removed, "nothing moved, so the old side is where the sets are");
    }

    [Fact]
    public async Task An_S5_group_is_removed_only_after_its_sweep_completed()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await Walk(kit, ("S1", "fwd", 0), ("S3", "fwd", 1), ("S4", "fwd", 1), ("S5", "fwd", 1));

        (await Removal(kit).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.NotApplicable, "lswept is absent");
        (await kit.Store.ReadAsync(kit.Group, Ct)).Should().NotBeNull();
        await kit.Scripts.FieldsAsync(kit.StateKey, state.Id, [(StateFields.Swept, state.Id)], []);

        (await Removal(kit).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.Removed);
        (await kit.ControlDb.KeyExistsAsync(kit.Names.Control(kit.Group, 0))).Should().BeFalse();
    }

    [Theory]
    [InlineData("S1")]
    [InlineData("S3")]
    public async Task A_group_that_is_moving_is_not_removed(string stage)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        await Walk(kit, ("S1", "fwd", 0), (stage, "fwd", stage == "S3" ? 1 : 0));

        (await Removal(kit).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.NotApplicable);

        (await kit.Store.ReadAsync(kit.Group, Ct)).Should().NotBeNull();
        (await kit.ControlDb.KeyExistsAsync(kit.Names.Control(kit.Group, 0))).Should().BeTrue();
    }

    [Fact]
    public async Task An_S0_group_whose_X11_purge_is_not_finished_is_not_removed()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await Walk(kit, ("S1", "fwd", 0), ("S0", "none", 0));
        await kit.Scripts.FieldsAsync(kit.StateKey, state.Id, [(StateFields.ColdStart, "-")], []);

        (await Removal(kit).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.NotApplicable);
    }

    [Fact]
    public async Task An_S0_group_whose_destination_sweep_is_pending_is_not_removed_until_it_clears()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await Walk(kit, ("S1", "fwd", 0), ("S0", "none", 0));
        await kit.Scripts.FieldsAsync(kit.StateKey, state.Id, [(StateFields.DestinationSweepPending, state.Id)], []);

        (await Removal(kit).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.NotApplicable);

        await kit.Scripts.FieldsAsync(kit.StateKey, state.Id, [], [StateFields.DestinationSweepPending]);
        (await Removal(kit).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.Removed);
    }

    [Fact]
    public async Task A_record_of_a_newer_epoch_survives_and_keeps_the_state_so_the_command_can_be_repeated()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await Walk(kit, ("S1", "fwd", 0), ("S0", "none", 0));
        await kit.ControlDb.HashSetAsync(kit.Names.Control(kit.Group, 0), "ep", (state.Ep + 5).ToString(CultureInfo.InvariantCulture));

        (await Removal(kit).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.RecordsRemain);

        (await kit.Store.ReadAsync(kit.Group, Ct)).Should().NotBeNull();
        (await kit.ControlDb.KeyExistsAsync(kit.Names.Control(kit.Group, 0))).Should().BeTrue();
    }

    [Fact]
    public async Task A_lease_that_is_not_the_callers_stops_the_command_before_anything_is_deleted()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        await Walk(kit, ("S1", "fwd", 0), ("S0", "none", 0));
        var lead = kit.Names.Lead(kit.Group);
        await kit.Db.StringSetAsync(lead, "successor");

        (await Removal(kit).RemoveGroupAsync(kit.Group, new LeaseFence(lead, "stale"), Ct)).Should().Be(RemoveOutcome.Refused);

        (await kit.Store.ReadAsync(kit.Group, Ct)).Should().NotBeNull();
        (await kit.ControlDb.KeyExistsAsync(kit.Names.Control(kit.Group, 0))).Should().BeTrue();
        await kit.Db.KeyDeleteAsync(lead);
    }

    [Fact]
    public async Task A_group_with_a_claim_needs_the_drop_and_stops_when_the_drop_fails()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await Walk(kit, ("S1", "fwd", 0), ("S0", "none", 0));
        await kit.Scripts.FieldsAsync(kit.StateKey, state.Id, [(StateFields.Claim, "token")], []);
        var dropped = new List<string>();

        (await Removal(kit).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.ClaimHeld);
        (await Removal(kit, (g, _, _) => Task.FromResult(ClaimOutcome.Failed)).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.ClaimDropFailed);
        (await kit.Store.ReadAsync(kit.Group, Ct)).Should().NotBeNull();
        (await Removal(kit, (g, _, _) =>
        {
            dropped.Add(g);
            return Task.FromResult(ClaimOutcome.Done);
        }).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.Removed);

        dropped.Should().Equal(kit.Group);
    }

    [Fact]
    public async Task A_group_with_no_state_is_reported()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);

        (await Removal(kit).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.NoState);
    }

    [Fact]
    public async Task A_done_group_is_kept_while_a_fresh_node_may_key_its_set_cache_on_the_old_side()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await Walk(kit, ("S1", "fwd", 0), ("S3", "fwd", 1), ("S4", "fwd", 1), ("S5", "fwd", 1));
        await kit.Scripts.FieldsAsync(kit.StateKey, state.Id, [(StateFields.Swept, state.Id)], []);
        var newKeys = SetCache(kit.Group, k => "n:q:" + k);
        static NodeAdvert Node(string name, params string[] tokens) => new(name, TimeSpan.Zero, tokens);
        var moved = Node("n1", $"ca={kit.Group}:q", NodeAdvert.NewSideSets(kit.Group, ["q"]));

        (await Removal(kit, caches: [newKeys], fleet: [moved, Node("n2", $"ca={kit.Group}:q")]).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.SetCachesOnOldKeys, "n2 keys the old side");
        (await Removal(kit, caches: [newKeys], fleet: [moved, Node("n3")]).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.SetCachesOnOldKeys, "a node that lists no cache of the group may run a build that keys the old side");
        (await kit.Store.ReadAsync(kit.Group, Ct)).Should().NotBeNull();
        (await Removal(kit, caches: [newKeys], fleet: [moved, Node("n4", $"ca={kit.Group}:other")]).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.Removed, "n4 registers no such set");
    }

    [Fact]
    public async Task A_done_group_is_kept_while_no_node_advertises_or_an_advert_is_stale_and_the_alert_names_the_blockers()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await Walk(kit, ("S1", "fwd", 0), ("S3", "fwd", 1), ("S4", "fwd", 1), ("S5", "fwd", 1));
        await kit.Scripts.FieldsAsync(kit.StateKey, state.Id, [(StateFields.Swept, state.Id)], []);
        var newKeys = SetCache(kit.Group, k => "n:q:" + k);
        var alerts = new List<KeyMoveAlert>();
        static NodeAdvert Node(string name, TimeSpan age, params string[] tokens) => new(name, age, tokens);
        var moved = Node("n1", TimeSpan.Zero, $"ca={kit.Group}:q", NodeAdvert.NewSideSets(kit.Group, ["q"]));
        var stale = Node("n2", AdvertFresh + TimeSpan.FromSeconds(1), $"ca={kit.Group}:q", NodeAdvert.NewSideSets(kit.Group, ["q"]));

        (await Removal(kit, caches: [newKeys], fleet: [], alert: alerts.Add).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.SetCachesOnOldKeys);
        (await Removal(kit, caches: [newKeys], fleet: [moved, stale], alert: alerts.Add).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.SetCachesOnOldKeys);
        (await Removal(kit, caches: [newKeys], fleet: [moved, Node("n3", TimeSpan.Zero, $"ca={kit.Group}:q")], alert: alerts.Add).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.SetCachesOnOldKeys);

        alerts.Select(a => (a.Group, a.Code, a.Detail)).Should().Equal(
            (kit.Group, "remove_sets_on_old_keys", "no node advertises"),
            (kit.Group, "remove_sets_on_old_keys", "n2"),
            (kit.Group, "remove_sets_on_old_keys", "n3"));
        (await kit.Store.ReadAsync(kit.Group, Ct)).Should().NotBeNull();
    }

    [Fact]
    public void A_node_advertises_its_caches_with_no_source_and_its_new_side_sets_except_on_an_instance_group()
    {
        var instance = "instance";
        var setup = Setup("plain", [new GroupRegistration("plain", true, true, ["q", "c"]), new GroupRegistration(instance, true, true, ["r"], InstanceMove: true)], [SetCache("plain", k => "n:q:" + k), SetCache(instance, k => "n:q:" + k) with { Name = "r" }]);
        var tokens = new List<string>();

        new KeyMoveNode(setup, new ManualTimeProvider(DateTimeOffset.UnixEpoch)).Tokens.AddTo(tokens);

        tokens.Should().Contain([NodeAdvert.Sourceless("plain", ["c"]), NodeAdvert.NewSideSets("plain", ["q"])]);
        tokens.Should().NotContain(token => token.StartsWith("sn=" + instance, StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_node_keeps_a_done_group_while_a_fresh_peer_keys_its_set_cache_on_the_old_side_and_removes_it_once_the_peer_moves()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await Walk(kit, ("S1", "fwd", 0), ("S3", "fwd", 1), ("S4", "fwd", 1), ("S5", "fwd", 1));
        await kit.Scripts.FieldsAsync(kit.StateKey, state.Id, [(StateFields.Swept, state.Id)], []);
        var alerts = new List<KeyMoveAlert>();
        var node = new KeyMoveNode(Setup(kit.Group, [new GroupRegistration(kit.Group, true, true, ["q"])], [SetCache(kit.Group, k => "n:q:" + k)]) with { Alert = alerts.Add }, kit.Time);
        var connector = Substitute.For<IRedisConnector>();
        connector.Database.Returns(kit.Mux.GetDatabase());
        connector.Version.Returns(fixture.ServerVersion);
        connector.IsConnected.Returns(true);
        var peer = new NodeAdvert("n2", TimeSpan.Zero, [$"ca={kit.Group}:q"]);
        var adverts = Substitute.For<IAdvertSource>();
        adverts.ReadAsync(Arg.Any<CancellationToken>()).Returns(_ => (IReadOnlyList<NodeAdvert>)[peer]);
        try
        {
            await node.StartAsync(connector, string.Empty, adverts, null, Ct);

            (await node.Runtime!.Removal.RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.SetCachesOnOldKeys);
            alerts.Should().ContainSingle(a => a.Code == "remove_sets_on_old_keys").Which.Detail.Should().Be("n2");

            peer = new NodeAdvert("n2", new StageDriverOptions().AdvertFresh / 2, [$"ca={kit.Group}:q", NodeAdvert.NewSideSets(kit.Group, ["q"])]);
            (await node.Runtime.Removal.RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.Removed, "an advert younger than the node's freshness limit is fresh");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_done_group_over_two_instances_is_removed_though_a_node_lists_its_set_cache_without_the_new_side()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await Walk(kit, ("S1", "fwd", 0), ("S3", "fwd", 1), ("S4", "fwd", 1), ("S5", "fwd", 1));
        await kit.Scripts.FieldsAsync(kit.StateKey, state.Id, [(StateFields.Swept, state.Id)], []);

        var removal = Removal(kit, caches: [SetCache(kit.Group, k => "n:q:" + k)], fleet: [new NodeAdvert("n2", TimeSpan.Zero, [$"ca={kit.Group}:q"])], onInstances: true);

        (await removal.RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.Removed);
    }

    [Fact]
    public async Task A_done_group_is_removed_when_every_fresh_node_keys_its_set_cache_on_the_new_side()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true);
        var state = await Walk(kit, ("S1", "fwd", 0), ("S3", "fwd", 1), ("S4", "fwd", 1), ("S5", "fwd", 1));
        await kit.Scripts.FieldsAsync(kit.StateKey, state.Id, [(StateFields.Swept, state.Id)], []);
        NodeAdvert[] fleet = [NewSide("n1"), NewSide("n2")];

        (await Removal(kit, caches: [SetCache(kit.Group, k => "n:q:" + k)], fleet: fleet).RemoveGroupAsync(kit.Group, null, Ct)).Should().Be(RemoveOutcome.Removed);

        NodeAdvert NewSide(string node) => new(node, TimeSpan.Zero, [$"ca={kit.Group}:q", NodeAdvert.NewSideSets(kit.Group, ["q"])]);
    }

    private static async Task<StateRecord> Walk(StateKit kit, params (string State, string Direction, int NPop)[] steps)
    {
        var state = await kit.InitAsync("a");
        foreach (var (next, direction, nPop) in steps)
        {
            (await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(state), StateKit.TargetFrom(state, next, direction, nPop), null, Ct)).Outcome.Should().Be(TransitionOutcome.Completed);
            state = (await kit.Store.ReadAsync(kit.Group, Ct))!;
        }

        return state;
    }

    private static KeyMoveSetup Setup(string group, IReadOnlyList<GroupRegistration> groups, IReadOnlyList<KeyMoveCache> caches) =>
        new(
            groups,
            new IntFlagStageSource((_, _, _) => ValueTask.FromResult(5)),
            new RegisteredGroupFacts(caches, sourceless: new Dictionary<string, IReadOnlyList<string>> { [group] = ["c"] }),
            new FakeKeySpace(StateKit.Library, StateKit.Library),
            new FakeMoveClaim(),
            StateKit.Library)
        {
            Caches = caches,
        };

    private static KeyMoveCache SetCache(string group, Func<string, string> inPlace) =>
        new("q", group, true, false, false, null, "l:q:*", inPlace, k => k, "n:q:*", k => "n:q:" + k, k => k, Kind: KeyMoveKind.Set);

    private GroupRemoval Removal(StateKit kit, Func<string, LeaseFence?, CancellationToken, Task<ClaimOutcome>>? drop = null, IReadOnlyList<KeyMoveCache>? caches = null, IReadOnlyList<NodeAdvert>? fleet = null, Action<KeyMoveAlert>? alert = null, bool onInstances = false)
    {
        Func<CancellationToken, Task<IReadOnlyList<NodeAdvert>?>>? read = fleet is null ? null : _ => Task.FromResult<IReadOnlyList<NodeAdvert>?>(fleet);
        Func<string, bool>? instances = onInstances ? _ => true : null;
        var sets = caches is null ? null : new SetCacheCheck(caches, read, AdvertFresh, alert, instances);
        return new(kit.Store, kit.Scripts, new MoveScripts(kit.ControlDb, true, fixture.ServerVersion), kit.Names, drop, sets);
    }
}
