using System.Collections.Concurrent;
using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The mover, the inventory and the dry run move or count the keys of every live version through that version's keys, and leave a dead version's keys alone.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class VersionMoverTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_forward_pass_moves_a_live_version_key_to_that_version_standard_key_and_skips_a_dead_version_key()
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        await run.Kit.Db.StringSetAsync(run.L("a", "v2"), "own");
        await run.Kit.Db.StringSetAsync(run.L("b", "v1"), "live");
        await run.Kit.Db.StringSetAsync(run.L("c", "v0"), "dead");

        var unit = await run.PassAsync(MoverPasses.Forward);

        (await run.Kit.Db.StringGetAsync(run.Cache.FormatStandard("a"))).ToString().Should().Be("own");
        (await run.Kit.Db.StringGetAsync(run.Cache.FormatStandardOf!("b", "v1"))).ToString().Should().Be("live");
        (await run.Kit.Db.KeyExistsAsync(run.Cache.FormatStandardOf("c", "v0"))).Should().BeFalse();
        (await run.Kit.Db.StringGetAsync(run.L("c", "v0"))).ToString().Should().Be("dead");
        (await run.Kit.Db.HashGetAsync(run.Kit.Names.Progress(run.Kit.Group), "skipped:dead_version")).Should().Be(1);
        (await run.Kit.Db.StringGetAsync(run.Kit.Names.UnitPass(run.Kit.Group, unit, MoverPasses.Forward, VersionRun.MoveId))).HasValue.Should().BeTrue("a dead version key does not fail the pass");
    }

    [Fact]
    public async Task A_reverse_pass_moves_a_live_version_standard_key_back_to_that_version_key_in_place()
    {
        await using var run = await VersionRun.CreateAsync(fixture, direction: "rev");
        await run.Kit.Db.StringSetAsync(run.Cache.FormatStandardOf!("b", "v1"), "live");
        await run.Kit.Db.StringSetAsync(run.Cache.FormatStandardOf("c", "v0"), "dead");

        await run.PassAsync(MoverPasses.Reverse);

        (await run.Kit.Db.StringGetAsync(run.L("b", "v1"))).ToString().Should().Be("live");
        (await run.Kit.Db.KeyExistsAsync(run.L("c", "v0"))).Should().BeFalse();
        (await run.Kit.Db.KeyExistsAsync(run.Cache.FormatStandardOf("c", "v0"))).Should().BeTrue();
    }

    [Fact]
    public async Task The_anchor_leader_moves_a_member_to_the_shared_standard_key_after_it_reads_the_members_stamp()
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        var member = await run.StampMemberAsync();
        await run.Kit.Db.StringSetAsync(run.L("b", "v3"), "live");

        await run.PassAsync(MoverPasses.Forward);

        (await run.Kit.Db.StringGetAsync(member.FormatStandard("b"))).ToString().Should().Be("live");
        (await run.Kit.Db.KeyExistsAsync(run.N("b", "v3"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_version_stamped_after_a_read_blocks_the_drain_until_its_keys_move(bool duringScan)
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        await run.Kit.Db.StringSetAsync(run.L("b", "v3"), "live");
        if (duringScan)
        {
            run.BeforeInspect = () => run.StampMemberAsync(readMember: false);
        }
        else
        {
            await run.StampMemberAsync(readMember: false);
        }

        var state = (await run.Store.ReadStoredAsync(run.Kit.Group, Ct))!;
        var status = new InventoryMoverStatus(run.Inventory, run.Clock, (_, _, _) => Task.FromResult(true));

        var drain = await status.DrainSettledAsync(run.Kit.Group, state, Ct);

        Assert.NotNull(drain);
        drain.Passed.Should().BeFalse();
    }

    [Fact]
    public async Task A_fresh_advert_with_no_anchor_blocks_the_drain_even_without_source_keys()
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        var state = (await run.Store.ReadStoredAsync(run.Kit.Group, Ct))!;
        var status = new InventoryMoverStatus(run.Inventory, run.Clock, (_, _, _) => Task.FromResult(true));
        (await status.DrainSettledAsync(run.Kit.Group, state, Ct))!.Passed.Should().BeTrue();
        run.Adverts.Add(new NodeAdvert("member", TimeSpan.Zero, [NodeAdvert.VersionToken(run.Kit.Cid, "v3")]));

        var drain = await status.DrainSettledAsync(run.Kit.Group, state, Ct);

        Assert.NotNull(drain);
        drain.Passed.Should().BeFalse();
    }

    [Fact]
    public async Task A_version_in_the_durable_set_without_an_anchor_blocks_both_move_and_inventory()
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        await run.Kit.Db.SortedSetAddAsync(run.Kit.Names.Versions(run.Kit.Group, run.Kit.Cid), "v3", run.Clock.GetUtcNow().ToUnixTimeMilliseconds());
        await run.Registry.ReadAsync(run.Kit.Db, run.Kit.Names, run.Kit.Group, Ct);
        await run.Kit.Db.StringSetAsync(run.L("b", "v3"), "live");

        var result = (await run.Inventory.RunAsync(run.Kit.Group, Ct))!;
        var unit = await run.PassAsync(MoverPasses.Forward);

        result.Blocking.Should().BeGreaterThan(0);
        result.Movable.Should().Be(0);
        (await run.Kit.Db.KeyExistsAsync(run.L("b", "v3"))).Should().BeTrue();
        (await run.Kit.Db.KeyExistsAsync(run.N("b", "v3"))).Should().BeFalse();
        (await run.Kit.Db.KeyExistsAsync(run.Kit.Names.UnitPass(run.Kit.Group, unit, MoverPasses.Forward, VersionRun.MoveId))).Should().BeFalse();
    }

    [Theory]
    [InlineData("v2")]
    [InlineData("v4")]
    public async Task A_reverse_leader_moves_the_shared_key_and_skips_an_obsolete_member_name(string leader)
    {
        await using var run = await VersionRun.CreateAsync(fixture, direction: "rev", own: leader);
        await run.StampMemberAsync();
        await run.Kit.Db.StringSetAsync(run.N("b", "v2"), "current");
        await run.Kit.Db.StringSetAsync(run.N("b", "v3"), "stale");

        await run.PassAsync(MoverPasses.Reverse);

        (await run.Kit.Db.StringGetAsync(run.L("b", "v2"))).ToString().Should().Be("current");
        (await run.Kit.Db.KeyExistsAsync(run.L("b", "v3"))).Should().BeFalse();
        (await run.Kit.Db.StringGetAsync(run.N("b", "v3"))).ToString().Should().Be("stale");
        (await run.Kit.Db.HashGetAsync(run.Kit.Names.Progress(run.Kit.Group), "skipped:obsolete_standard_key")).Should().Be(1);
        (await run.Kit.Db.HashGetAsync(run.Kit.Names.Progress(run.Kit.Group), "skipped:dead_version")).IsNull.Should().BeTrue();
    }

    // Each live version has an in-place key of its own, so a move back would give the one value they share to one of them, and the others have no origin to load it from.
    [Theory]
    [InlineData("v2")]
    [InlineData("v4")]
    public async Task A_reverse_pass_keeps_the_key_that_live_versions_of_a_cache_with_no_origin_share(string leader)
    {
        await using var run = await VersionRun.CreateAsync(fixture, direction: "rev", own: leader, noOrigin: true);
        await run.StampMemberAsync();
        await run.Kit.Db.StringSetAsync(run.N("b", "v2"), "current");

        await run.PassAsync(MoverPasses.Reverse);

        (await run.Kit.Db.StringGetAsync(run.N("b", "v2"))).ToString().Should().Be("current");
        (await run.Kit.Db.KeyExistsAsync(run.L("b", "v2"))).Should().BeFalse();
        (await run.Kit.Db.KeyExistsAsync(run.L("b", "v3"))).Should().BeFalse();
        (await run.Kit.Db.HashGetAsync(run.Kit.Names.Progress(run.Kit.Group), "skipped:no_reverse")).Should().Be(1);
    }

    [Fact]
    public async Task A_reverse_leader_moves_the_shared_key_through_a_live_member_when_the_anchor_is_dead()
    {
        await using var run = await VersionRun.CreateAsync(fixture, direction: "rev", own: "v4");
        await run.StampMemberAsync(anchorLive: false);
        await run.Kit.Db.StringSetAsync(run.N("b", "v2"), "live");

        await run.PassAsync(MoverPasses.Reverse);

        (await run.Kit.Db.StringGetAsync(run.L("b", "v3"))).ToString().Should().Be("live");
        (await run.Kit.Db.KeyExistsAsync(run.L("b", "v2"))).Should().BeFalse();
    }

    [Fact]
    public async Task The_anchor_leader_prunes_an_aged_member_by_its_in_place_keys_without_scanning_the_shared_standard_keys()
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        var unsharedPattern = run.Cache.StandardPatternOf!("v3");
        await run.StampMemberAsync();
        run.Clock.Advance(VersionRun.Life + TimeSpan.FromSeconds(1));
        var registry = run.Registry;
        var scanned = new List<string>();
        Task<bool> NoKeys(string pattern, CancellationToken _)
        {
            scanned.Add(pattern);
            return Task.FromResult(false);
        }

        await registry.RecordAsync(run.Kit.Db, run.Kit.Names, run.Kit.Group, null, [], NoKeys, Ct);
        await registry.ReadAsync(run.Kit.Db, run.Kit.Names, run.Kit.Group, Ct);

        registry.Of(run.Kit.Cid).Should().NotContain("v3");
        scanned.Should().Contain(run.Cache.InPlacePatternOf!("v3")).And.NotContain(run.Cache.StandardPatternOf!("v2"));
        scanned.Should().NotContain(unsharedPattern);
    }

    [Fact]
    public async Task The_inventory_counts_a_live_version_key_as_residue_and_a_dead_version_key_apart_from_blockers()
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        await run.Kit.Db.StringSetAsync(run.L("a", "v2"), "own");
        await run.Kit.Db.StringSetAsync(run.L("b", "v1"), "live");
        await run.Kit.Db.StringSetAsync(run.L("c", "v0"), "dead");

        var result = (await run.Inventory.RunAsync(run.Kit.Group, Ct))!;

        result.Residue[run.Kit.Cid].Should().Be(2);
        result.Movable.Should().Be(2);
        result.DeadVersion.Should().Be(1);
        result.Blocking.Should().Be(0);

        ((RegisteredKeySpace)run.Setup.KeySpace).UseVersions(_ => null);
        run.Clock.Advance(TimeSpan.FromMinutes(1));
        result = (await run.Inventory.RunAsync(run.Kit.Group, Ct))!;
        result.Blocking.Should().Be(2, "before the version set is read, another version's key blocks as before");
        result.DeadVersion.Should().Be(0);
    }

    [Fact]
    public async Task A_dry_run_probes_a_live_version_key_through_that_version_and_counts_a_dead_version_key_in_its_class()
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        await run.Kit.Db.StringSetAsync(run.L("b", "v1"), "live");
        await run.Kit.Db.StringSetAsync(run.L("c", "v0"), "dead");

        var report = await new DryRunner(run.Kit.Group, run.Kit.Plane, run.Setup.KeySpace, run.Targets, new MultiplexerScanUnits(() => run.Kit.Mux), "", NoLimit.Instance, run.Kit.Clock, MoverKit.Quick).RunAsync(Ct);

        var counts = report.Caches[run.Kit.Cid].Counts;
        counts[DryRunClasses.Movable].Should().Be(1);
        counts[DryRunClasses.DeadVersion].Should().Be(1);
        counts.Should().NotContainKey(DryRunClasses.Blocked);
    }

    [Fact]
    public async Task Inventory_with_confirmed_exclusions_is_reusable_only_while_version_evidence_matches()
    {
        await using var run = await VersionRun.CreateAsync(fixture, direction: "rev");
        await run.StampMemberAsync();
        await run.Kit.Db.StringSetAsync(run.N("dead", "v0"), "leftover");
        await run.Kit.Db.StringSetAsync(run.N("obsolete", "v3"), "leftover");

        var report = (await run.Inventory.RunAsync(run.Kit.Group, Ct))!;
        report.DeadVersion.Should().Be(1);
        report.ObsoleteStandardKeys.Should().Be(1);
        run.Clock.Advance(TimeSpan.FromSeconds(2));
        (await run.Inventory.CanReuseAsync(run.Kit.Group, report, Ct)).Should().BeTrue();

        run.Adverts.Add(new NodeAdvert("restarted", TimeSpan.Zero, [NodeAdvert.VersionToken(run.Kit.Cid, "v0")]));
        (await run.Inventory.CanReuseAsync(run.Kit.Group, report, Ct)).Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_new_member_formats_and_scans_its_keys_at_the_durable_root(bool transitive)
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        await run.StampMemberAsync();
        if (transitive)
        {
            // An earlier member recorded its direct predecessor instead of the root.
            await run.Kit.Db.HashSetAsync(run.Kit.Names.VersionAnchors(run.Kit.Group, run.Kit.Cid), "v5", "v3");
        }

        run.Clock.Advance(TimeSpan.FromSeconds(2));
        var (setup, registry) = await run.StampAsync("v4", [transitive ? "v5" : "v3"]);
        var cache = setup.Caches.Single();
        var key = run.N("k", "v2");

        registry.StampOf(run.Kit.Cid)!.Ready.Should().BeTrue();
        (await run.Kit.Db.HashGetAsync(run.Kit.Names.VersionAnchors(run.Kit.Group, run.Kit.Cid), "v4")).Should().Be((RedisValue)"v2");
        cache.FormatStandard("k").Should().Be(key);
        cache.ParseStandard(key).Should().Be("k");
        setup.KeySpace.Inspect(run.Kit.Group, MoveSide.Standard, key, KeyMoveKind.String).Version.Should().BeNull("it is the own layout");
        await run.Registry.ReadAsync(run.Kit.Db, run.Kit.Names, run.Kit.Group, Ct);
        run.Cache.FormatStandardOf!("k", "v4").Should().Be(key);
    }

    [Fact]
    public async Task A_member_retries_when_its_predecessor_stamps_between_the_anchor_read_and_write()
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        var key = run.Kit.Names.VersionAnchors(run.Kit.Group, run.Kit.Cid);
        var heldOnce = false;
        async Task<HashEntry[]> PredecessorStampsAsync()
        {
            var stale = await run.Kit.Db.HashGetAllAsync(key);
            await run.StampMemberAsync(readMember: false);
            return stale;
        }

        var interleaved = InterceptingProxy.Wrap<IDatabase>(run.Kit.Db, (method, _) =>
        {
            if (method.Name != nameof(IDatabase.HashGetAllAsync) || heldOnce)
            {
                return InterceptingProxy.Proceed;
            }

            heldOnce = true;
            return PredecessorStampsAsync();
        });
        var (setup, registry) = await run.StampAsync("v4", ["v3"], interleaved);
        registry.StampOf(run.Kit.Cid)!.Ready.Should().BeFalse();
        (await run.Kit.Db.HashExistsAsync(key, "v4")).Should().BeFalse();

        run.Clock.Advance(TimeSpan.FromSeconds(2));
        await registry.RetryStampAsync(run.Kit.Db, run.Kit.Names, run.Kit.Group, Ct);
        await registry.ReadAsync(run.Kit.Db, run.Kit.Names, run.Kit.Group, Ct);

        registry.StampOf(run.Kit.Cid)!.Ready.Should().BeTrue();
        setup.Caches.Single().FormatStandard("k").Should().Be(run.N("k", "v2"));
    }

    [Fact]
    public async Task A_restarted_member_keeps_its_root_after_its_first_member_was_pruned()
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        await run.StampMemberAsync();
        await run.StampAsync("v4", ["v3"]);
        run.Clock.Advance(VersionRun.Life + TimeSpan.FromSeconds(1));
        var member = new NodeAdvert("member", TimeSpan.Zero, [NodeAdvert.VersionToken(run.Kit.Cid, "v4")]);
        await run.Registry.RecordAsync(run.Kit.Db, run.Kit.Names, run.Kit.Group, null, [member], (_, _) => Task.FromResult(false), Ct);
        (await run.Kit.Db.HashExistsAsync(run.Kit.Names.VersionAnchors(run.Kit.Group, run.Kit.Cid), "v3")).Should().BeFalse();

        var (setup, registry) = await run.StampAsync("v4", ["v3"]);

        registry.StampOf(run.Kit.Cid)!.Ready.Should().BeTrue();
        setup.Caches.Single().FormatStandard("k").Should().Be(run.N("k", "v2"));
    }

    [Fact]
    public async Task A_compatible_member_anchored_elsewhere_refuses_the_stamp_and_alerts()
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        await run.StampMemberAsync();
        run.Clock.Advance(TimeSpan.FromSeconds(2));

        var (_, registry) = await run.StampAsync("v4", ["v3", "v1"]);

        registry.StampOf(run.Kit.Cid)!.Ready.Should().BeFalse();
        registry.Of(run.Kit.Cid).Should().NotContain("v4");
        run.Alerts.Should().ContainSingle(a => a.Code == "versions_failed" && a.Detail.Contains("different standard-key anchor", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_node_without_adverts_reads_the_durable_version_evidence()
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        await run.StampMemberAsync();
        var node = new KeyMoveNode(run.Setup with { Alert = run.Alerts.Enqueue }, run.Clock);
        await node.StartAsync(new PrefixingConnector(run.Kit.Mux, string.Empty), string.Empty, null, null, Ct);
        try
        {
            run.Clock.Advance(TimeSpan.FromSeconds(2));
            var evidence = await run.Setup.KeySpace.ReadVersionEvidenceAsync(run.Kit.Group, Ct);

            evidence.Should().NotBeNull();
            evidence!.Of(run.Kit.Cid)!.IsLive("v3").Should().BeTrue();
            evidence.Of(run.Kit.Cid)!.Anchors["v3"].Should().Be("v2");
            run.Alerts.Should().Contain(a => a.Code == "version_adverts_unavailable");
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Fact]
    public async Task A_connector_that_prefixes_its_database_gets_the_prefix_once_on_every_record()
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        var prefix = $"p{run.Kit.Unique}:";
        var stateKey = (string)new MoveKeyNames(string.Empty, run.Setup.LibraryPrefix, cluster: false).State(run.Kit.Group)!;
        (await run.Kit.Db.KeyRenameAsync(stateKey, prefix + stateKey)).Should().BeTrue();
        var node = new KeyMoveNode(run.Setup with { Alert = run.Alerts.Enqueue }, run.Clock);
        await node.StartAsync(new PrefixingConnector(run.Kit.Mux, prefix), prefix, null, null, Ct);
        try
        {
            var state = await node.ReadStateAsync(run.Kit.Group, Ct);
            await node.DataAccess!.Db.StringSetAsync("probe", "1");

            state.Should().NotBeNull("the state is read under the connector prefix, where the state channel writes it");
            state!.Id.Should().Be(run.Kit.Id);
            (await run.Kit.Db.KeyExistsAsync(prefix + "probe")).Should().BeTrue();
            (await run.Kit.Db.KeyExistsAsync(prefix + prefix + "probe")).Should().BeFalse();
        }
        finally
        {
            await node.StopAsync();
        }
    }

    [Theory]
    [InlineData("p:", "")]
    [InlineData("p:", "other:")]
    [InlineData("", "x:")]
    public async Task A_connector_prefix_that_the_key_prefix_does_not_mirror_is_refused_at_start(string connectorPrefix, string keyPrefix)
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        var node = new KeyMoveNode(run.Setup, run.Clock);

        var start = () => node.StartAsync(new PrefixingConnector(run.Kit.Mux, connectorPrefix), keyPrefix, null, null, Ct);

        await start.Should().ThrowAsync<InvalidOperationException>().WithMessage(KeyMoveNode.UnmirroredPrefixMessage);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_replaced_provisional_result_does_not_raise_version_blocker_alerts(bool dry)
    {
        await using var run = await VersionRun.CreateAsync(fixture);
        await run.Kit.Db.StringSetAsync(run.L("dead", "v0"), "leftover");
        run.Clock.Advance(TimeSpan.FromSeconds(2));

        if (dry)
        {
            var dryRun = new DryRunner(run.Kit.Group, run.Kit.Plane, run.Setup.KeySpace, run.Targets, new MultiplexerScanUnits(() => run.Kit.Mux), "", NoLimit.Instance, run.Clock, MoverKit.Quick, alert: run.Alerts.Enqueue);
            var report = await dryRun.RunAsync(Ct);
            report.Caches[run.Kit.Cid].Counts[DryRunClasses.DeadVersion].Should().Be(1);
        }
        else
        {
            (await run.Inventory.RunAsync(run.Kit.Group, Ct))!.DeadVersion.Should().Be(1);
        }

        run.Alerts.Should().NotContain(a => a.Code == RegisteredKeySpace.UnconfirmedVersion);
    }

    private sealed class VersionRun : IAsyncDisposable
    {
        public const long MoveId = 7;

        public static readonly TimeSpan Life = TimeSpan.FromHours(1);

        private readonly SegmentVersionFormat _inPlace;
        private readonly RedisStandardKeyFormat _format;
        private readonly string _direction;
        private readonly bool _noOrigin;
        private Func<Task>? _beforeInspect;

        private VersionRun(KeyMoveKit kit, ManualTimeProvider clock, string direction, string own, bool noOrigin)
        {
            Kit = kit;
            Clock = clock;
            _direction = direction;
            _noOrigin = noOrigin;
            kit.Plane.CanShare = cacheId => Registry.CanShareStandardKeys(cacheId);
            _inPlace = new SegmentVersionFormat(kit.L(string.Empty), ":");
            _format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, kit.Names.LibraryPrefix[..^1], "values", "version");
            Setup = Build(own, own == "v2" ? "v1" : null);
            Cache = Setup.Caches.Single();
            var topology = new MultiplexerTopology(kit.Mux, string.Empty, true, kit.Mux.GetServers().Single().Version, 0);
            Store = new StateStore(kit.Db, kit.Names, kit.Scripts, new ControlSampler(kit.Db, kit.Names, topology), clock);
            var scanner = new MasterScanner(() => kit.Mux.GetServers(), topology, kit.Db.Database, string.Empty, clock, TimeSpan.Zero);
            var observed = InterceptingProxy.Wrap<IDatabase>(kit.Db, (method, args) =>
                method.Name == nameof(IDatabase.KeyTypeAsync) && Interlocked.Exchange(ref _beforeInspect, null) is { } before
                    ? TypeAfterAsync(before, (RedisKey)args[0]!, (CommandFlags)args[1]!)
                    : InterceptingProxy.Proceed);
            Inventory = new KeyInventory(scanner, Setup.KeySpace, Store, observed, string.Empty, clock, Alerts.Enqueue);
            Targets = new Dictionary<string, IMoveTarget> { [kit.Cid] = new KeyMover<Item>(PartsOf(null)) { Versions = v => new KeyMover<Item>(PartsOf(v)) } };
        }

        public KeyMoveKit Kit { get; }

        public ManualTimeProvider Clock { get; }

        public KeyMoveSetup Setup { get; }

        public KeyMoveCache Cache { get; }

        public StateStore Store { get; }

        public KeyInventory Inventory { get; }

        public Dictionary<string, IMoveTarget> Targets { get; }

        public VersionRegistry Registry { get; private set; } = null!;

        public List<NodeAdvert> Adverts { get; } = [];

        public ConcurrentQueue<KeyMoveAlert> Alerts { get; } = new();

        public Func<Task>? BeforeInspect { set => _beforeInspect = value; }

        public static async Task<VersionRun> CreateAsync(RedisFixture fixture, string direction = "fwd", string own = "v2", bool noOrigin = false)
        {
            var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
            var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
            var run = new VersionRun(kit, clock, direction, own, noOrigin);
            await run.Store.InitAsync(kit.Group, [kit.Cid], Ct);
            await kit.PrepareAsync("a");
            await kit.SetStateAsync("S3", direction: direction);
            await kit.Db.HashSetAsync(kit.Names.State(kit.Group),
            [
                new(StateFields.State, "S3"), new(StateFields.Direction, direction), new(StateFields.Ep, kit.Ep),
                new(StateFields.Id, kit.Id), new(StateFields.Durable, "1"), new(StateFields.Caches, kit.Cid),
                new(StateFields.AllAck, kit.Id), new(StateFields.T3At, clock.GetUtcNow().ToUnixTimeMilliseconds()),
            ]);
            await run.StartRegistryAsync();
            return run;
        }

        public string L(string key, string version) => _inPlace.Format(key, SegmentVersionFormat.Of(version));

        public string N(string key, string version) => _format.Format(key, new StandardKeyParts(_format.Parts, version));

        public async Task<KeyMoveCache> StampMemberAsync(bool anchorLive = true, bool readMember = true)
        {
            var member = Build("v3", null, ["v2"]);
            await new KeyMoveNode(member, Clock).Versions.StampAsync(Kit.Db, Kit.Names, Kit.Group, Ct);
            if (anchorLive && Cache.Version != "v2")
            {
                await new KeyMoveNode(Build("v2", null), Clock).Versions.StampAsync(Kit.Db, Kit.Names, Kit.Group, Ct);
            }

            if (readMember)
            {
                await Registry.ReadAsync(Kit.Db, Kit.Names, Kit.Group, Ct);
            }

            return member.Caches.Single();
        }

        public async Task<(KeyMoveSetup Setup, VersionRegistry Registry)> StampAsync(string version, string[] members, IDatabase? database = null)
        {
            var setup = Build(version, null, members);
            var registry = new KeyMoveNode(setup with { Alert = Alerts.Enqueue }, Clock).Versions;
            await registry.StampAsync(database ?? Kit.Db, Kit.Names, Kit.Group, Ct);
            await registry.ReadAsync(Kit.Db, Kit.Names, Kit.Group, Ct);
            return (setup, registry);
        }

        public async Task<string> PassAsync(string direction)
        {
            direction.Should().Be(_direction == "rev" ? MoverPasses.Reverse : MoverPasses.Forward);
            var unit = (await new MultiplexerScanUnits(() => Kit.Mux).ListAsync(Ct)).Single();
            var alerts = new ThrottledAlerts(_ => { }, Clock, TimeSpan.FromMinutes(1));
            var runner = new MoverUnitRunner(Kit.Group, unit, MoveId, Kit.Id, _ => Task.FromResult(true), Kit.Plane, Setup.KeySpace, Targets, string.Empty, MoverKit.Quick, NoLimit.Instance, Kit.Clock, alerts, direction);
            Assert.NotNull(await runner.RunOnceAsync(Kit.Plane.Data!, Ct));
            return unit.Id;
        }

        public ValueTask DisposeAsync() => Kit.DisposeAsync();

        private async Task StartRegistryAsync()
        {
            var registry = new KeyMoveNode(Setup, Clock).Versions;
            Registry = registry;
            var space = (RegisteredKeySpace)Setup.KeySpace;
            space.UseVersions(registry.Of, registry.LiveMemberOf, registry.HasAnchor, ReadEvidenceAsync);
            await registry.StampAsync(Kit.Db, Kit.Names, Kit.Group, Ct);
            await registry.ReadAsync(Kit.Db, Kit.Names, Kit.Group, Ct);
        }

        private async Task<VersionEvidence?> ReadEvidenceAsync(string group, CancellationToken token) =>
            await Registry.ReadEvidenceAsync(Kit.Db, Kit.Names, group, _ => Task.FromResult<IReadOnlyList<NodeAdvert>>(Adverts), null, TimeSpan.FromMinutes(1), token);

        private async Task<RedisType> TypeAfterAsync(Func<Task> before, RedisKey key, CommandFlags flags)
        {
            await before();
            return await Kit.Db.KeyTypeAsync(key, flags);
        }

        private KeyMoveSetup Build(string own, string? previous, string[]? compatibleWith = null) =>
            new RouterBuilder()
                .Add(new RouterCacheRegistration<Item>
                {
                    Name = Kit.Cid, Group = Kit.Group, Source = new FakeBackend([], Clock), RedisKey = key => L(key, own),
                    Version = () => own, PreviousVersion = previous, StandardKeyFormat = _inPlace,
                })
                .UseKeyMove(new IntFlagStageSource((_, _, _) => ValueTask.FromResult(3)), moves => moves
                    .UseLibraryKeyPrefix(Kit.Names.LibraryPrefix).AddGroup(Kit.Group).AddCache(new KeyMoveCacheRegistration
                    {
                        Name = Kit.Cid, Group = Kit.Group, InPlacePattern = Kit.L("*"),
                        ParseInPlaceKey = key => key.StartsWith(Kit.L(string.Empty), StringComparison.Ordinal) ? key[(key.LastIndexOf(':') + 1)..] : null,
                        StandardKeyFormat = _format, Version = () => own, CompatibleWith = compatibleWith, MaxSourceTtl = Life,
                    })).BuildKeyMove()!;

        private KeyMoveClientParts<Item> PartsOf(string? version) =>
            new(Kit.Group, Kit.Cid, _noOrigin, version is null ? Cache.FormatInPlace : key => Cache.InPlaceKeyOf!(key, version), version is null ? Cache.FormatStandard : key => Cache.FormatStandardOf!(key, version), ItemCodec.Instance, ItemCodec.Instance, Kit.Plain, Kit.Plane, Clock, () => TimeSpan.FromSeconds(30));
    }
}
