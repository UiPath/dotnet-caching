using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("RedisIntegration")]
public sealed class StandardKeyOwnershipTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(MoverPasses.Forward)]
    [InlineData(MoverPasses.Reverse)]
    public async Task Shard_wrapping_preserves_the_in_place_caller_key(string direction)
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Create(':', shardKey: true), kit.Names.LibraryPrefix[..^1], "values", "version", "region");
        var setup = Build(kit, format);
        var standard = setup.Caches.Single().FormatStandard("42");
        standard.Should().EndWith(":{42}");
        var forward = direction == MoverPasses.Forward;
        var source = forward ? kit.L("42") : standard;
        var destination = forward ? standard : kit.L("42");
        await kit.PrepareAsync("42");
        await kit.SetStateAsync("S3", direction: direction);
        await kit.Db.StringSetAsync(source, "value", TimeSpan.FromHours(1));

        var parts = new KeyMoveClientParts<Item>(kit.Group, kit.Cid, false, kit.L, setup.Caches.Single().FormatStandard, ItemCodec.Instance, ItemCodec.Instance, kit.Plain, kit.Plane, clock, () => TimeSpan.FromSeconds(30));
        await RunPassAsync(kit, setup, new KeyMover<Item>(parts), direction, new ThrottledAlerts(null, clock, TimeSpan.Zero));

        (await kit.Db.StringGetAsync(destination)).ToString().Should().Be("value");
        (await kit.Db.KeyExistsAsync(source)).Should().BeFalse();
        (await kit.Db.KeyExistsAsync(kit.L("{42}"))).Should().BeFalse();
    }

    [Theory]
    [InlineData(MoverPasses.Forward)]
    [InlineData(MoverPasses.Reverse)]
    public async Task Fresh_drain_inventory_checks_for_foreign_keys_on_the_destination(string direction)
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, kit.Names.LibraryPrefix[..^1], "values", "version", "region");
        var setup = Build(kit, format);
        var (store, scanner) = ScanServices(kit);
        var inventory = new KeyInventory(scanner, setup.KeySpace, store, kit.Db, "", clock);
        var drain = new InventoryMoverStatus(inventory, clock, (_, _, _) => Task.FromResult(true));
        await kit.SetStateAsync("S3", direction: direction);
        await WriteStateAsync(kit, direction);
        var state = (await store.ReadAsync(kit.Group, Ct))!;
        (await drain.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeTrue();

        var foreign = direction == MoverPasses.Forward
            ? format.Format("entry", new StandardKeyParts(format.Parts, "3", "west"))
            : kit.L("foreign");
        var next = state with { Id = "next", AllAck = "next" };
        await kit.Db.StringSetAsync(foreign, "value");
        (await drain.DrainSettledAsync(kit.Group, next, Ct))!.Passed.Should().BeFalse();

        await kit.Db.KeyDeleteAsync(foreign);
        clock.Advance(InventoryMoverStatus.ReuseFor);
        (await drain.DrainSettledAsync(kit.Group, next, Ct))!.Passed.Should().BeTrue();
    }

    [Fact]
    public async Task Malformed_standard_keys_block_only_under_their_exact_keyspace_and_alert_per_key()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var prefix = kit.Names.LibraryPrefix;
        var users = new RedisStandardKeyFormat(RedisKeyFormat.Colon, prefix[..^1], "users", "version", "region");
        var orders = new RedisStandardKeyFormat(RedisKeyFormat.Colon, prefix[..^1], "orders", "version", "region");
        var setup = Build(kit, users);
        var alerts = new List<KeyMoveAlert>();
        var throttle = new ThrottledAlerts(alerts.Add, clock, TimeSpan.FromMinutes(1));
        var (store, scanner) = ScanServices(kit);
        var inventory = new KeyInventory(scanner, setup.KeySpace, store, kit.Db, "", clock, alert: throttle.Raise);
        var data = new GroupDataOps(scanner, setup.KeySpace, store, kit.Scripts, kit.Scripts, kit.Names, alert: throttle.Raise);
        await kit.SetStateAsync("S3", direction: MoverPasses.Reverse);
        await WriteStateAsync(kit, MoverPasses.Reverse);

        var other = orders.Format("embedded~users:42", new StandardKeyParts(orders.Parts, "2", "west"));
        GlobPatterns.Matches(users.Pattern(StandardKeyParts.None), other).Should().BeTrue();
        await kit.Db.StringSetAsync(other, "value");
        (await inventory.RunAsync(kit.Group, Ct))!.Blocking.Should().Be(0);

        var broken = new[] { prefix + "~bad!~west~users:42", prefix + "~2~bad!~users:43" };
        await kit.Db.StringSetAsync(broken[0], "value");
        await kit.Db.ListRightPushAsync(broken[1], "value");

        AssertInspection(await data.InspectStandardAsync(kit.Group, Ct), 0, true);
        alerts.Should().ContainSingle().Which.Code.Should().Be("unparseable_standard_key");
        (await inventory.RunAsync(kit.Group, Ct))!.Blocking.Should().Be(2);
        (await inventory.RunAsync(kit.Group, Ct))!.Blocking.Should().Be(2);
        alerts.Should().ContainSingle("the rest of the keys wait for the next period");
        clock.Advance(TimeSpan.FromMinutes(1));
        (await inventory.RunAsync(kit.Group, Ct))!.Blocking.Should().Be(2);
        alerts.Should().HaveCount(2);
        alerts[1].Detail.Should().EndWith("more since the last alert.");
    }

    [Fact]
    public async Task Persistent_unversioned_standard_keys_block_reverse_confirmation()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var prefix = kit.Names.LibraryPrefix;
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, prefix[..^1], "values", "version", "region");
        var setup = Build(kit, format);
        var (store, scanner) = ScanServices(kit);
        var inventory = new KeyInventory(scanner, setup.KeySpace, store, kit.Db, "", clock);
        var drain = new InventoryMoverStatus(inventory, clock, (_, _, _) => Task.FromResult(true));
        var old = prefix + "values:42";
        await kit.Db.StringSetAsync(old, "value");
        await kit.SetStateAsync("S3", direction: MoverPasses.Reverse);
        await WriteStateAsync(kit, MoverPasses.Reverse);
        var state = (await store.ReadAsync(kit.Group, Ct))!;

        (await drain.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse();
        await kit.Db.KeyDeleteAsync(old);
        clock.Advance(InventoryMoverStatus.ReuseFor);
        (await drain.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeTrue();
    }

    [Fact]
    public async Task Foreign_part_values_block_drain_and_survive_purge_sweep_and_the_reverse_mover()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var prefix = kit.Names.LibraryPrefix;
        var redis = new RedisStandardKeyFormat(RedisKeyFormat.Colon, prefix[..^1], "values", "version", "region");
        var format = new FaultingFormat(redis);
        var alerts = new List<KeyMoveAlert>();
        var throttle = new ThrottledAlerts(alerts.Add, clock, TimeSpan.FromMinutes(1));
        var setup = Build(kit, format);
        var db = kit.Db;
        var (store, scanner) = ScanServices(kit);
        var data = new GroupDataOps(scanner, setup.KeySpace, store, kit.Scripts, kit.Scripts, kit.Names);
        var inventory = new KeyInventory(scanner, setup.KeySpace, store, db, "", clock, alert: throttle.Raise);
        var current = setup.Caches.Single().FormatStandard("own@2");
        var wrongVersion = redis.Format("version", new StandardKeyParts(redis.Parts, "3", "west"));
        var wrongRegion = redis.Format("region", new StandardKeyParts(redis.Parts, "2", "east"));
        var old = prefix + "values:own@2";
        await store.InitAsync(kit.Group, [kit.Cid], Ct);
        foreach (var key in new[] { current, wrongVersion, wrongRegion, old })
        {
            await db.StringSetAsync(key, "value");
        }

        AssertInspection(await data.InspectStandardAsync(kit.Group, Ct), 1, true);
        (await data.PurgeDataAsync(kit.Group, Ct)).Should().Be(PurgeOutcome.Purged);
        AssertInspection(await data.InspectStandardAsync(kit.Group, Ct), 0, true);
        (await db.KeyExistsAsync(current)).Should().BeFalse();

        var sweep = new KeyMoveSweep(scanner, setup.KeySpace, db, kit.Names);
        var ownFence = kit.Names.ForwardFence(current);
        var ownStage = kit.Names.ForwardStaging(current, MoveScripts.NewNonce());
        var foreignFence = kit.Names.ForwardFence(wrongVersion);
        var foreignStage = kit.Names.ForwardStaging(wrongRegion, MoveScripts.NewNonce());
        foreach (var key in new RedisKey[] { current, ownFence, ownStage, foreignFence, foreignStage })
        {
            await db.StringSetAsync(key, "value");
        }

        (await sweep.SweepAsync(kit.Group, kit.Cid, Ct)).Should().Be(3);
        (await db.KeyExistsAsync([wrongVersion, wrongRegion, old, foreignFence, foreignStage])).Should().Be(5);

        await kit.PrepareAsync("own@2");
        await kit.SetStateAsync("S3", direction: "rev");
        await WriteStateAsync(kit, "rev");
        await db.StringSetAsync(current, "value");
        var parts = new KeyMoveClientParts<Item>(kit.Group, kit.Cid, false, kit.L, setup.Caches.Single().FormatStandard, ItemCodec.Instance, ItemCodec.Instance, kit.Plain, kit.Plane, clock, () => TimeSpan.FromSeconds(30));
        await RunPassAsync(kit, setup, new KeyMover<Item>(parts), MoverPasses.Reverse, throttle);
        (await db.StringGetAsync(kit.L("own@2"))).ToString().Should().Be("value");
        (await db.KeyExistsAsync([wrongVersion, wrongRegion])).Should().Be(2);
        (await db.KeyExistsAsync([kit.L("version"), kit.L("region")])).Should().Be(0);

        var result = (await inventory.RunAsync(kit.Group, Ct))!;
        result.Residue[kit.Cid].Should().Be(0);
        result.Blocking.Should().Be(2);
        var drain = new InventoryMoverStatus(inventory, clock, (_, _, _) => Task.FromResult(true));
        var state = (await store.ReadAsync(kit.Group, Ct))!;
        (await drain.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse();

        await db.KeyDeleteAsync([wrongVersion, wrongRegion]);
        clock.Advance(TimeSpan.FromSeconds(1));
        (await drain.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse();
        (await drain.DrainSettledAsync(kit.Group, state with { Id = "next", AllAck = "next" }, Ct))!.Passed.Should().BeTrue();

        await WriteStateAsync(kit, "fwd");
        var unowned = kit.L("foreign");
        await db.StringSetAsync(unowned, "value");
        await db.StringSetAsync(kit.L("broken"), "value");
        clock.Advance(TimeSpan.FromMinutes(1));
        result = (await inventory.RunAsync(kit.Group, Ct))!;
        result.Blocking.Should().Be(1);
        result.InvalidMapping.Should().Be(1);
        alerts.Should().HaveCount(2, "the two foreign-version keys raise one alert per cache").And.Contain(a => a.Detail.Contains(unowned, StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_reverse_drain_counts_an_owned_key_and_a_blocking_key_together_and_passes_only_when_both_are_gone()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, kit.Names.LibraryPrefix[..^1], "values", "version", "region");
        var setup = Build(kit, format);
        var (store, scanner) = ScanServices(kit);
        var inventory = new KeyInventory(scanner, setup.KeySpace, store, kit.Db, "", clock);
        var drain = new InventoryMoverStatus(inventory, clock, (_, _, _) => Task.FromResult(true));
        var owned = setup.Caches.Single().FormatStandard("own@2");
        var blocking = format.Format("other", new StandardKeyParts(format.Parts, "3", "west"));
        await kit.SetStateAsync("S3", direction: MoverPasses.Reverse);
        await WriteStateAsync(kit, MoverPasses.Reverse);
        await kit.Db.StringSetAsync(owned, "value");
        await kit.Db.StringSetAsync(blocking, "value");
        var state = (await store.ReadAsync(kit.Group, Ct))!;

        var both = (await inventory.RunAsync(kit.Group, state, Ct))!;
        both.Residue[kit.Cid].Should().Be(1);
        both.Blocking.Should().Be(1);
        (await drain.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse();

        await kit.Db.KeyDeleteAsync(owned);
        clock.Advance(InventoryMoverStatus.ReuseFor);
        var blockedOnly = (await inventory.RunAsync(kit.Group, state, Ct))!;
        blockedOnly.Residue[kit.Cid].Should().Be(0);
        blockedOnly.Blocking.Should().Be(1);
        (await drain.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse();

        await kit.Db.KeyDeleteAsync(blocking);
        clock.Advance(InventoryMoverStatus.ReuseFor);
        (await drain.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeTrue();
    }

    [Fact]
    public async Task A_dry_run_blocks_on_the_keys_the_drain_scans_beyond_the_ordinary_pattern()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var prefix = kit.Names.LibraryPrefix;
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, prefix[..^1], "values", "version", "region");
        var setup = Build(kit, format);
        var units = new MultiplexerScanUnits(() => kit.Mux);
        await kit.Db.StringSetAsync(prefix + "values:42", "value");
        await kit.Db.StringSetAsync(format.Format("entry", new StandardKeyParts(format.Parts, "3", "west")), "value");

        var reverse = await new DryRunner(kit.Group, kit.Plane, setup.KeySpace, new Dictionary<string, IMoveTarget>(), units, "", NoLimit.Instance, kit.Clock, MoverKit.Quick, side: MoveSide.Standard).RunAsync(Ct);
        var forward = await new DryRunner(kit.Group, kit.Plane, setup.KeySpace, new Dictionary<string, IMoveTarget>(), units, "", NoLimit.Instance, kit.Clock, MoverKit.Quick, side: MoveSide.InPlace).RunAsync(Ct);

        reverse.Caches[kit.Cid].Counts[DryRunClasses.Blocked].Should().Be(2, "the unversioned layout and the foreign version both block a reverse drain");
        forward.Caches[kit.Cid].Counts[DryRunClasses.Blocked].Should().Be(1, "a forward drain scans the destination for the foreign version only");
    }

    [Fact]
    public async Task The_dry_run_and_the_drain_block_on_the_same_keys_of_a_string_cache()
    {
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var prefix = kit.Names.LibraryPrefix;
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, prefix[..^1], "values", "version", "region");
        var setup = Build(kit, format);
        var db = kit.Db;
        await db.StringSetAsync(setup.Caches.Single().FormatStandard("own"), "value");
        await db.StringSetAsync(format.Format("version", new StandardKeyParts(format.Parts, "3", "west")), "value");
        await db.StringSetAsync(format.Format("region", new StandardKeyParts(format.Parts, "2", "east")), "value");
        await db.ListRightPushAsync(format.Format("list", new StandardKeyParts(format.Parts, "3", "west")), "value");
        await db.StringSetAsync(prefix + "values:42", "value");
        await db.ListRightPushAsync(prefix + "values:43", "value");
        await db.StringSetAsync(kit.L("own"), "value");
        await db.ListRightPushAsync(kit.L("foreign"), "value");
        await db.ListRightPushAsync(kit.L("list"), "value");

        await AssertSameBlockedSetAsync(kit, setup);
    }

    [Fact]
    public async Task The_dry_run_and_the_drain_block_on_the_same_keys_of_a_hash_cache()
    {
        await using var hashes = await KeyMoveHashKit.CreateAsync(fixture, clock: new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var kit = hashes.Kit;
        var prefix = kit.Names.LibraryPrefix;
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, prefix[..^1], "hashes", "version");
        var setup = BuildHash(kit, format);
        var fields = new Dictionary<string, string> { ["field"] = "value" };
        await hashes.SetAsync(setup.Caches.Single().FormatStandard("own"), fields);
        await hashes.SetAsync(format.Format("version", new StandardKeyParts(format.Parts, "3")), fields);
        await kit.Db.StringSetAsync(format.Format("string", new StandardKeyParts(format.Parts, "3")), "value");
        await kit.Db.StringSetAsync(prefix + "hashes:42", "value");
        await hashes.SetAsync(kit.L("own"), fields);
        await kit.Db.StringSetAsync(kit.L("string"), "value");

        await AssertSameBlockedSetAsync(kit, setup);
    }

    [Fact]
    public async Task Forward_drain_unblocks_after_the_unowned_source_key_is_removed()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var prefix = kit.Names.LibraryPrefix;
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, prefix[..^1], "values", "version", "region");
        var setup = Build(kit, format);
        var (store, scanner) = ScanServices(kit);
        var inventory = new KeyInventory(scanner, setup.KeySpace, store, kit.Db, "", clock);
        var drain = new InventoryMoverStatus(inventory, clock, (_, _, _) => Task.FromResult(true));
        var foreign = kit.L("foreign");
        await kit.SetStateAsync("S3");
        await WriteStateAsync(kit, MoverPasses.Forward);
        await kit.Db.StringSetAsync(foreign, "foreign");

        var state = (await store.ReadAsync(kit.Group, Ct))!;
        var blocked = (await drain.DrainSettledAsync(kit.Group, state, Ct))!;
        blocked.Residue[kit.Cid].Should().Be(0);
        blocked.Passed.Should().BeFalse();

        await kit.Db.KeyDeleteAsync(foreign);
        clock.Advance(InventoryMoverStatus.ReuseFor);
        (await drain.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeTrue();
    }

    [Fact]
    public async Task Foreign_hash_version_survives_typed_scans_and_blocks_reverse_drain()
    {
        await using var hashes = await KeyMoveHashKit.CreateAsync(fixture, clock: new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var kit = hashes.Kit;
        var prefix = kit.Names.LibraryPrefix;
        var format = new RedisStandardKeyFormat(RedisKeyFormat.Colon, prefix[..^1], "hashes", "version");
        var setup = BuildHash(kit, format);
        var cache = setup.Caches.Single();
        using var client = new KeyMoveHashClient<Item>(hashes.Client.Parts with { StandardKey = cache.FormatStandard });
        var mover = new HashMover<Item>(client.Parts, client.Promotion, client.ReversePromotion);
        var foreign = format.Format("foreign", new StandardKeyParts(format.Parts, "3"));
        var stray = format.Format("stray", new StandardKeyParts(format.Parts, "3"));
        var fields = new Dictionary<string, string> { ["field"] = "value" };
        await kit.PrepareAsync("current", "foreign");
        await kit.SetStateAsync("S3");
        await hashes.SetAsync(kit.L("current"), fields, TimeSpan.FromHours(1));
        await hashes.SetAsync(foreign, fields);
        await kit.Db.StringSetAsync(stray, "stray");
        await RunPassAsync(kit, setup, mover, MoverPasses.Forward, new ThrottledAlerts(null, kit.Clock, TimeSpan.Zero));
        (await hashes.FieldsAsync(cache.FormatStandard("current"))).Should().BeEquivalentTo(fields);
        (await kit.Db.KeyExistsAsync(kit.L("current"))).Should().BeFalse();

        await kit.SetStateAsync("S3", direction: MoverPasses.Reverse);
        await WriteStateAsync(kit, MoverPasses.Reverse);
        var units = new MultiplexerScanUnits(() => kit.Mux);
        var blockedAlerts = new List<KeyMoveAlert>();
        var dry = await new DryRunner(kit.Group, kit.Plane, setup.KeySpace, new Dictionary<string, IMoveTarget> { [kit.Cid] = mover }, units, "", NoLimit.Instance, kit.Clock, MoverKit.Quick, side: MoveSide.Standard, alert: blockedAlerts.Add).RunAsync(Ct);
        dry.Scanned.Should().Be(3);
        dry.Caches[kit.Cid].Counts[DryRunClasses.Blocked].Should().Be(1, "only the hash with a foreign version blocks the drain");
        dry.Caches[string.Empty].Counts[DryRunClasses.ExpectedUnmapped].Should().Be(1, "a string under a hash cache version is not the cache's key");
        dry.Caches[kit.Cid].Movable.Should().Be(1, "the reverse mover copies the hash back");
        blockedAlerts.Should().ContainSingle().Which.Detail.Should().Contain(foreign);

        await RunPassAsync(kit, setup, mover, MoverPasses.Reverse, new ThrottledAlerts(null, kit.Clock, TimeSpan.Zero));
        (await hashes.FieldsAsync(kit.L("current"))).Should().BeEquivalentTo(fields);
        (await kit.Db.KeyExistsAsync(cache.FormatStandard("current"))).Should().BeFalse();
        (await hashes.FieldsAsync(foreign)).Should().BeEquivalentTo(fields);
        (await kit.Db.KeyExistsAsync(kit.L("foreign"))).Should().BeFalse();
        setup.KeySpace.OwnersOf(kit.Group, MoveSide.Standard, foreign, KeyMoveKind.Hash).Should().BeEmpty();
        await CheckHashDrainAsync(kit, setup, foreign);
    }

    private static void AssertInspection(StandardInspection found, long owned, bool blocked) =>
        (found.Owned, found.Blocked, found.Stopped).Should().Be((owned, blocked, false));

    private static async Task AssertSameBlockedSetAsync(KeyMoveKit kit, KeyMoveSetup setup)
    {
        var (store, scanner) = ScanServices(kit);
        var units = new MultiplexerScanUnits(() => kit.Mux);
        var blockedAny = false;
        foreach (var direction in new[] { MoverPasses.Forward, MoverPasses.Reverse })
        {
            await kit.SetStateAsync("S3", direction: direction);
            await WriteStateAsync(kit, direction);
            var state = (await store.ReadAsync(kit.Group, Ct))!;
            var drained = new List<KeyMoveAlert>();
            await new KeyInventory(scanner, setup.KeySpace, store, kit.Db, "", kit.Clock, alert: drained.Add).RunAsync(kit.Group, state, Ct);
            var dried = new List<KeyMoveAlert>();
            var side = direction == MoverPasses.Forward ? MoveSide.InPlace : MoveSide.Standard;
            await new DryRunner(kit.Group, kit.Plane, setup.KeySpace, new Dictionary<string, IMoveTarget>(), units, "", NoLimit.Instance, kit.Clock, MoverKit.Quick, side: side, alert: dried.Add).RunAsync(Ct);

            BlockedKeys(dried).Should().Equal(BlockedKeys(drained), direction);
            blockedAny |= BlockedKeys(drained).Length > 0;
        }

        blockedAny.Should().BeTrue("the key set must block something for the comparison to mean anything");
    }

    private static string[] BlockedKeys(List<KeyMoveAlert> alerts) =>
        [.. alerts.Where(a => a.Detail.StartsWith("Key '", StringComparison.Ordinal)).Select(a => a.Detail).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal)];

    private static async Task CheckHashDrainAsync(KeyMoveKit kit, KeyMoveSetup setup, string foreign)
    {
        var (store, scanner) = ScanServices(kit);
        var inventory = new KeyInventory(scanner, setup.KeySpace, store, kit.Db, "", kit.Clock);

        var state = (await store.ReadAsync(kit.Group, Ct))!;
        var result = (await inventory.RunAsync(kit.Group, state, Ct))!;
        result.Residue[kit.Cid].Should().Be(0);
        result.ExpectedUnmapped.Should().Be(1);
        result.Blocking.Should().Be(1);
        result.Canary.Should().BeNull();
        var drain = new InventoryMoverStatus(inventory, kit.Clock, (_, _, _) => Task.FromResult(true));
        (await drain.DrainSettledAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse();

        await kit.Db.KeyDeleteAsync(foreign);
        (await drain.DrainSettledAsync(kit.Group, state with { Id = "next", AllAck = "next" }, Ct))!.Passed.Should().BeTrue();
    }

    private static (StateStore Store, MasterScanner Scanner) ScanServices(KeyMoveKit kit)
    {
        var topology = new MultiplexerTopology(kit.Mux, string.Empty, true, kit.Mux.GetServers().Single().Version, 0);
        var store = new StateStore(kit.Db, kit.Names, kit.Scripts, new ControlSampler(kit.Db, kit.Names, topology), kit.Clock);
        var scanner = new MasterScanner(() => kit.Mux.GetServers(), topology, kit.Db.Database, "", kit.Clock, TimeSpan.Zero);
        return (store, scanner);
    }

    private static KeyMoveSetup BuildHash(KeyMoveKit kit, IStandardKeyFormat format) => new RouterBuilder()
        .AddHash(new RouterHashCacheRegistration<Item>
        {
            Name = kit.Cid, Group = kit.Group, Source = new FakeHashBackend([], (ManualTimeProvider)kit.Clock), RedisKey = kit.L,
        })
        .UseKeyMove(new IntFlagStageSource((_, _, _) => ValueTask.FromResult(3)), moves => moves
            .UseLibraryKeyPrefix(kit.Names.LibraryPrefix).AddGroup(kit.Group).AddCache(new KeyMoveCacheRegistration
            {
                Name = kit.Cid, Group = kit.Group, InPlacePattern = kit.L("*"),
                ParseInPlaceKey = key => key.StartsWith(kit.L(""), StringComparison.Ordinal) ? key[kit.L("").Length..] : null,
                StandardKeyFormat = format, Version = () => "2", InPlaceKeysHaveNoVersion = true, OwnsStandardKey = _ => true,
            })).BuildKeyMove()!;

    private static KeyMoveSetup Build(KeyMoveKit kit, IStandardKeyFormat format) => new RouterBuilder()
        .Add(new RouterCacheRegistration<Item> { Name = kit.Cid, Group = kit.Group, Source = new FakeBackend([], (ManualTimeProvider)kit.Clock), RedisKey = kit.L })
        .UseKeyMove(new IntFlagStageSource((_, _, _) => ValueTask.FromResult(3)), moves => moves
            .UseLibraryKeyPrefix(kit.Names.LibraryPrefix).AddGroup(kit.Group).AddCache(new KeyMoveCacheRegistration
            {
                Name = kit.Cid, Group = kit.Group, InPlacePattern = kit.L("*"),
                ParseInPlaceKey = key => key.StartsWith(kit.L(""), StringComparison.Ordinal) && key != kit.L("foreign") ? key[kit.L("").Length..] : null,
                StandardKeyFormat = format, Parts = new StandardKeyParts(format.Parts, null, "west"), Version = () => "2", InPlaceKeysHaveNoVersion = true,
                OwnsStandardKey = key => key.StartsWith(kit.Names.LibraryPrefix + "~2~west~", StringComparison.Ordinal),
            })).BuildKeyMove()!;

    private static Task WriteStateAsync(KeyMoveKit kit, string direction) => kit.Db.HashSetAsync(kit.Names.State(kit.Group),
    [
        new(StateFields.State, "S3"), new(StateFields.Direction, direction), new(StateFields.Ep, kit.Ep),
        new(StateFields.Id, kit.Id), new(StateFields.Durable, "1"), new(StateFields.Caches, kit.Cid),
        new(StateFields.AllAck, kit.Id), new(StateFields.T3At, kit.Clock.GetUtcNow().ToUnixTimeMilliseconds()),
    ]);

    private static async Task RunPassAsync(KeyMoveKit kit, KeyMoveSetup setup, IMoveTarget mover, string direction, ThrottledAlerts alerts)
    {
        var unit = (await new MultiplexerScanUnits(() => kit.Mux).ListAsync(Ct)).Single();
        var targets = new Dictionary<string, IMoveTarget> { [kit.Cid] = mover };
        var runner = new MoverUnitRunner(kit.Group, unit, 7, kit.Id, _ => Task.FromResult(true), kit.Plane, setup.KeySpace, targets, "", MoverKit.Quick, NoLimit.Instance, kit.Clock, alerts, direction);
        Assert.NotNull(await runner.RunOnceAsync(kit.Plane.Data!, Ct));
    }

    private sealed class FaultingFormat(IStandardKeyFormat inner) : IStandardKeyFormat
    {
        public IReadOnlyList<string> Parts => inner.Parts;

        public string Format(string key, StandardKeyParts parts) =>
            key == "broken" ? throw new FormatException() : inner.Format(key, parts);

        public string Pattern(StandardKeyParts parts) => inner.Pattern(parts);

        public bool IsInKeyspace(string standardKey) => inner.IsInKeyspace(standardKey);

        public bool TryParse(string standardKey, out string key, out StandardKeyParts parts) => inner.TryParse(standardKey, out key, out parts);
    }
}
