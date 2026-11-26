using StackExchange.Redis;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("RedisIntegration")]
public sealed class NativeKeyOwnershipTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Foreign_part_values_block_drain_and_survive_purge_sweep_and_the_reverse_mover()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var prefix = kit.Names.LibraryPrefix;
        var redis = new RedisNativeKeyFormat(RedisKeyFormat.Colon, prefix[..^1], "values", "version", "region");
        var format = new FaultingFormat(redis);
        var alerts = new List<KeyMoveAlert>();
        var throttle = new ThrottledAlerts(alerts.Add, clock, TimeSpan.FromMinutes(1));
        var setup = Build(kit, format);
        var db = kit.Db;
        var (store, scanner) = ScanServices(kit);
        var data = new GroupDataOps(scanner, setup.KeySpace, store, kit.Scripts, kit.Scripts, kit.Names);
        var inventory = new KeyInventory(scanner, setup.KeySpace, store, db, "", clock, alert: throttle.Raise);
        var current = setup.Caches.Single().FormatNative("own@2");
        var wrongVersion = redis.Format("version", new NativeKeyParts(redis.Parts, "3", "west"));
        var wrongRegion = redis.Format("region", new NativeKeyParts(redis.Parts, "2", "east"));
        var old = prefix + "values:own@2";
        await store.InitAsync(kit.Group, [kit.Cid], Ct);
        foreach (var key in new[] { current, wrongVersion, wrongRegion, old })
        {
            await db.StringSetAsync(key, "value");
        }

        (await data.InspectNativeAsync(kit.Group, Ct)).Should().Be((1L, true));
        (await data.PurgeDataAsync(kit.Group, Ct)).Should().Be(PurgeOutcome.Purged);
        (await data.InspectNativeAsync(kit.Group, Ct)).Should().Be((0L, true));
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
        var parts = new KeyMoveClientParts<Item>(kit.Group, kit.Cid, false, kit.L, setup.Caches.Single().FormatNative, ItemCodec.Instance, ItemCodec.Instance, kit.Plain, kit.Plane, clock, () => TimeSpan.FromSeconds(30));
        await RunPassAsync(kit, setup, new KeyMover<Item>(parts), MoverPasses.Reverse, throttle);
        (await db.StringGetAsync(kit.L("own@2"))).ToString().Should().Be("value");
        (await db.KeyExistsAsync([wrongVersion, wrongRegion])).Should().Be(2);
        (await db.KeyExistsAsync([kit.L("version"), kit.L("region")])).Should().Be(0);

        var result = (await inventory.RunAsync(kit.Group, Ct))!;
        result.Residue[kit.Cid].Should().Be(0);
        result.Blocking.Should().Be(2);
        var drain = new InventoryMoverStatus(inventory, clock, (_, _, _) => Task.FromResult(true));
        var state = (await store.ReadAsync(kit.Group, Ct))!;
        (await drain.DrainAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse();

        await db.KeyDeleteAsync([wrongVersion, wrongRegion]);
        clock.Advance(TimeSpan.FromSeconds(1));
        (await drain.DrainAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse();
        (await drain.DrainAsync(kit.Group, state with { Id = "next" }, Ct))!.Passed.Should().BeTrue();

        await WriteStateAsync(kit, "fwd");
        var unowned = kit.L("foreign");
        await db.StringSetAsync(unowned, "value");
        await db.StringSetAsync(kit.L("broken"), "value");
        clock.Advance(TimeSpan.FromMinutes(1));
        result = (await inventory.RunAsync(kit.Group, Ct))!;
        result.Blocking.Should().Be(1);
        result.InvalidMapping.Should().Be(1);
        alerts.Should().HaveCount(2).And.Contain(a => a.Detail.Contains(unowned, StringComparison.Ordinal));
    }

    [Fact]
    public async Task Forward_drain_unblocks_after_the_unowned_source_key_is_removed()
    {
        var clock = new ManualTimeProvider(DateTimeOffset.UnixEpoch);
        await using var kit = await KeyMoveKit.CreateAsync(fixture, clock: clock);
        var prefix = kit.Names.LibraryPrefix;
        var format = new RedisNativeKeyFormat(RedisKeyFormat.Colon, prefix[..^1], "values", "version", "region");
        var setup = Build(kit, format);
        var (store, scanner) = ScanServices(kit);
        var inventory = new KeyInventory(scanner, setup.KeySpace, store, kit.Db, "", clock);
        var drain = new InventoryMoverStatus(inventory, clock, (_, _, _) => Task.FromResult(true));
        var foreign = kit.L("foreign");
        await kit.SetStateAsync("S3");
        await WriteStateAsync(kit, MoverPasses.Forward);
        await kit.Db.StringSetAsync(foreign, "foreign");

        var state = (await store.ReadAsync(kit.Group, Ct))!;
        var blocked = (await drain.DrainAsync(kit.Group, state, Ct))!;
        blocked.Residue[kit.Cid].Should().Be(0);
        blocked.Passed.Should().BeFalse();

        await kit.Db.KeyDeleteAsync(foreign);
        clock.Advance(InventoryMoverStatus.ReuseFor);
        (await drain.DrainAsync(kit.Group, state, Ct))!.Passed.Should().BeTrue();
    }

    [Fact]
    public async Task Foreign_hash_version_survives_typed_scans_and_blocks_reverse_drain()
    {
        await using var hashes = await KeyMoveHashKit.CreateAsync(fixture, clock: new ManualTimeProvider(DateTimeOffset.UnixEpoch));
        var kit = hashes.Kit;
        var prefix = kit.Names.LibraryPrefix;
        var format = new RedisNativeKeyFormat(RedisKeyFormat.Colon, prefix[..^1], "hashes", "version");
        var setup = BuildHash(kit, format);
        var cache = setup.Caches.Single();
        using var client = new KeyMoveHashClient<Item>(hashes.Client.Parts with { NativeKey = cache.FormatNative });
        var mover = new HashMover<Item>(client.Parts, client.Promotion);
        var foreign = format.Format("foreign", new NativeKeyParts(format.Parts, "3"));
        var stray = format.Format("stray", new NativeKeyParts(format.Parts, "3"));
        var fields = new Dictionary<string, string> { ["field"] = "value" };
        await kit.PrepareAsync("current", "foreign");
        await kit.SetStateAsync("S3");
        await hashes.SetAsync(kit.L("current"), fields, TimeSpan.FromHours(1));
        await hashes.SetAsync(foreign, fields);
        await kit.Db.StringSetAsync(stray, "stray");
        await RunPassAsync(kit, setup, mover, MoverPasses.Forward, new ThrottledAlerts(null, kit.Clock, TimeSpan.Zero));
        (await hashes.FieldsAsync(cache.FormatNative("current"))).Should().BeEquivalentTo(fields);
        (await kit.Db.KeyExistsAsync(kit.L("current"))).Should().BeFalse();

        await kit.SetStateAsync("S3", direction: MoverPasses.Reverse);
        await WriteStateAsync(kit, MoverPasses.Reverse);
        await RunPassAsync(kit, setup, mover, MoverPasses.Reverse, new ThrottledAlerts(null, kit.Clock, TimeSpan.Zero));
        (await hashes.FieldsAsync(foreign)).Should().BeEquivalentTo(fields);
        (await kit.Db.KeyExistsAsync(kit.L("foreign"))).Should().BeFalse();
        setup.KeySpace.OwnersOf(kit.Group, MoveSide.Native, foreign, KeyMoveKind.Hash).Should().BeEmpty();

        var units = new MultiplexerScanUnits(() => kit.Mux);
        var dry = await new DryRunner(kit.Group, kit.Plane, setup.KeySpace, new Dictionary<string, IMoveTarget>(), units, "", NoLimit.Instance, kit.Clock, MoverKit.Quick, side: MoveSide.Native).RunAsync(Ct);
        dry.Scanned.Should().Be(1);
        await CheckHashDrainAsync(kit, setup, foreign);
    }

    private static async Task CheckHashDrainAsync(KeyMoveKit kit, KeyMoveSetup setup, string foreign)
    {
        var (store, scanner) = ScanServices(kit);
        var inventory = new KeyInventory(scanner, setup.KeySpace, store, kit.Db, "", kit.Clock);
        await kit.Db.KeyDeleteAsync(setup.Caches.Single().FormatNative("current"));

        var state = (await store.ReadAsync(kit.Group, Ct))!;
        var result = (await inventory.RunAsync(kit.Group, state, Ct))!;
        result.Residue[kit.Cid].Should().Be(0);
        result.ExpectedUnmapped.Should().Be(1);
        result.Blocking.Should().Be(1);
        result.Canary.Should().BeNull();
        var drain = new InventoryMoverStatus(inventory, kit.Clock, (_, _, _) => Task.FromResult(true));
        (await drain.DrainAsync(kit.Group, state, Ct))!.Passed.Should().BeFalse();

        await kit.Db.KeyDeleteAsync(foreign);
        (await drain.DrainAsync(kit.Group, state with { Id = "next" }, Ct))!.Passed.Should().BeTrue();
    }

    private static (StateStore Store, MasterScanner Scanner) ScanServices(KeyMoveKit kit)
    {
        var topology = new MultiplexerTopology(kit.Mux, string.Empty, true, kit.Mux.GetServers().Single().Version, 0);
        var store = new StateStore(kit.Db, kit.Names, kit.Scripts, new ControlSampler(kit.Db, kit.Names, topology), kit.Clock);
        var scanner = new MasterScanner(() => kit.Mux.GetServers(), topology, kit.Db.Database, "", kit.Clock, TimeSpan.Zero);
        return (store, scanner);
    }

    private static KeyMoveSetup BuildHash(KeyMoveKit kit, INativeKeyFormat format) => new RouterBuilder()
        .AddHash(new RouterHashCacheRegistration<Item>
        {
            Name = kit.Cid, Group = kit.Group, Source = new FakeHashBackend([], (ManualTimeProvider)kit.Clock), RedisKey = kit.L, Version = () => "2",
        })
        .UseKeyMove(new IntFlagStageSource((_, _, _) => ValueTask.FromResult(3)), moves => moves
            .UseLibraryKeyPrefix(kit.Names.LibraryPrefix).AddGroup(kit.Group).AddCache(new KeyMoveCacheRegistration
            {
                Name = kit.Cid, Group = kit.Group, InPlacePattern = kit.L("*"),
                ParseInPlaceKey = key => key.StartsWith(kit.L(""), StringComparison.Ordinal) ? key[kit.L("").Length..] : null,
                NativeKeyFormat = format, Version = () => "2", OwnsNativeKey = _ => true,
            })).BuildKeyMove()!;

    private static KeyMoveSetup Build(KeyMoveKit kit, INativeKeyFormat format) => new RouterBuilder()
        .Add(new RouterCacheRegistration<Item> { Name = kit.Cid, Group = kit.Group, Source = new FakeBackend([], (ManualTimeProvider)kit.Clock), RedisKey = kit.L })
        .UseKeyMove(new IntFlagStageSource((_, _, _) => ValueTask.FromResult(3)), moves => moves
            .UseLibraryKeyPrefix(kit.Names.LibraryPrefix).AddGroup(kit.Group).AddCache(new KeyMoveCacheRegistration
            {
                Name = kit.Cid, Group = kit.Group, InPlacePattern = kit.L("*"),
                ParseInPlaceKey = key => key.StartsWith(kit.L(""), StringComparison.Ordinal) && key != kit.L("foreign") ? key[kit.L("").Length..] : null,
                NativeKeyFormat = format, Parts = new NativeKeyParts(format.Parts, null, "west"), Version = () => "2",
                OwnsNativeKey = key => key.StartsWith(kit.Names.LibraryPrefix + "~2~west~", StringComparison.Ordinal),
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

    private sealed class FaultingFormat(INativeKeyFormat inner) : INativeKeyFormat
    {
        public IReadOnlyList<string> Parts => inner.Parts;

        public string Format(string key, NativeKeyParts parts) =>
            key == "broken" ? throw new FormatException() : inner.Format(key, parts);

        public string Pattern(NativeKeyParts parts) => inner.Pattern(parts);

        public bool TryParse(string nativeKey, out string key, out NativeKeyParts parts) => inner.TryParse(nativeKey, out key, out parts);
    }
}
