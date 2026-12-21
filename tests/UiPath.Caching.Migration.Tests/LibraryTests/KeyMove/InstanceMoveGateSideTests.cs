using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveGateSideTests(RedisContainerFixture fixture)
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Wired_readers_reuse_admin_and_restart_flag_confirmation_after_an_observation_gap(bool destination)
    {
        var role = destination ? RecordSide.Dst : RecordSide.Src;
        var options = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicy = "noeviction" };
        await using var kit = await StateKit.StandaloneAsync(fixture, true, options);
        var ct = TestContext.Current.CancellationToken;
        using var views = MoveViews.Create(kit.Db, kit.Db, string.Empty);
        var caps = new SideCapabilities([], ScanMode.PerShard, false, [], []);
        var keys = new InstanceSide(views, role, kit.Names, caps, [kit.Names.LibraryPrefix]);
        var scanner = new MasterScanner(kit.Mux.GetServers, kit.Topology, kit.Db.Database, string.Empty, kit.Time, TimeSpan.Zero, attempts: 1);
        var inventory = new InstanceInventoryReader(scanner, keys, kit.Db, new InstanceKeyRegistration((_, _) => null), kit.Time);
        var generations = Substitute.For<IGenerationSource>();
        var first = new ServerGeneration("before", "replication");
        var second = new ServerGeneration("after", "replication");
        var readsBeforeChange = int.MaxValue;
        generations.ReadAsync(role, Arg.Any<CancellationToken>()).Returns(_ => Interlocked.Decrement(ref readsBeforeChange) >= 0 ? first : second);
        var adverts = Substitute.For<IAdvertSource>();
        var flag = 5;
        adverts.ReadAsync(ct).Returns(_ => Task.FromResult<IReadOnlyList<NodeAdvert>>([PlannerKit.Advert("node", fl: flag, group: kit.Group)]));
        await using var admin = await SettledConnections.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        var gateOptions = new StageDriverOptions();
        var side = InstanceMoveGateSide.FromReaders(
            role,
            new ClaimStore(kit.Db, kit.Names.Claim(kit.Group), useScripts: true, serverVersion: fixture.ServerVersion),
            kit.Store,
            adverts,
            (_, _) => TimeSpan.Zero,
            inventory,
            generations,
            kit.Preflight,
            caps,
            first,
            primaryOnly: true,
            preflightAdmin: admin,
            requiredReceivingStreams: [],
            options: gateOptions);

        var readView = side.ReadView!;
        (await readView(kit.Group, ct)).Flag!.Confirmed.Should().Be(TimeSpan.Zero);
        kit.Time.Advance(TimeSpan.FromMinutes(3));
        (await readView(kit.Group, ct)).Flag!.Confirmed.Should().Be(TimeSpan.Zero);
        kit.Time.Advance(gateOptions.AdvertFresh);
        (await readView(kit.Group, ct)).Flag!.Confirmed.Should().Be(gateOptions.AdvertFresh);
        flag = 4;
        _ = await readView(kit.Group, ct);
        flag = 5;
        (await readView(kit.Group, ct)).Flag!.Confirmed.Should().Be(TimeSpan.Zero);
        side.TimeProvider.Should().BeSameAs(kit.Time);
        var preflight = await side.ReadPreflight(ct);
        preflight.Memory.Should().ContainSingle().Which.At.Should().Be(kit.Time.GetUtcNow());
        preflight.Memory.Should().OnlyContain(sample => sample.Side == role);
        (await side.ReadPreflight(ct)).Memory.Should().ContainSingle();
        kit.Topology.Opened.Should().Be(0);

        var (firstInventory, reused) = await BackgroundInventory.ReadSettledAsync(() => side.Inventory(null, new(false), ct), side.InventoryFlight!);
        reused.Should().BeFalse();
        firstInventory.Generation.Should().Be(first);
        kit.Time.Advance(InventoryMoverStatus.ReuseFor);

        // The generation changes right after the refresh has read it, however many reads the scans before it took.
        Volatile.Write(ref readsBeforeChange, 1);
        var refresh = () => side.Inventory(null, new(true), ct);
        // The refresh starts a background scan. On a fast host the scan can finish before the call looks at it, and then the call itself reports the changed generation.
        var refused = (await refresh.Should().ThrowAsync<InstanceEvidenceException>()).Which;
        refused.Message.Should().BeOneOf(InstanceInventoryCache.Pending, "inventory_generation_changed");
        if (refused.Message == InstanceInventoryCache.Pending)
        {
            var flight = side.InventoryFlight!;
            await flight.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("inventory_generation_changed");
        }
    }
}
