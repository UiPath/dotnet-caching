using UiPath.Caching.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveGateSideTests(RedisContainerFixture fixture)
{
    [Fact]
    public async Task Wired_readers_share_the_clock_and_reject_a_generation_change()
    {
        var options = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicyAttested = true };
        await using var kit = await StateKit.StandaloneAsync(fixture, true, options);
        var ct = TestContext.Current.CancellationToken;
        using var views = MoveViews.Create(kit.Db, kit.Db, string.Empty);
        var caps = new SideCapabilities([], ScanMode.PerShard, false, [], []);
        var keys = new InstanceSide(views, RecordSide.Dst, kit.Names, caps, [kit.Names.LibraryPrefix]);
        var scanner = new MasterScanner(kit.Mux.GetServers, kit.Topology, kit.Db.Database, string.Empty, kit.Time, TimeSpan.Zero, attempts: 1);
        var inventory = new InstanceInventoryReader(scanner, keys, kit.Db, new InstanceKeyRegistration((_, _) => null), kit.Time);
        var generations = Substitute.For<IGenerationSource>();
        var first = new ServerGeneration("before", "replication");
        var second = new ServerGeneration("after", "replication");
        generations.ReadAsync(RecordSide.Dst, Arg.Any<CancellationToken>()).Returns(first, first, first, first, second);
        var adverts = Substitute.For<IAdvertSource>();
        var flag = 5;
        adverts.ReadAsync(ct).Returns(_ => Task.FromResult<IReadOnlyList<NodeAdvert>>([PlannerKit.Advert("node", fl: flag, group: kit.Group)]));
        var side = InstanceMoveGateSide.FromReaders(
            RecordSide.Dst,
            new ClaimStore(kit.Db, kit.Names.Claim(kit.Group), useScripts: true, serverVersion: fixture.ServerVersion),
            kit.Store,
            adverts,
            (_, _) => TimeSpan.Zero,
            inventory,
            generations,
            kit.Preflight,
            caps,
            first,
            primaryOnly: true);

        var readView = side.ReadView!;
        (await readView(kit.Group, ct)).Flag!.Confirmed.Should().Be(TimeSpan.Zero);
        kit.Time.Advance(TimeSpan.FromMinutes(3));
        (await readView(kit.Group, ct)).Flag!.Confirmed.Should().Be(TimeSpan.FromMinutes(3));
        flag = 4;
        _ = await readView(kit.Group, ct);
        flag = 5;
        (await readView(kit.Group, ct)).Flag!.Confirmed.Should().Be(TimeSpan.Zero);
        side.TimeProvider.Should().BeSameAs(kit.Time);
        var preflight = await side.ReadPreflight(ct);
        preflight.Memory.Should().ContainSingle().Which.At.Should().Be(kit.Time.GetUtcNow());
        preflight.Memory.Should().OnlyContain(sample => sample.Side == RecordSide.Dst);

        var (firstInventory, reused) = await side.Inventory(0, false, ct);
        reused.Should().BeFalse();
        firstInventory.ForeignSourceKeys.Should().BeEmpty();
        var refresh = () => side.Inventory(0, true, ct);
        await refresh.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("inventory_generation_changed");
    }
}
