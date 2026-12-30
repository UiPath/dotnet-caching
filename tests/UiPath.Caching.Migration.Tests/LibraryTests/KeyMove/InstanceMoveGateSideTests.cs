using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveGateSideTests(RedisContainerFixture fixture)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_failed_read_of_the_side_adverts_starts_its_membership_view_over(bool closeFlags)
    {
        var ct = TestContext.Current.CancellationToken;
        var options = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicy = "noeviction" };
        await using var kit = await StateKit.StandaloneAsync(fixture, true, options);
        using var views = MoveViews.Create(kit.Db, kit.Db, string.Empty);
        var caps = new SideCapabilities([], ScanMode.PerShard, false, [], []);
        var keys = new InstanceSide(views, RecordSide.Src, kit.Names, caps, [kit.Names.LibraryPrefix]);
        var scanner = new MasterScanner(kit.Mux.GetServers, kit.Topology, kit.Db.Database, string.Empty, kit.Time, TimeSpan.Zero, attempts: 1);
        var inventory = new InstanceInventoryReader(scanner, keys, kit.Db, new InstanceKeyRegistration((_, _) => null), kit.Time);
        var adverts = Substitute.For<IAdvertSource>();
        adverts.ReadAsync(ct).Returns(Task.FromException<IReadOnlyList<NodeAdvert>>(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "the node list is down")));
        await using var admin = await SettledConnections.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        var forgotten = new List<string>();
        var side = InstanceMoveGateSide.FromReaders(
            RecordSide.Src,
            new ClaimStore(kit.Db, kit.Names.Claim(kit.Group), useScripts: true, serverVersion: fixture.ServerVersion),
            kit.Store,
            adverts,
            (_, _) => TimeSpan.Zero,
            inventory,
            Substitute.For<IGenerationSource>(),
            kit.Preflight,
            caps,
            new ServerGeneration("run", "replication"),
            primaryOnly: true,
            preflightAdmin: admin,
            requiredReceivingStreams: [],
            forgetMembership: forgotten.Add);

        if (closeFlags)
        {
            await side.ObserveCloseFlags!(kit.Group, ct);
        }
        else
        {
            await side.ReadView!.Invoking(read => read(kit.Group, ct)).Should().ThrowAsync<RedisConnectionException>();
        }

        forgotten.Should().Equal(kit.Group);
    }

    [Fact]
    public async Task A_successful_close_sampler_read_feeds_the_membership_view_as_well_as_the_flags()
    {
        var ct = TestContext.Current.CancellationToken;
        var options = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicy = "noeviction" };
        await using var kit = await StateKit.StandaloneAsync(fixture, true, options);
        using var views = MoveViews.Create(kit.Db, kit.Db, string.Empty);
        var caps = new SideCapabilities([], ScanMode.PerShard, false, [], []);
        var keys = new InstanceSide(views, RecordSide.Src, kit.Names, caps, [kit.Names.LibraryPrefix]);
        var scanner = new MasterScanner(kit.Mux.GetServers, kit.Topology, kit.Db.Database, string.Empty, kit.Time, TimeSpan.Zero, attempts: 1);
        var inventory = new InstanceInventoryReader(scanner, keys, kit.Db, new InstanceKeyRegistration((_, _) => null), kit.Time);
        var fleet = new[] { PlannerKit.Advert("node", group: kit.Group), PlannerKit.Advert("joined", group: kit.Group) };
        var adverts = Substitute.For<IAdvertSource>();
        adverts.ReadAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult<IReadOnlyList<NodeAdvert>>(fleet));
        await using var admin = await SettledConnections.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        var observed = new List<(string Group, int Nodes)>();
        var side = InstanceMoveGateSide.FromReaders(
            RecordSide.Src,
            new ClaimStore(kit.Db, kit.Names.Claim(kit.Group), useScripts: true, serverVersion: fixture.ServerVersion),
            kit.Store,
            adverts,
            (group, nodes) =>
            {
                observed.Add((group, nodes.Count));
                return TimeSpan.Zero;
            },
            inventory,
            Substitute.For<IGenerationSource>(),
            kit.Preflight,
            caps,
            new ServerGeneration("run", "replication"),
            primaryOnly: true,
            preflightAdmin: admin,
            requiredReceivingStreams: []);

        await side.ObserveCloseFlags!(kit.Group, ct);

        observed.Should().Equal([(kit.Group, 2)]);
    }

    [Fact]
    public async Task A_cancelled_sampler_read_of_an_unchanged_fleet_keeps_its_window_and_the_gate_passes_it()
    {
        var ct = TestContext.Current.CancellationToken;
        var options = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicy = "noeviction" };
        await using var kit = await StateKit.StandaloneAsync(fixture, true, options);
        using var views = MoveViews.Create(kit.Db, kit.Db, string.Empty);
        var caps = new SideCapabilities([], ScanMode.PerShard, false, [], []);
        var keys = new InstanceSide(views, RecordSide.Src, kit.Names, caps, [kit.Names.LibraryPrefix]);
        var scanner = new MasterScanner(kit.Mux.GetServers, kit.Topology, kit.Db.Database, string.Empty, kit.Time, TimeSpan.Zero, attempts: 1);
        var inventory = new InstanceInventoryReader(scanner, keys, kit.Db, new InstanceKeyRegistration((_, _) => null), kit.Time);
        var fleet = new[] { PlannerKit.Advert("node", group: kit.Group) };
        var adverts = Substitute.For<IAdvertSource>();
        adverts.ReadAsync(Arg.Any<CancellationToken>()).Returns(call => call.Arg<CancellationToken>().IsCancellationRequested
            ? Task.FromCanceled<IReadOnlyList<NodeAdvert>>(call.Arg<CancellationToken>())
            : Task.FromResult<IReadOnlyList<NodeAdvert>>(fleet));
        await using var admin = await SettledConnections.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        var gateOptions = new StageDriverOptions();
        var stability = new SideViewStability(kit.Time, gateOptions.AdvertFresh);
        var side = InstanceMoveGateSide.FromReaders(
            RecordSide.Src,
            new ClaimStore(kit.Db, kit.Names.Claim(kit.Group), useScripts: true, serverVersion: fixture.ServerVersion),
            kit.Store,
            adverts,
            stability.Observer(RecordSide.Src),
            inventory,
            Substitute.For<IGenerationSource>(),
            kit.Preflight,
            caps,
            new ServerGeneration("run", "replication"),
            primaryOnly: true,
            preflightAdmin: admin,
            requiredReceivingStreams: [],
            options: gateOptions,
            forgetMembership: stability.Forgetter(RecordSide.Src));

        // The leader samples the fleet while its adverts keep renewing, so the window runs without a lapse.
        _ = await side.ReadView!(kit.Group, ct);
        var step = gateOptions.AdvertFresh / 2;
        for (var sampled = TimeSpan.Zero; sampled < gateOptions.RequiredNodeListStability; sampled += step)
        {
            kit.Time.Advance(step);
            _ = await side.ReadView(kit.Group, ct);
        }
        // The inventory ended while a sampler read was in flight, so the read is cancelled.
        using var ended = new CancellationTokenSource();
        await ended.CancelAsync();
        await side.ObserveCloseFlags!.Invoking(observe => observe(kit.Group, ended.Token)).Should().ThrowAsync<OperationCanceledException>();
        var view = await side.ReadView(kit.Group, ct);

        view.StableFor.Should().Be(gateOptions.RequiredNodeListStability, "a cancelled read is not a failed one");
        StartGates.NodeListReason(view.Adverts, view.StableFor, gateOptions).Should().BeNull();
    }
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
        preflight.Primaries.Should().ContainSingle().Which.At.Should().Be(kit.Time.GetUtcNow());
        preflight.Primaries.Should().OnlyContain(sample => sample.Side == role);
        (await side.ReadPreflight(ct)).Primaries.Should().ContainSingle();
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
