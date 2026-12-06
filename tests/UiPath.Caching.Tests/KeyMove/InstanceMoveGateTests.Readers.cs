using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests.KeyMove;

public sealed partial class InstanceMoveGateTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    [Trait("Category", "Integration")]
    public async Task Gates_read_the_current_instance_state_on_the_destination_even_when_source_has_no_state(bool copy)
    {
        await using var fixture = new RedisContainerFixture();
        await fixture.InitializeAsync();
        var options = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicyAttested = true };
        await using var source = await StateKit.StandaloneAsync(fixture, true, options, connectionString: fixture.ConnectionString + ",defaultDatabase=12");
        await using var destination = await StateKit.StandaloneAsync(fixture, true, options, connectionString: fixture.ConnectionString + ",defaultDatabase=13");
        var group = destination.Group;
        var state = await destination.InitAsync("a");
        (await source.Store.ReadAsync(group, Ct)).Should().BeNull();
        using var views = MoveViews.Create(source.Db, destination.Db, string.Empty);
        var caps = Caps() with { SlotEnforced = false };
        var placement = new MovePlacement(views, "app", StateKit.Library, caps, caps, dstCluster: false);
        placement.State(group).Db.Database.Should().Be(destination.Db.Database);
        var adverts = Substitute.For<IAdvertSource>();
        var advert = PlannerKit.Advert("node", acks: state, group: group);
        var tokens = new[]
        {
            InstanceMoveRegistrationEvidence.OldLibraryRemoved,
            InstanceMoveRegistrationEvidence.SlotIndependent,
            InstanceMoveRegistrationEvidence.ReadsBoth(group, state),
            InstanceMoveRegistrationEvidence.ReceivingGroupsReady(group, state),
        };
        adverts.ReadAsync(Ct).Returns(Task.FromResult<IReadOnlyList<NodeAdvert>>([advert with { Tokens = [.. advert.Tokens, .. tokens] }]));
        var generations = Substitute.For<IGenerationSource>();
        generations.ReadAsync(Arg.Any<RecordSide>(), Arg.Any<CancellationToken>()).Returns(Generation);
        await using var admin = await SettledConnections.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        var baseline = Ready();
        var input = baseline with
        {
            Start = baseline.Start with { Group = group, State = state, ViewStable = TimeSpan.FromDays(1) },
            Source = Wire(source, RecordSide.Src) with { ReadClaim = baseline.Source.ReadClaim },
            Destination = Wire(destination, RecordSide.Dst) with { ReadClaim = baseline.Destination.ReadClaim },
            Caches = [new InstanceMoveCacheRequirements("a", Streams: true)],
            Time = destination.Time,
        };

        var failures = copy ? await CopyAsync(input) : await CheckAsync(input);
        failures.Should().BeEmpty();

        InstanceMoveGateSide Wire(StateKit kit, RecordSide role)
        {
            var scanner = new MasterScanner(kit.Mux.GetServers, kit.Topology, kit.Db.Database, string.Empty, destination.Time, TimeSpan.Zero);
            var side = new InstanceSide(views, role, kit.Names, caps, [StateKit.Library]);
            var inventory = new InstanceInventoryReader(scanner, side, kit.Db, new InstanceKeyRegistration((_, _) => null), destination.Time);
            return InstanceMoveGateSide.FromReaders(role, new ClaimStore(kit.Db, kit.Names.Claim("app"), true, fixture.ServerVersion), kit.Store, adverts, (_, _) => TimeSpan.FromDays(1), inventory, generations, kit.Preflight, caps, Generation, primaryOnly: true, preflightAdmin: admin, requiredReceivingStreams: [])
                with
                {
                    Inventory = (_, _, _) => Task.FromResult((Inventory(), false)),
                    ReadPreflight = _ => Task.FromResult(Preflight(destination.Time.GetUtcNow(), role)),
                };
        }
    }

    [Fact]
    [Trait("Category", "Integration")]
    public async Task Start_refuses_a_peer_whose_legacy_state_is_on_the_raw_source_database()
    {
        var connectionString = TwoServerFixture.Src;
        Assert.SkipUnless(!string.IsNullOrWhiteSpace(connectionString), "Set TWO_SERVER_SRC to the test source.");
        await using var connection = await ConnectionMultiplexer.ConnectAsync(connectionString + ",allowAdmin=true,defaultDatabase=14");
        var db = connection.GetDatabase();
        var version = connection.GetServers()[0].Version;
        var topology = new MultiplexerTopology(connection, string.Empty, true, version);
        var input = Ready();
        const string prefix = "{legacy}:";
        var library = $"peer-{Guid.NewGuid():N}:";
        var names = new MoveKeyNames(prefix, library, cluster: false);
        var stateKey = names.State(Peer);
        using var views = MoveViews.Create(db.WithKeyPrefix(prefix), db, prefix);
        var side = new InstanceSide(views, RecordSide.Src, names, Caps() with { SlotEnforced = false }, [library]);
        var scanner = new MasterScanner(connection.GetServers, topology, db.Database, prefix, input.Time, TimeSpan.Zero, attempts: 1);
        var reader = new InstanceInventoryReader(scanner, side, db, new InstanceKeyRegistration((_, _) => null), input.Time);
        var generations = Substitute.For<IGenerationSource>();
        generations.ReadAsync(RecordSide.Src, Arg.Any<CancellationToken>()).Returns(Generation);
        var source = input.Source with
        {
            Inventory = (budget, refresh, ct) => reader.ReadForGateAsync(generations, RecordSide.Src, budget, refresh, ct),
            ReadRawPeerState = reader.ReadRawStateAsync,
        };
        var scripts = new MoveScripts(db, true, version);
        try
        {
            var caches = StateRecord.EncodeCaches(["a"]);
            _ = await scripts.InitAsync(stateKey, caches, StateRecord.HashOfCaches(caches), 0, 1);
            var peer = StateRecord.Parse(await db.HashGetAllAsync(stateKey))!;
            var target = TwoServerKit.Target(peer, KeyMoveStates.Copying) with { NPop = 1 };
            (await scripts.TransitAsync(stateKey, StateExpectation.Holding(peer.Ep, peer.Id, 1), target)).Should().Be(MoveScripts.Written);

            (await CheckAsync(input with { Source = source })).Should().Contain(failure => failure.Gate == "instance.other_groups" && failure.Reason == Peer);
        }
        finally
        {
            await db.KeyDeleteAsync(stateKey);
        }
    }

    [Theory]
    [InlineData("foreign", true)]
    [InlineData("unrelated-control", true)]
    [InlineData("own-state", false)]
    [InlineData("own-lease", false)]
    [Trait("Category", "Integration")]
    public async Task Start_admits_only_needed_destination_control_plane_records(string kind, bool blocked)
    {
        var connectionString = TwoServerFixture.Dst;
        Assert.SkipUnless(!string.IsNullOrWhiteSpace(connectionString), "Set TWO_SERVER_DST to the test destination.");
        await using var connection = await ConnectionMultiplexer.ConnectAsync(connectionString + ",allowAdmin=true,defaultDatabase=14");
        var db = connection.GetDatabase();
        var version = connection.GetServers()[0].Version;
        var topology = new MultiplexerTopology(connection, string.Empty, true, version);
        var input = Ready();
        var library = $"destination-{Guid.NewGuid():N}:";
        var names = new MoveKeyNames(string.Empty, library, cluster: false);
        using var views = MoveViews.Create(db, db, string.Empty);
        var side = new InstanceSide(views, RecordSide.Dst, names, Caps() with { SlotEnforced = false }, [library]);
        var scanner = new MasterScanner(connection.GetServers, topology, db.Database, string.Empty, input.Time, TimeSpan.Zero, attempts: 1);
        var reader = new InstanceInventoryReader(scanner, side, db, new InstanceKeyRegistration((_, _) => null), input.Time);
        var generations = Substitute.For<IGenerationSource>();
        generations.ReadAsync(RecordSide.Dst, Arg.Any<CancellationToken>()).Returns(Generation);
        var destination = input.Destination with
        {
            Inventory = (budget, refresh, ct) => reader.ReadForGateAsync(generations, RecordSide.Dst, budget, refresh, ct),
        };
        RedisKey key = kind switch
        {
            "own-state" => names.State(Group),
            "own-lease" => names.Lead(Group),
            "unrelated-control" => names.DryRun(Group),
            _ => $"unrelated-{Guid.NewGuid():N}",
        };
        try
        {
            if (kind == "own-state")
            {
                await db.HashSetAsync(key, "st", KeyMoveStates.Off);
            }
            else
            {
                await db.StringSetAsync(key, "value");
            }

            var failures = await CheckAsync(input with { Destination = destination });
            failures.Any(failure => failure.Gate == "instance.destination_empty").Should().Be(blocked);
        }
        finally
        {
            await db.KeyDeleteAsync(key);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Decisions_reject_a_source_failover_during_the_final_destination_generation_read(bool copy)
    {
        var input = Ready();
        var changed = false;
        var reads = 0;
        var src = input.Source with { ReadGeneration = _ => Task.FromResult<ServerGeneration?>(changed ? Generation with { RunId = "promoted" } : Generation) };
        var dst = input.Destination with
        {
            ReadGeneration = _ =>
            {
                changed |= ++reads == (copy ? 2 : 3);
                return Task.FromResult<ServerGeneration?>(Generation);
            },
        };

        var test = input with { Source = src, Destination = dst };
        var failures = copy ? await CopyAsync(test) : await CheckAsync(test);
        failures.Should().Contain(failure => failure.Reason == "src:generation_changed");
    }

    [Fact]
    public async Task A_long_preflight_can_pass_with_fresh_adverts_and_memory()
    {
        var input = Ready();
        var destination = input.Destination with
        {
            ReadPreflight = _ =>
            {
                ((ManualTimeProvider)input.Time).Advance(TimeSpan.FromSeconds(7));
                return Task.FromResult(Preflight(input.Time.GetUtcNow(), RecordSide.Dst));
            },
        };

        (await CheckAsync(input with { Destination = destination })).Should().BeEmpty();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Copy_and_close_reject_disagreeing_clocks(bool copy)
    {
        var input = Ready();
        var invalid = input with { Source = input.Source with { TimeProvider = new ManualTimeProvider(input.Time.GetUtcNow()) } };
        var failures = copy ? await CopyAsync(invalid) : await InstanceMoveGates.CloseInventoryAsync(invalid, Ct);
        failures.Should().Contain(failure => failure.Reason == "inconsistent_time_provider");
    }


}
