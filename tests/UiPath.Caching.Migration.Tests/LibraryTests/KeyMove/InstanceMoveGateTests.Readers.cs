using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using ClusterLayout = UiPath.Caching.Migration.KeyMove.ClusterLayout;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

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
        var options = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicy = "noeviction" };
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
            return InstanceMoveGateSide.FromReaders(role, new ClaimStore(kit.Db, kit.Names.Claim("app"), true, fixture.ServerVersion), kit.Store, adverts, (_, _) => TimeSpan.FromDays(1), inventory, generations, kit.Preflight, caps, Generation, primaryOnly: true, preflightAdmin: admin, requiredReceivingStreams: [], readStartWait: (_, _) => Task.FromResult<InstanceDurabilityReading?>(Reading(role, kit.Time)))
                with
                {
                    Inventory = (_, _, _) => Task.FromResult((Inventory(), false)),
                    ReadPreflight = _ => Task.FromResult(Preflight(destination.Time.GetUtcNow(), role)),
                };
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    [Trait("Category", "Integration")]
    public async Task Start_refuses_an_unfinished_peer_state_only_under_the_connection_prefix(bool prefixed)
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
        var stateKey = prefixed ? (RedisKey)(prefix + (string?)names.State(Peer)) : names.State(Peer);
        using var views = MoveViews.Create(db.WithKeyPrefix(prefix), db, prefix);
        var side = new InstanceSide(views, RecordSide.Src, names, Caps() with { SlotEnforced = false }, [library]);
        var scanner = new MasterScanner(connection.GetServers, topology, db.Database, prefix, input.Time, TimeSpan.Zero, attempts: 1);
        var reader = new InstanceInventoryReader(scanner, side, db, new InstanceKeyRegistration((_, _) => null), input.Time);
        var generations = Substitute.For<IGenerationSource>();
        generations.ReadAsync(RecordSide.Src, Arg.Any<CancellationToken>()).Returns(Generation);
        var scripts = new MoveScripts(db, true, version);
        var source = input.Source with
        {
            Inventory = (budget, refresh, ct) => reader.ReadForGateAsync(generations, RecordSide.Src, budget, refresh, ct),
            ReadState = new StateStore(views.SourcePrefixed, names, scripts, null!, input.Time).ReadAsync,
        };
        try
        {
            var caches = StateRecord.EncodeCaches(["a"]);
            _ = await scripts.InitAsync(stateKey, caches, StateRecord.HashOfCaches(caches), 0, 1);
            var peer = StateRecord.Parse(await db.HashGetAllAsync(stateKey))!;
            var target = TwoServerKit.Target(peer, KeyMoveStates.Copying) with { NPop = 1 };
            (await scripts.TransitAsync(stateKey, StateExpectation.Holding(peer.Ep, peer.Id, 1), target)).Should().Be(MoveScripts.Written);

            var failures = await BackgroundInventory.GateSettledAsync(() => CheckAsync(input with { Source = source }), found => found, () => reader.GateInventoryFlight);
            failures.Any(failure => failure.Gate == "instance.other_groups" && failure.Reason == Peer).Should().Be(prefixed);
        }
        finally
        {
            await db.KeyDeleteAsync(stateKey);
        }
    }

    [Fact]
    [Trait("Category", "Integration")]
    public async Task A_start_over_real_scans_passes_twice_in_one_step_and_with_a_source_and_destination_that_ended_a_step_apart()
    {
        var connectionString = TwoServerFixture.Dst;
        Assert.SkipUnless(!string.IsNullOrWhiteSpace(connectionString), "Set TWO_SERVER_DST to the test destination.");
        await using var connection = await ConnectionMultiplexer.ConnectAsync(connectionString + ",allowAdmin=true,defaultDatabase=14");
        var db = connection.GetDatabase();
        var topology = new MultiplexerTopology(connection, string.Empty, true, connection.GetServers()[0].Version);
        var input = Ready();
        var time = (ManualTimeProvider)input.Time;
        using var views = MoveViews.Create(db, db, string.Empty);
        var generations = Substitute.For<IGenerationSource>();
        generations.ReadAsync(Arg.Any<RecordSide>(), Arg.Any<CancellationToken>()).Returns(Generation);
        var scans = new HeldScans();
        var source = Reader(RecordSide.Src);
        var destination = Reader(RecordSide.Dst);
        input = input with
        {
            Source = input.Source with { Inventory = (budget, request, ct) => source.ReadForGateAsync(generations, RecordSide.Src, budget, request, ct) },
            Destination = input.Destination with { Inventory = (budget, request, ct) => destination.ReadForGateAsync(generations, RecordSide.Dst, budget, request, ct) },
        };

        (await BackgroundInventory.GateSettledAsync(() => CheckAsync(input), found => found, () => source.GateInventoryFlight, () => destination.GateInventoryFlight)).Should().BeEmpty();
        (await CheckAsync(input)).Should().BeEmpty("the check before the claim and the bound gate read the same fresh scans in one step");

        time.Advance(InventoryMoverStatus.ReuseFor);
        var sourceOnly = () => source.ReadForGateAsync(generations, RecordSide.Src, input.Settings.ForeignSourceKeyListingMaxBytes, new(true, InPlaceAsBefore: true, UnclaimedAsBefore: true), Ct);

        // A scan that has just started is held until the gate has read it, so it is pending however fast the server answers.
        scans.Hold();
        (await sourceOnly.Should().ThrowAsync<InstanceEvidenceException>()).WithMessage(InstanceInventoryCache.Pending);
        scans.Release();
        await source.GateInventoryFlight;
        time.Advance(TimeSpan.FromSeconds(2));
        scans.Hold();
        (await CheckAsync(input)).Should().ContainSingle().Which.Should().Be(new GateFailure("instance.destination_empty", InstanceInventoryCache.Pending), "only the destination scan is stale");
        scans.Release();
        await destination.GateInventoryFlight;
        time.Advance(TimeSpan.FromSeconds(2));

        (await CheckAsync(input)).Should().BeEmpty("the source scan that ended a step before the destination's is still fresh");

        InstanceInventoryReader Reader(RecordSide role)
        {
            var library = $"twice-{role}-{Guid.NewGuid():N}:";
            var side = new InstanceSide(views, role, new MoveKeyNames(string.Empty, library, cluster: false), Caps() with { SlotEnforced = false }, [library]);
            var scanner = new MasterScanner(() => scans.Over(connection.GetServers()), topology, db.Database, string.Empty, input.Time, TimeSpan.Zero, attempts: 1);
            return new InstanceInventoryReader(scanner, side, db, new InstanceKeyRegistration((_, _) => null), input.Time);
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

            var failures = await BackgroundInventory.GateSettledAsync(() => CheckAsync(input with { Destination = destination }), found => found, () => reader.GateInventoryFlight);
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

    // A recheck reads the preflight while the writes of the group wait, so one side does not wait for the other.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_preflight_of_both_sides_is_read_at_the_same_time(bool copy)
    {
        var input = Ready();
        var destinationAsked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = input.Source with
        {
            ReadPreflight = async _ =>
            {
                await destinationAsked.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
                return Preflight(input.Time.GetUtcNow(), RecordSide.Src);
            },
        };
        var destination = input.Destination with
        {
            ReadPreflight = _ =>
            {
                destinationAsked.TrySetResult();
                return Task.FromResult(Preflight(input.Time.GetUtcNow(), RecordSide.Dst));
            },
        };

        var test = input with { Source = source, Destination = destination };
        (copy ? await CopyAsync(test) : await CheckAsync(test)).Should().BeEmpty();
    }

    [Fact]
    public async Task A_long_preflight_can_pass_with_fresh_adverts_and_readings()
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


    [Theory]
    [InlineData(false, 40, 100)]
    [InlineData(false, 100, 40)]
    [InlineData(true, 40, 100)]
    [InlineData(true, 100, 40)]
    public async Task Side_scans_that_outlast_the_reuse_window_and_end_apart_pass_within_their_walks(bool copy, int srcTakes, int dstTakes)
    {
        var prior = PlannerKit.State(KeyMoveStates.Preparing, claim: OwnToken);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 };
        var input = copy ? CopyInput(prior, prior) : Ready();
        var time = (ManualTimeProvider)input.Time;
        input = input with { Source = Walked(input.Source, TimeSpan.FromSeconds(srcTakes)), Destination = Walked(input.Destination, TimeSpan.FromSeconds(dstTakes)) };
        var step = TimeSpan.FromSeconds(2);
        // The start reads both sides in one check, so their walks overlap; the copy reads the destination once the source is in.
        var walks = TimeSpan.FromSeconds(copy ? srcTakes + dstTakes : Math.Max(srcTakes, dstTakes));
        var bound = (int)(walks / step) + 1;

        var steps = 0;
        var failures = await DecideAsync();
        while (failures.Count != 0 && steps < 400)
        {
            failures.Should().OnlyContain(failure => failure.Reason == InstanceInventoryCache.Pending, "only the scans hold the gate");
            time.Advance(step);
            steps++;
            failures = await DecideAsync();
        }

        steps.Should().BeLessThanOrEqualTo(bound, "a side's scan stays usable while the other side's runs");

        async Task<IReadOnlyList<GateFailure>> DecideAsync() => copy
            ? (await InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target)).Failures
            : await CheckAsync(input);
    }

    [Fact]
    public async Task A_copy_holds_a_destination_scan_while_the_source_scan_begun_within_the_window_of_its_end_walks()
    {
        var prior = PlannerKit.State(KeyMoveStates.Preparing, claim: OwnToken);
        var target = TwoServerKit.Target(prior, KeyMoveStates.Copying) with { NPop = 1 };
        var input = CopyInput(prior, prior);
        var time = (ManualTimeProvider)input.Time;
        var srcTakes = TimeSpan.FromSeconds(40);
        input = input with { Source = Walked(input.Source, srcTakes), Destination = Walked(input.Destination, TimeSpan.FromSeconds(30)) };
        var step = TimeSpan.FromSeconds(2);

        // The destination walks from 0 s to 30 s, the source from 50 s to 90 s: at 90 s the destination is a window old.
        await StartAsync(input.Destination, new(Refresh: true, input.Start.State.Identity, Allowed: await input.AllowedRecords!.ReadAsync(Group, Ct)));
        time.Advance(TimeSpan.FromSeconds(30));
        time.Advance(TimeSpan.FromSeconds(20));
        await StartAsync(input.Source, new(false, Allowed: await input.AllowedRecords!.ReadAsync(Group, Ct)));
        var steps = 0;
        var failures = await DecideAsync();
        while (failures.Count != 0 && steps < 400)
        {
            failures.Should().OnlyContain(failure => failure.Reason == InstanceInventoryCache.Pending, "only the scans hold the gate");
            time.Advance(step);
            steps++;
            failures = await DecideAsync();
        }

        steps.Should().BeLessThanOrEqualTo((int)(srcTakes / step) + 1, "the destination scan is held while the source scan walks, not scanned again after it");

        async Task<IReadOnlyList<GateFailure>> DecideAsync() => (await InstanceMoveGates.BeforeCopyAsync(input, PlannerKit.Defaults, Ct, target)).Failures;

        static async Task StartAsync(InstanceMoveGateSide side, GateInventoryRead request) =>
            await side.Invoking(started => started.Inventory(null, request, Ct)).Should().ThrowAsync<InstanceEvidenceException>().WithMessage(InstanceInventoryCache.Pending);
    }

    // A side whose scan walks for a while on the test clock.
    private static InstanceMoveGateSide Walked(InstanceMoveGateSide side, TimeSpan takes)
    {
        var cache = new InstanceInventoryCache(side.TimeProvider);
        var layout = new ClusterLayout([new MasterLayout(new System.Net.DnsEndPoint("primary", 6379), [new SlotRange(0, HashSlot.Count - 1)], 0)]);
        return side with
        {
            Inventory = (budget, request, ct) => cache.ReadAsync(Generation, layout, budget, request, WalkAsync, ct),
            InventorySpan = () => cache.Span,
        };

        async Task<InstanceInventory> WalkAsync(CancellationToken token)
        {
            // Completes inside the clock's advance, so the scan has ended once the advance returns.
            var walked = new TaskCompletionSource();
            using var timer = side.TimeProvider.CreateTimer(_ => walked.TrySetResult(), null, takes, Timeout.InfiniteTimeSpan);
            using var cancel = token.Register(() => walked.TrySetCanceled(token));
            await walked.Task.ConfigureAwait(false);
            return Inventory();
        }
    }

    // Holds every SCAN of the servers it wraps until it is released, so a scan a test has just started is still running when the gate reads it.
    private sealed class HeldScans
    {
        private volatile TaskCompletionSource _released = Released();

        public void Hold() => _released = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Release() => _released.TrySetResult();

        public IEnumerable<IServer> Over(IEnumerable<IServer> servers) => servers.Select(server => InterceptingProxy.Wrap(server, (method, args) =>
            method.Name == nameof(IServer.ExecuteAsync) && args is [_, "SCAN", ..] ? ScanAsync(_released.Task, method, server, args) : InterceptingProxy.Proceed));

        private static async Task<RedisResult> ScanAsync(Task released, System.Reflection.MethodInfo scan, IServer server, object?[] args)
        {
            await released;
            return await (Task<RedisResult>)scan.Invoke(server, args)!;
        }

        private static TaskCompletionSource Released()
        {
            var released = new TaskCompletionSource();
            released.SetResult();
            return released;
        }
    }
}
