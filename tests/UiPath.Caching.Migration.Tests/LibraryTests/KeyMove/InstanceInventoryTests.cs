using System.Collections.Concurrent;
using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using ClusterLayout = UiPath.Caching.Migration.KeyMove.ClusterLayout;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Whole-server inventories need a stable set of populated databases during the read.
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class InstanceInventoryCollection : ICollectionFixture<RedisContainerFixture>
{
    public const string Name = "InstanceInventory";
}

[Collection(InstanceInventoryCollection.Name)]
[Trait("Category", "Integration")]
public sealed class InstanceInventoryTests(RedisContainerFixture fixture)
{
    private const long DefaultBudget = InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Inventory_preserves_binary_foreign_source_keys_and_counts_the_destination_slot()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var db = environment.Db;
        var library = environment.KeyPrefix;
        const string prefix = "{old}:";
        const string group = "another";
        var names = new MoveKeyNames(prefix, library, cluster: false);
        using var views = MoveViews.Create(db.WithKeyPrefix(prefix), db, prefix);
        var side = new InstanceSide(views, RecordSide.Src, names, new SideCapabilities([], ScanMode.PerShard, false, [], []), [library]);
        var logical = library + "s:{native}:key";
        var key = side.ToPhysical(logical);
        var state = side.ToPhysical(names.State(group).ToString());
        RedisKey foreign = (byte[])[.. System.Text.Encoding.UTF8.GetBytes(prefix + library), 0xFF];
        var old = side.ToPhysical(library + "s:legacy");
        var scan = new InstanceInventoryReader(Scanner(environment), side, db, new InstanceKeyRegistration((name, _) => name == logical ? "a" : null), TestTime());

        try
        {
            await db.StringSetAsync(key, "json");
            await db.StringSetAsync(old, "old layout");
            await db.StringSetAsync(foreign, "other");
            await db.HashSetAsync(state, "st", "S3");

            var inventory = await scan.ReadAsync(DefaultBudget, Ct);

            inventory.Movable.Should().Be(1);
            inventory.Residue.Should().Contain("a", 1);
            inventory.Invalid.Should().Be(1);
            inventory.ForeignSourceKeys.Should().Contain(Convert.ToHexString(((byte[]?)foreign)!)).And.NotContain(Convert.ToHexString(((byte[]?)state)!));
            inventory.StateGroups.Should().Contain(group);
            inventory.SlotKeys.Keys.Should().Equal(HashSlot.Of(logical)).And.NotContain(HashSlot.Of(key.ToString()));
            inventory.SlotKeys.Values.Single().Should().BePositive();
            (await db.StringGetAsync(key)).Should().Be((RedisValue)"json");
            (await db.StringGetAsync(old)).Should().Be((RedisValue)"old layout");
            (await db.StringGetAsync(foreign)).Should().Be((RedisValue)"other");
        }
        finally
        {
            await db.KeyDeleteAsync([key, state, foreign, old]);
        }
    }

    // The records of an in-place move are under the connection prefix; the same names outside it are another application's.
    [Theory]
    [InlineData(":dry", "hash", true)]
    [InlineData(":dry:rev", "hash", true)]
    [InlineData(":vers:c", "zset", true)]
    [InlineData(":vers-anchor:c", "hash", true)]
    [InlineData(":vers-seed:c", "string", true)]
    [InlineData(":dry", "hash", false)]
    [InlineData(":vers:c", "zset", false)]
    public async Task A_move_record_on_the_source_is_a_library_record_only_under_the_connection_prefix(string suffix, string type, bool prefixed)
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var library = environment.KeyPrefix;
        const string connection = "{app}:";
        RedisKey key = $"{(prefixed ? connection : string.Empty)}{library}mg:{{grp}}{suffix}";
        var database = environment.Db.Database;
        using var views = MoveViews.Create(environment.Db.WithKeyPrefix(connection), environment.Db, connection);
        var side = new InstanceSide(views, RecordSide.Src, new MoveKeyNames(connection, library, cluster: false), new SideCapabilities([], ScanMode.PerShard, false, [], []), [library]);
        var role = RedisResult.Create([RedisResult.Create((RedisValue)"master"), RedisResult.Create((RedisValue)0), RedisResult.Create(Array.Empty<RedisResult>())]);
        var scanner = Scanner(environment, [[key]], new Dictionary<RedisKey, string> { [key] = type }, populatedDatabases: [database], primaryRole: role);
        var inventory = new InstanceInventoryReader(scanner, side, environment.Db, new InstanceKeyRegistration((_, _) => null), TestTime(), dependencyServers: () => []);

        var report = await inventory.ReadDependenciesAsync(DefaultBudget, Ct);

        report.ForeignSourceKeys.Contains(new InstanceForeignSourceKey(database, Convert.ToHexString(((byte[]?)key)!))).Should().Be(!prefixed);
        report.Counts.GetValueOrDefault(InstanceKeyClass.Control).Should().Be(prefixed ? 1 : 0);
    }

    [Fact]
    public async Task The_dependency_inventory_lists_the_accepted_foreign_keys()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        const string connection = "{app}:";
        RedisKey key = connection + "2.0.0_a";
        // The expiry is read from the server itself, so the key has to be there.
        await environment.Mux.GetDatabase().StringSetAsync(key, "old", TimeSpan.FromHours(1));
        var database = environment.Db.Database;
        using var views = MoveViews.Create(environment.Db.WithKeyPrefix(connection), environment.Db, connection);
        var side = new InstanceSide(views, RecordSide.Src, new MoveKeyNames(connection, environment.KeyPrefix, cluster: false), new SideCapabilities([], ScanMode.PerShard, false, [], []), [environment.KeyPrefix]);
        var role = RedisResult.Create([RedisResult.Create((RedisValue)"master"), RedisResult.Create((RedisValue)0), RedisResult.Create(Array.Empty<RedisResult>())]);
        var scanner = Scanner(environment, [[key]], new Dictionary<RedisKey, string> { [key] = "string" }, populatedDatabases: [database], primaryRole: role);
        var registration = new InstanceKeyRegistration((_, _) => null, FinalScanPatterns: [], AcceptForeignKeys: true);

        var report = await new InstanceInventoryReader(scanner, side, environment.Db, registration, TestTime(), dependencyServers: () => []).ReadDependenciesAsync(DefaultBudget, Ct);

        report.Counts.GetValueOrDefault(InstanceKeyClass.ForeignLeftover).Should().Be(1);
        report.ForeignSourceKeys.Should().Contain(new InstanceForeignSourceKey(database, Convert.ToHexString(((byte[]?)key)!)), "a key left on the source is lost when the source is retired");
    }

    [Fact]
    public async Task A_hash_tagged_foreign_key_is_accepted_from_a_real_server_with_its_expiry_read()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var connection = $"wrapped-{Guid.NewGuid():N}:";
        RedisKey expiring = "{" + connection + "2.0.0_a}";
        RedisKey kept = "{" + connection + "2.0.0_b}";
        var server = environment.Mux.GetDatabase();
        using var views = MoveViews.Create(environment.Db.WithKeyPrefix(connection), environment.Db, connection);
        var side = new InstanceSide(views, RecordSide.Src, new MoveKeyNames(connection, environment.KeyPrefix, cluster: false), new SideCapabilities([], ScanMode.PerShard, false, [], []), [environment.KeyPrefix]);
        var registration = new InstanceKeyRegistration((_, _) => null, FinalScanPatterns: [], AcceptForeignKeys: true);
        try
        {
            await server.StringSetAsync(expiring, "old", TimeSpan.FromHours(1));
            await server.StringSetAsync(kept, "old");

            var inventory = await new InstanceInventoryReader(Scanner(environment), side, environment.Db, registration, TestTime()).ReadAsync(DefaultBudget, Ct);

            (inventory.ForeignLeftovers.Count, inventory.ForeignLeftovers.NoTtl).Should().Be((2L, 1L));
            inventory.ForeignSourceKeys.Should().BeEmpty();
        }
        finally
        {
            await server.KeyDeleteAsync([expiring, kept]);
        }
    }

    [Theory]
    [InlineData(":vers:c", "zset", "")]
    [InlineData(":vers-anchor:c", "hash", "{app}:")]
    [InlineData(":vers-seed:c", "string", "{app}:")]
    [InlineData(":dry", "hash", "{app}:")]
    [InlineData(":dry:rev", "hash", "")]
    [InlineData(":vers:tokens", "zset", "")]
    [InlineData(":vers:contract", "zset", "{app}:")]
    public async Task A_move_record_with_an_invalid_group_on_the_source_is_invalid(string suffix, string type, string connection)
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        RedisKey key = $"{connection}{environment.KeyPrefix}mg:{{a b}}{suffix}";
        using var views = MoveViews.Create(connection.Length == 0 ? environment.Db : environment.Db.WithKeyPrefix(connection), environment.Db, connection);
        var side = new InstanceSide(views, RecordSide.Src, new MoveKeyNames(connection, environment.KeyPrefix, cluster: false), new SideCapabilities([], ScanMode.PerShard, false, [], []), [environment.KeyPrefix]);
        var scanner = Scanner(environment, [[key]], new Dictionary<RedisKey, string> { [key] = type });
        var inventory = new InstanceInventoryReader(scanner, side, environment.Db, new InstanceKeyRegistration((_, _) => null), TestTime());

        var read = await inventory.ReadAsync(DefaultBudget, Ct);

        read.Invalid.Should().Be(1);
        read.ForeignSourceKeys.Should().BeEmpty();
    }

    [Fact]
    public async Task Dependency_inventory_distinguishes_databases_and_retains_each_foreign_source_key_once()
    {
        var ownName = $"instance-inventory-own-{Guid.NewGuid():N}";
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true, clientName: ownName);
        var clientName = $"instance-inventory-{Guid.NewGuid():N}";
        await using var consumer = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString + ",name=" + clientName);
        await consumer.GetSubscriber().SubscribeAsync(RedisChannel.Literal("inventory-consumer"), (_, _) => { });
        await environment.Mux.GetSubscriber().SubscribeAsync(RedisChannel.Literal("inventory-own"), (_, _) => { });
        var other = environment.Mux.GetDatabase(5);
        var another = environment.Mux.GetDatabase(6);
        var key = environment.Make("foreign");
        var library = environment.KeyPrefix;
        using var views = MoveViews.Create(environment.Db, environment.Db, string.Empty);
        var side = new InstanceSide(views, RecordSide.Src, new MoveKeyNames(string.Empty, library, cluster: false), new SideCapabilities([], ScanMode.PerShard, false, [], []), [library]);
        // The simulated database pages belong to a standalone primary with an empty replica node list.
        var role = RedisResult.Create([RedisResult.Create((RedisValue)"master"), RedisResult.Create((RedisValue)0), RedisResult.Create(Array.Empty<RedisResult>())]);
        var scanner = Scanner(environment, [[key], [key]], populatedDatabases: [5, 6], primaryRole: role);
        var registration = new InstanceKeyRegistration((logical, _) => logical == key.ToString() ? "a" : null);
        var inventory = new InstanceInventoryReader(scanner, side, environment.Db, registration, TestTime(), dependencyServers: () => []);

        try
        {
            await other.StringSetAsync(key, "foreign");
            await another.StringSetAsync(key, "foreign");
            var bytesPerKey = 128 + (4 * ((byte[]?)key)!.Length);
            var report = await inventory.ReadDependenciesAsync(2 * bytesPerKey, Ct);

            var physical = Convert.ToHexString(((byte[]?)key)!);
            report.ForeignSourceKeys.Should().BeEquivalentTo([new InstanceForeignSourceKey(5, physical), new InstanceForeignSourceKey(6, physical)]);
            report.Counts.Should().Contain(InstanceKeyClass.ForeignSource, 4);
            report.RedisTypes.Should().Contain(RedisType.String, 4);
            var entry = new InstanceForeignSourceKey(5, physical);
            report.Clients.Should().Contain(client => client.InventoryConnection);
            var dependent = report.Clients.First(client => client.Client.Name == clientName && client.ConsumesSource);
            report.Blocking([], []).Should().Contain(dependent.Identity);
            // This injected inspector uses the existing interactive connection. Its subscription is a separate client.
            report.Clients.Should().Contain(client => client.Client.ClientType == ClientType.PubSub && client.Client.Name == ownName);
            var named = report.Clients.Where(client => client.Client.Name == ownName || client.Client.Name == clientName).ToArray();
            report.Blocking([], []).Where(blocker => named.Any(client => client.Identity == blocker))
                .Should().BeEquivalentTo(named.Where(client => !client.InventoryConnection && client.ConsumesSource).Select(client => client.Identity));
            report.Blocking([], [dependent.Identity]).Should().NotContain(dependent.Identity);
            report.Blocking([], []).Should().Contain(entry.ToString());
            report.Blocking([entry], []).Should().NotContain(entry.ToString());
        }
        finally
        {
            await other.KeyDeleteAsync(key);
            await another.KeyDeleteAsync(key);
        }
    }

    [Fact]
    public async Task Dependency_inventory_does_not_exempt_subscriptions_with_the_same_client_name()
    {
        var sharedName = $"instance-inventory-twin-{Guid.NewGuid():N}";
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true, clientName: sharedName);
        await using var twin = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString + ",name=" + sharedName);
        await twin.GetSubscriber().SubscribeAsync(RedisChannel.Literal("inventory-twin"), (_, _) => { });
        await environment.Mux.GetSubscriber().SubscribeAsync(RedisChannel.Literal("inventory-own"), (_, _) => { });
        var real = environment.Mux.GetServers().Single(server => !server.IsReplica);
        var role = RedisResult.Create([RedisResult.Create((RedisValue)"master"), RedisResult.Create((RedisValue)0), RedisResult.Create(Array.Empty<RedisResult>())]);
        var primary = InterceptingProxy.Wrap(real, (method, args) => method.Name == nameof(IServer.ExecuteAsync) && args[0] is "ROLE" ? Task.FromResult(role) : InterceptingProxy.Proceed);
        var layout = new ClusterLayout([new MasterLayout(real.EndPoint, [new SlotRange(0, HashSlot.Count - 1)], 0)], replicaEndpoints: []);

        var clients = await InstanceDependencyClients.ReadAsync([primary], layout, [primary], Ct);

        var subscriptions = clients.Where(client => client.Client.ClientType == ClientType.PubSub && client.Client.Name == sharedName).ToArray();
        subscriptions.Should().HaveCount(2);
        subscriptions.Should().OnlyContain(client => !client.InventoryConnection);
        subscriptions.Should().OnlyContain(client => client.ConsumesSource);
    }

    [Fact]
    public async Task Dependency_inventory_requires_an_inspection_connection_for_a_real_replica()
    {
        var connectionString = Environment.GetEnvironmentVariable("CLAIM_REPLICA_CONNECTION_STRING");
        Assert.SkipUnless(fixture.Enabled && !string.IsNullOrWhiteSpace(connectionString), "Set CLAIM_REPLICA_CONNECTION_STRING to the test primary's replica.");
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        await using var inspection = await ConnectionMultiplexer.ConnectAsync(connectionString + ",allowAdmin=true");
        var consumerName = $"instance-replica-client-{Guid.NewGuid():N}";
        await using var consumer = await ConnectionMultiplexer.ConnectAsync(connectionString + ",name=" + consumerName);

        var primary = environment.Mux.GetServers().Single(server => !server.IsReplica);
        var replica = inspection.GetServers().Single();
        replica.IsReplica.Should().BeTrue();
        var topology = new MultiplexerTopology(environment.Mux, string.Empty, true, environment.ServerVersion, standaloneReplicaEndpoints: [replica.EndPoint]);
        var layout = await topology.ReadInstanceLayoutAsync(Ct, includeReplicaNodeList: true);

        var emptyNodeList = new ClusterLayout([layout.Masters.Single() with { ConfiguredReplicas = 0 }], replicaEndpoints: []);
        var missing = () => InstanceDependencyClients.ReadAsync([primary], emptyNodeList, [primary], Ct);
        await missing.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("replica_uninspectable:*");

        var scanner = new MasterScanner(environment.Mux.GetServers, topology, environment.Db.Database, string.Empty, TestTime(), TimeSpan.Zero, attempts: 1);
        using var views = MoveViews.Create(environment.Db, environment.Db, string.Empty);
        var names = new MoveKeyNames(string.Empty, environment.KeyPrefix, cluster: false);
        var side = new InstanceSide(views, RecordSide.Src, names, new SideCapabilities([], ScanMode.PerShard, false, [], []), [environment.KeyPrefix]);
        var reader = new InstanceInventoryReader(scanner, side, environment.Db, new InstanceKeyRegistration((_, _) => null), TestTime());

        var clients = (await reader.ReadDependenciesAsync(DefaultBudget, Ct)).Clients;

        var inspectors = clients.Where(client => client.InventoryConnection).ToArray();
        inspectors.Should().HaveCount(2).And.OnlyContain(client => client.Client.ClientType != ClientType.PubSub);
        inspectors.Select(client => client.Client.Name).Distinct().Should().ContainSingle().Which.Should().StartWith("instance-inventory-");
        clients.Should().Contain(client => client.Endpoint.Equals(replica.EndPoint) && client.InventoryConnection);
        clients.Should().Contain(client => client.Endpoint.Equals(replica.EndPoint) && client.Client.Name == consumerName && client.ConsumesSource);
        var upstream = clients.Where(client => client.Endpoint.Equals(replica.EndPoint) && client.Client.Flags.HasFlag(ClientFlags.Master)).ToArray();
        upstream.Should().ContainSingle("the replica keeps one link to its primary").Which.ConsumesSource.Should().BeFalse();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Dependency_inventory_discards_evidence_when_redis_identity_changes_at_the_same_endpoint(bool process)
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var reads = 0;
        var server = environment.Mux.GetServers().Single();
        var noReplicas = RedisResult.Create([RedisResult.Create((RedisValue)"master"), RedisResult.Create((RedisValue)0), RedisResult.Create(Array.Empty<RedisResult>())]);
        var hooked = InterceptingProxy.Wrap(server, (method, args) =>
        {
            // This test changes the process evidence while other tests may populate the Redis databases.
            if (method.Name == nameof(IServer.InfoRawAsync) && args[0] is RedisValue section && section == (RedisValue)"keyspace")
            {
                return Task.FromResult("# Keyspace\n");
            }

            if (method.Name != nameof(IServer.ExecuteAsync))
            {
                return InterceptingProxy.Proceed;
            }

            if (args[0] is "ROLE")
            {
                return Task.FromResult(noReplicas);
            }

            if (args[0] is not "INFO")
            {
                return InterceptingProxy.Proceed;
            }

            var generation = ++reads == 1 ? "before" : "after";
            var text = $"role:master\nrun_id:{(process ? generation : "process")}\nmaster_replid:{(process ? "replication" : generation)}\n";
            return Task.FromResult(RedisResult.Create((RedisValue)text));
        });
        using var views = MoveViews.Create(environment.Db, environment.Db, string.Empty);
        var names = new MoveKeyNames(string.Empty, environment.KeyPrefix, cluster: false);
        var side = new InstanceSide(views, RecordSide.Src, names, new SideCapabilities([], ScanMode.PerShard, false, [], []), [environment.KeyPrefix]);
        var topology = new MultiplexerTopology(environment.Mux, string.Empty, true, environment.ServerVersion, expectedReplicasPerMaster: 0);
        var scanner = new MasterScanner(() => [hooked], topology, environment.Db.Database, string.Empty, TestTime(), TimeSpan.Zero, attempts: 1);
        var reader = new InstanceInventoryReader(scanner, side, environment.Db, new InstanceKeyRegistration((_, _) => null), TestTime(), dependencyServers: () => []);

        var read = () => reader.ReadDependenciesAsync(DefaultBudget, Ct);
        await read.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("dependency_inventory_generation_changed");
    }

    [Fact]
    public void The_foreign_source_key_hash_ignores_order_and_repeated_keys()
    {
        const string expected = "5FC6B5B06A7C9C6F53F29C0C0711219AF6ED507C3CED5D6719CE46107D6A7DD2";
        InstanceInventory.HashForeignSourceKeyListing(["FF", "FE", "FF"]).Should().Be(expected);
        InstanceInventory.HashForeignSourceKeyListing(["FE", "FF"]).Should().Be(expected);
        InstanceInventory.HashForeignSourceKeyListing(["FD", "FF"]).Should().NotBe(expected);
    }

    [Fact]
    public void Replacing_a_inventory_listing_recomputes_its_digest()
    {
        var inventory = new InstanceInventory(0, 0, ["FE"], new Dictionary<int, long>(), []) { ForeignSourceKeysCollected = true };
        var updated = inventory with { ForeignSourceKeys = ["FF"] };

        updated.ForeignSourceKeyListingSha256.Should().Be(InstanceInventory.HashForeignSourceKeyListing(["FF"]));
        updated.ForeignSourceKeyListingSha256.Should().NotBe(inventory.ForeignSourceKeyListingSha256);
    }

    [Fact]
    public void An_inventory_without_a_listing_has_no_digest_while_an_empty_listing_has_one()
    {
        var notCollected = new InstanceInventory(0, 0, [], new Dictionary<int, long>(), []);

        notCollected.ForeignSourceKeyListingSha256.Should().BeNull();
        (notCollected with { ForeignSourceKeysCollected = true }).ForeignSourceKeyListingSha256.Should().Be(InstanceInventory.HashForeignSourceKeyListing([]));
    }

    [Fact]
    public async Task A_gate_inventory_collects_the_foreign_listing_only_for_the_source_with_a_budget()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var db = environment.Db;
        using var views = MoveViews.Create(db, db, string.Empty);
        var names = new MoveKeyNames(string.Empty, environment.KeyPrefix, cluster: false);
        var generations = Substitute.For<IGenerationSource>();
        generations.ReadAsync(Arg.Any<RecordSide>(), Arg.Any<CancellationToken>()).Returns(new ServerGeneration("same", "replication"));
        var registration = new InstanceKeyRegistration((_, _) => "a");

        var source = new InstanceInventoryReader(Scanner(environment, [[]]), SideFor(RecordSide.Src), db, registration, TestTime());
        var collected = (await BackgroundInventory.ReadSettledAsync(() => source.ReadForGateAsync(generations, RecordSide.Src, DefaultBudget, new(false), Ct), () => source.GateInventoryFlight)).Inventory;
        collected.ForeignSourceKeysCollected.Should().BeTrue();
        collected.ScannedAt.Should().Be(DateTimeOffset.UnixEpoch, "the gate scan is stamped when it finishes");
        collected.ForeignSourceKeyListingSha256.Should().Be(InstanceInventory.HashForeignSourceKeyListing([]));

        var noBudget = (await BackgroundInventory.ReadSettledAsync(() => source.ReadForGateAsync(generations, RecordSide.Src, null, new(false), Ct), () => source.GateInventoryFlight)).Inventory;
        noBudget.ForeignSourceKeysCollected.Should().BeFalse();
        noBudget.ForeignSourceKeyListingSha256.Should().BeNull();

        var destination = new InstanceInventoryReader(Scanner(environment, [[]]), SideFor(RecordSide.Dst), db, registration, TestTime());
        var other = (await BackgroundInventory.ReadSettledAsync(() => destination.ReadForGateAsync(generations, RecordSide.Dst, DefaultBudget, new(false), Ct), () => destination.GateInventoryFlight)).Inventory;
        other.ForeignSourceKeysCollected.Should().BeFalse();
        other.ForeignSourceKeyListingSha256.Should().BeNull();

        InstanceSide SideFor(RecordSide role) => new(views, role, names, new SideCapabilities([], ScanMode.PerShard, false, [], []), [environment.KeyPrefix]);
    }

    [Fact]
    public async Task The_instance_inventory_waits_the_pace_before_each_page_that_continues_a_cursor_and_not_before_the_first()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var db = environment.Db;
        using var views = MoveViews.Create(db, db, string.Empty);
        var side = new InstanceSide(views, RecordSide.Src, new MoveKeyNames(string.Empty, environment.KeyPrefix, cluster: false), new SideCapabilities([], ScanMode.PerShard, false, [], []), [environment.KeyPrefix]);
        var registration = new InstanceKeyRegistration((_, _) => "a");
        var twoPages = new CountingScanPace();
        var onePage = new CountingScanPace();

        await new InstanceInventoryReader(Scanner(environment, [[environment.Make("one")], [environment.Make("two")]], pace: twoPages), side, db, registration, TestTime()).ReadAsync(DefaultBudget, Ct);
        await new InstanceInventoryReader(Scanner(environment, [[environment.Make("only")]], pace: onePage), side, db, registration, TestTime()).ReadAsync(DefaultBudget, Ct);

        twoPages.Calls.Should().Be(1, "only the page that continues the cursor waits");
        onePage.Calls.Should().Be(0, "the first page of a cursor does not wait");
    }

    [Fact]
    public async Task Inventory_scans_once_and_skips_a_key_that_vanished_before_its_type_was_read()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var db = environment.Db;
        var kept = environment.Make("kept");
        var gone = environment.Make("gone");
        using var views = MoveViews.Create(db, db, string.Empty);
        var side = new InstanceSide(views, RecordSide.Src, new MoveKeyNames(string.Empty, environment.KeyPrefix, cluster: false), new SideCapabilities([], ScanMode.PerShard, false, [], []), [environment.KeyPrefix]);
        var commands = new ConcurrentQueue<string>();
        var types = new Dictionary<RedisKey, string> { [gone] = "none" };
        var reader = new InstanceInventoryReader(Scanner(environment, [[kept], [gone, kept]], types, commands: commands), side, db, new InstanceKeyRegistration((_, _) => "a"), TestTime());

        var inventory = await reader.ReadAsync(DefaultBudget, Ct);

        inventory.Movable.Should().Be(2);
        inventory.Classes.Values.Sum().Should().Be(2);
        inventory.RedisTypes.Should().BeEquivalentTo(new Dictionary<RedisType, long> { [RedisType.String] = 2 });
        commands.Count(command => command == "SCAN").Should().Be(2, "one SCAN walk of two pages, not one walk per type");
        commands.Count(command => command == "TYPE").Should().Be(3);
    }

    [Fact]
    public async Task Inventory_reads_each_type_from_the_scanned_primary_and_refuses_a_redirect()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var db = environment.Db;
        var stranded = environment.Make("stranded");
        using var views = MoveViews.Create(db, db, string.Empty);
        var side = new InstanceSide(views, RecordSide.Src, new MoveKeyNames(string.Empty, environment.KeyPrefix, cluster: false), new SideCapabilities([], ScanMode.PerShard, false, [], []), [environment.KeyPrefix]);
        var registration = new InstanceKeyRegistration((_, _) => "a");

        var flags = new ConcurrentQueue<CommandFlags>();
        var plain = new InstanceInventoryReader(Scanner(environment, [[stranded]], typeFlags: flags), side, db, registration, TestTime());
        await plain.ReadAsync(DefaultBudget, Ct);
        flags.Should().ContainSingle().Which.Should().HaveFlag(CommandFlags.NoRedirect).And.HaveFlag(CommandFlags.DemandMaster);

        foreach (var (kind, redirect) in new[] { (RedisErrorKind.Moved, "MOVED 866 10.0.0.2:6379"), (RedisErrorKind.Ask, "ASK 866 10.0.0.2:6379") })
        {
            var failure = new RedisServerException(kind, CommandFlags.None, redirect);
            var reader = new InstanceInventoryReader(Scanner(environment, [[stranded]], typeFailure: failure), side, db, registration, TestTime());
            var read = () => reader.ReadAsync(DefaultBudget, Ct);
            await read.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("inventory_type_redirected:*");
        }
    }

    [Fact]
    public async Task Inventory_counts_hashes_of_any_encoding_without_per_key_commands()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var db = environment.Db;
        var prefix = environment.KeyPrefix;
        var compact = environment.Make("compact");
        var expanded = environment.Make("expanded");
        var large = environment.Make("large");
        using var views = MoveViews.Create(db, db, string.Empty);
        var side = new InstanceSide(views, RecordSide.Src, new MoveKeyNames(string.Empty, prefix, cluster: false), new SideCapabilities([], ScanMode.PerShard, false, [], []), [prefix]);
        var readOnly = InterceptingProxy.Wrap(db, (method, _) => method.Name is "get_Database" or "get_Multiplexer"
            ? InterceptingProxy.Proceed
            : throw new InvalidOperationException($"unexpected database command: {method.Name}"));
        var registration = new InstanceKeyRegistration((key, type) => type == RedisType.Hash && key.StartsWith(prefix, StringComparison.Ordinal) ? "a" : null);
        var read = new InstanceInventoryReader(Scanner(environment), side, readOnly, registration, TestTime());

        await db.HashSetAsync(compact, "a", "small");
        await db.HashSetAsync(expanded, "a", new string('v', 1_000));
        await db.HashSetAsync(large, [.. Enumerable.Range(0, 4_097).Select(number => new HashEntry(number, number))]);

        var inventory = await read.ReadAsync(DefaultBudget, Ct);

        inventory.Movable.Should().Be(3);
        inventory.RedisTypes[RedisType.Hash].Should().BeGreaterThanOrEqualTo(3);
        inventory.SlotKeys.Values.Sum().Should().Be(3);
    }

    [Fact]
    public async Task Dependency_clients_include_replica_clients_and_refuse_an_unknown_replica()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        const string address = "127.0.0.1";
        const int port = 16412;
        var endpoint = new System.Net.DnsEndPoint(address, port);
        var disconnected = new System.Net.DnsEndPoint(address, port + 1);
        var server = environment.Mux.GetServers().Single(item => !item.IsReplica);
        var clientName = $"replica-reader-{Guid.NewGuid():N}";
        await using var consumer = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString + ",name=" + clientName);
        var consumerId = (long)await server.ExecuteAsync("CLIENT", "ID");
        var replica = Replica(endpoint);
        var orphan = Replica(disconnected);
        var peer = RedisResult.Create([RedisResult.Create((RedisValue)address), RedisResult.Create((RedisValue)port), RedisResult.Create((RedisValue)1)]);
        var role = RedisResult.Create([RedisResult.Create((RedisValue)"master"), RedisResult.Create((RedisValue)1), RedisResult.Create([peer])]);
        var primary = InterceptingProxy.Wrap(server, (method, args) => method.Name == nameof(IServer.ExecuteAsync) && args[0] is "ROLE" ? Task.FromResult(role) : InterceptingProxy.Proceed);
        var layout = new ClusterLayout([new MasterLayout(server.EndPoint, [new SlotRange(0, HashSlot.Count - 1)], 2)], replicaEndpoints: [endpoint, disconnected]);

        var clients = await InstanceDependencyClients.ReadAsync([primary], layout, [primary, replica, orphan], Ct);

        clients.Should().Contain(client => client.Endpoint.Equals(endpoint) && client.Client.Name == clientName && client.ConsumesSource);
        clients.Should().Contain(client => client.Endpoint.Equals(disconnected) && client.Client.Name == clientName && client.ConsumesSource);
        var missing = () => InstanceDependencyClients.ReadAsync([primary], layout, [primary, replica], Ct);
        await missing.Should().ThrowAsync<InstanceEvidenceException>().WithMessage($"replica_uninspectable:{disconnected}");

        var incomplete = new ClusterLayout([layout.Masters[0] with { ConfiguredReplicas = 1 }], replicaEndpoints: [endpoint]);
        var unlisted = () => InstanceDependencyClients.ReadAsync([primary], incomplete, [primary, replica, orphan], Ct);
        await unlisted.Should().ThrowAsync<InstanceEvidenceException>().WithMessage($"replica_not_in_node_list:{disconnected}");

        IServer Replica(System.Net.EndPoint addressOfReplica) => InterceptingProxy.Wrap(server, (method, args) => method.Name switch
        {
            "get_IsReplica" => true,
            "get_EndPoint" => addressOfReplica,
            nameof(IServer.ExecuteAsync) when args[0] is "INFO" =>
                Task.FromResult(RedisResult.Create((RedisValue)$"# Server\r\nrun_id:{addressOfReplica}\r\n# Replication\r\nrole:slave\r\nmaster_replid:replid\r\n")),
            nameof(IServer.ExecuteAsync) when args is ["CLIENT", IEnumerable<object> arguments, _] && arguments.SequenceEqual(["INFO"]) =>
                Task.FromResult(RedisResult.Create((RedisValue)$"id={consumerId} laddr={((System.Net.DnsEndPoint)addressOfReplica).Host}:{((System.Net.DnsEndPoint)addressOfReplica).Port}")),
            _ => InterceptingProxy.Proceed,
        });
    }

    [Fact]
    public async Task Dependency_clients_refuse_the_same_way_without_admin_mode_on_a_primary_or_a_replica()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        await using var plain = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var server = plain.GetServers().Single();
        var alone = new ClusterLayout([new MasterLayout(server.EndPoint, [new SlotRange(0, HashSlot.Count - 1)], 0)], replicaEndpoints: []);

        // ROLE is faked so the answer does not depend on whether the fixture primary has real replicas.
        var noReplicas = RedisResult.Create([RedisResult.Create((RedisValue)"master"), RedisResult.Create((RedisValue)0), RedisResult.Create(Array.Empty<RedisResult>())]);
        var lonely = WithRole(noReplicas);
        var primary = () => InstanceDependencyClients.ReadAsync([lonely], alone, [lonely], Ct);
        await primary.Should().ThrowAsync<InstanceEvidenceException>().WithMessage($"client_inventory_unavailable:{server.EndPoint}");

        var endpoint = new System.Net.DnsEndPoint("127.0.0.1", 16412);
        var peer = RedisResult.Create([RedisResult.Create((RedisValue)endpoint.Host), RedisResult.Create((RedisValue)endpoint.Port), RedisResult.Create((RedisValue)1)]);
        var role = RedisResult.Create([RedisResult.Create((RedisValue)"master"), RedisResult.Create((RedisValue)1), RedisResult.Create([peer])]);
        var withReplica = WithRole(role);
        var replica = InterceptingProxy.Wrap(server, (method, _) => method.Name switch
        {
            "get_IsReplica" => true,
            "get_EndPoint" => endpoint,
            _ => InterceptingProxy.Proceed,
        });
        var replicated = new ClusterLayout([new MasterLayout(server.EndPoint, [new SlotRange(0, HashSlot.Count - 1)], 1)], replicaEndpoints: [endpoint]);

        var secondary = () => InstanceDependencyClients.ReadAsync([withReplica], replicated, [withReplica, replica], Ct);
        await secondary.Should().ThrowAsync<InstanceEvidenceException>().WithMessage($"client_inventory_unavailable:{endpoint}");

        IServer WithRole(RedisResult answer) => InterceptingProxy.Wrap(server, (method, args) => method.Name == nameof(IServer.ExecuteAsync) && args[0] is "ROLE" ? Task.FromResult(answer) : InterceptingProxy.Proceed);
    }

    [Fact]
    public async Task Duplicate_role_endpoints_cannot_reuse_one_inspected_process()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var server = environment.Mux.GetServers().Single();
        var endpoint = new System.Net.DnsEndPoint("localhost", 16002);
        var local = "127.0.0.1:16002";
        var id = (long)await server.ExecuteAsync("CLIENT", "ID");
        var first = RoleEndpoint("127.0.0.1");
        var second = RoleEndpoint("localhost");
        var role = RedisResult.Create([RedisResult.Create((RedisValue)"master"), RedisResult.Create((RedisValue)1), RedisResult.Create([first, second])]);
        var primary = InterceptingProxy.Wrap(server, (method, args) => method.Name == nameof(IServer.ExecuteAsync) && args[0] is "ROLE" ? Task.FromResult(role) : InterceptingProxy.Proceed);
        var replica = InterceptingProxy.Wrap(server, (method, args) => method.Name switch
        {
            "get_EndPoint" => endpoint,
            nameof(IServer.ExecuteAsync) when args is ["CLIENT", IEnumerable<object> arguments, _] && arguments.SequenceEqual(["INFO"]) =>
                Task.FromResult(RedisResult.Create((RedisValue)$"id={id} laddr={local}")),
            _ => InterceptingProxy.Proceed,
        });
        var layout = new ClusterLayout([new MasterLayout(server.EndPoint, [new SlotRange(0, HashSlot.Count - 1)], 1)], replicaEndpoints: [endpoint]);

        var read = () => InstanceDependencyClients.ReadAsync([primary], layout, [primary, replica], Ct);

        await read.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("replica_uninspectable:*");

        static RedisResult RoleEndpoint(string name) =>
            RedisResult.Create([RedisResult.Create((RedisValue)name), RedisResult.Create((RedisValue)16002), RedisResult.Create((RedisValue)1)]);
    }

    [Fact]
    public async Task Standalone_replica_node_list_is_only_returned_to_inventory_readers()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var replica = new System.Net.DnsEndPoint("replica.example", 6379);
        var topology = new MultiplexerTopology(environment.Mux, string.Empty, true, environment.ServerVersion, standaloneReplicaEndpoints: [replica]);

        var sameServer = await topology.ReadLayoutAsync(Ct);
        sameServer.ReplicaEndpoints.Should().BeNull();
        sameServer.Masters.Single().ConfiguredReplicas.Should().Be(1);
        (await topology.ReadInstanceLayoutAsync(Ct)).ReplicaEndpoints.Should().BeNull();
        (await topology.ReadInstanceLayoutAsync(Ct, includeReplicaNodeList: true)).ReplicaEndpoints.Should().Equal(replica);
    }

    [Fact]
    public async Task A_replica_service_alias_must_be_proven_by_the_inspected_connection()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var server = environment.Mux.GetServers().Single();
        var service = new System.Net.DnsEndPoint("unresolvable-replica.invalid", 16001);
        var peer = RedisResult.Create([RedisResult.Create((RedisValue)"127.0.0.9"), RedisResult.Create((RedisValue)16002), RedisResult.Create((RedisValue)1)]);
        var role = RedisResult.Create([RedisResult.Create((RedisValue)"master"), RedisResult.Create((RedisValue)1), RedisResult.Create([peer])]);
        var id = (long)await server.ExecuteAsync("CLIENT", "ID");
        var primary = InterceptingProxy.Wrap(server, (method, args) => method.Name == nameof(IServer.ExecuteAsync) && args[0] is "ROLE" ? Task.FromResult(role) : InterceptingProxy.Proceed);
        var topology = new ClusterLayout([new MasterLayout(server.EndPoint, [new SlotRange(0, HashSlot.Count - 1)], 1)], replicaEndpoints: [service]);
        var matching = Replica("127.0.0.9:16002");
        var unrelated = Replica("127.0.0.8:16002");

        (await InstanceDependencyClients.ReadAsync([primary], topology, [matching], Ct)).Should().Contain(item => item.Endpoint.Equals(service));
        var read = () => InstanceDependencyClients.ReadAsync([primary], topology, [unrelated], Ct);
        await read.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("replica_uninspectable:*");

        IServer Replica(string local) => InterceptingProxy.Wrap(server, (method, args) =>
        {
            if (method.Name == "get_EndPoint")
            {
                return service;
            }

            return method.Name == nameof(IServer.ExecuteAsync) && args is ["CLIENT", IEnumerable<object> arguments, _] && arguments.SequenceEqual(["INFO"])
                ? Task.FromResult(RedisResult.Create((RedisValue)$"id={id} laddr={local}"))
                : InterceptingProxy.Proceed;
        });
    }

    [Fact]
    public async Task Destination_inventory_separates_draining_keys_and_old_move_records()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var db = environment.Db;
        var library = environment.KeyPrefix;
        var data = environment.Make("data");
        var set = environment.Make("set");
        var stream = environment.Make("stream");
        var fence = (RedisKey)("mg:" + library + "{slot}:edge");
        using var views = MoveViews.Create(db, db, string.Empty);
        var side = new InstanceSide(views, RecordSide.Dst, new MoveKeyNames(string.Empty, library, cluster: false), new SideCapabilities([], ScanMode.PerShard, false, [], []), [library]);
        var registration = new InstanceKeyRegistration(
            (key, _) => key == data.ToString() ? "a" : null,
            SetPatterns: [set.ToString()],
            StreamPatterns: [stream.ToString()]);
        var reader = new InstanceInventoryReader(Scanner(environment), side, db, registration, TestTime());

        try
        {
            await db.StringSetAsync(data, "value");
            await db.SetAddAsync(set, 1);
            await db.StreamAddAsync(stream, "name", "value");
            await db.StringSetAsync(fence, "old fence");

            var inventory = await reader.ReadAsync(DefaultBudget, Ct);

            inventory.Movable.Should().Be(1);
            inventory.Sets.Should().Be(1);
            inventory.Streams.Should().Be(1);
            inventory.TransferRecords.Should().Be(1);
            inventory.SlotKeys.Values.Sum().Should().Be(3);
            inventory.SlotKeys.Keys.Should().Contain(HashSlot.Of(set.ToString())).And.Contain(HashSlot.Of(stream.ToString()));
        }
        finally
        {
            await db.KeyDeleteAsync(fence);
        }
    }

    [Fact]
    public async Task Scan_repeats_are_counted_but_the_foreign_listing_and_its_budget_are_distinct()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var db = environment.Db;
        var library = environment.KeyPrefix;
        var data = environment.Make("{data}");
        var set = environment.Make("{set}");
        var stream = environment.Make("{stream}");
        var invalid = environment.Make("invalid");
        var names = new MoveKeyNames(string.Empty, library, cluster: false);
        var control = names.Control("old", 0);
        RedisKey foreign = (byte[])[.. System.Text.Encoding.UTF8.GetBytes(library), 0xFF, 0, 0x19];
        var all = new[] { data, set, stream, invalid, control, foreign };
        using var views = MoveViews.Create(db, db, string.Empty);
        var side = new InstanceSide(views, RecordSide.Dst, names, new SideCapabilities([], ScanMode.PerShard, false, [], []), [library]);
        var registration = new InstanceKeyRegistration(
            (key, _) => key == data.ToString() ? "a" : null,
            SetPatterns: [set.ToString()],
            StreamPatterns: [stream.ToString()]);

        try
        {
            await db.StringSetAsync(data, "value");
            await db.SetAddAsync(set, 1);
            await db.StreamAddAsync(stream, "name", "value");
            await db.StringSetAsync(invalid, "old layout");
            await db.HashSetAsync(control, "st", "S3");
            await db.StringSetAsync(foreign, "value");

            var types = new Dictionary<RedisKey, string> { [set] = "set", [stream] = "stream", [control] = "hash" };
            var simple = new InstanceInventoryReader(Scanner(environment, [all], types), side, db, registration, TestTime());
            var duplicate = new InstanceInventoryReader(Scanner(environment, [[.. all, foreign], [.. all.Reverse()]], types), side, db, registration, TestTime());
            var foreignBytes = 128 + 4 * ((byte[]?)foreign)!.Length;
            var expected = await simple.ReadAsync(foreignBytes, Ct);
            var actual = await duplicate.ReadAsync(foreignBytes, Ct);

            actual.Classes.Values.Sum().Should().Be(2 * all.Length + 1);
            actual.RedisTypes.Values.Sum().Should().Be(2 * all.Length + 1);
            actual.Residue.Should().Contain("a", 2);
            actual.SlotKeys.Values.Sum().Should().Be(6);
            actual.SlotControls.Should().Be(2);
            var dataSlot = HashSlot.Of(data.ToString());
            actual.SlotKeys[dataSlot].Should().Be(2 * expected.SlotKeys[dataSlot]);
            actual.ForeignSourceKeyListingSha256.Should().Be(expected.ForeignSourceKeyListingSha256);
            actual.ForeignSourceKeys.Should().Equal(Convert.ToHexString(((byte[]?)foreign)!));

            var managedOnly = new InstanceInventoryReader(Scanner(environment, [[.. all.Take(5)]], types), side, db, registration, TestTime());
            var zeroBudget = await managedOnly.ReadAsync(0, Ct);
            zeroBudget.ForeignSourceKeys.Should().BeEmpty();
            zeroBudget.Classes.Values.Sum().Should().Be(5);

            var read = () => duplicate.ReadAsync(foreignBytes - 1, Ct);
            await read.Should().ThrowAsync<InstanceForeignSourceKeyListingLimitException>().WithMessage("*foreign_source_key_listing_budget_exceeded*");
        }
        finally
        {
            await db.KeyDeleteAsync([control, foreign]);
        }
    }

    [Fact]
    public async Task A_real_gate_inventory_rejects_a_generation_change_during_the_read()
    {
        await using var environment = await MoveTestEnvironment.CreateAsync(fixture, true, openControl: false, allowAdmin: true);
        var db = environment.Db;
        using var views = MoveViews.Create(db, db, string.Empty);
        var side = new InstanceSide(views, RecordSide.Src, new MoveKeyNames(string.Empty, environment.KeyPrefix, cluster: false), new SideCapabilities([], ScanMode.PerShard, false, [], []), [environment.KeyPrefix]);
        var reader = new InstanceInventoryReader(Scanner(environment, [[]]), side, db, new InstanceKeyRegistration((_, _) => "a"), TestTime());
        var generations = Substitute.For<IGenerationSource>();
        var first = new ServerGeneration("before", "replication");
        var second = new ServerGeneration("after", "replication");
        // The scan's closing generation read waits until the gate has read, so the gate finds the scan running.
        var closing = new TaskCompletionSource<ServerGeneration?>(TaskCreationOptions.RunContinuationsAsynchronously);
        generations.ReadAsync(RecordSide.Src, Arg.Any<CancellationToken>()).Returns(Task.FromResult<ServerGeneration?>(first), closing.Task, Task.FromResult<ServerGeneration?>(second), Task.FromResult<ServerGeneration?>(second));

        var read = () => reader.ReadForGateAsync(generations, RecordSide.Src, DefaultBudget, new(false), Ct);
        await read.Should().ThrowAsync<InstanceEvidenceException>().WithMessage(InstanceInventoryCache.Pending);
        closing.SetResult(second);
        var flight = () => reader.GateInventoryFlight;
        await flight.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("inventory_generation_changed");

        (await BackgroundInventory.ReadSettledAsync(read, flight)).Reused.Should().BeFalse();
        var settled = reader.GateInventoryFlight;
        (await read()).Reused.Should().BeFalse("the scan is still fresh");
        reader.GateInventoryFlight.Should().BeSameAs(settled, "a fresh scan is read again, not scanned again");
    }

    [Fact]
    public async Task Instance_inventory_refuses_a_cached_layout_when_fresh_cluster_nodes_is_unavailable()
    {
        await using var kit = await StateKit.ClusterAsync(useScripts: true);
        var appOptions = ConfigurationOptions.Parse(string.Join(",", kit.Mux.GetEndPoints().Select(endpoint => endpoint.ToString())));
        using var app = await ConnectionMultiplexer.ConnectAsync(appOptions);
        var topology = new MultiplexerTopology(app, string.Empty, true, new Version(6, 2), connect: _ => Task.FromException<IConnectionMultiplexer>(new RedisConnectionException(ConnectionFailureType.UnableToConnect, CommandFlags.None, "No dedicated admin connection.")));
        var scanner = new MasterScanner(app.GetServers, topology, kit.Db.Database, "inventory-no-match:", kit.Time, TimeSpan.Zero, attempts: 1);

        (await topology.ReadLayoutAsync(Ct)).Masters.Should().NotBeEmpty();
        var read = () => scanner.RunOnPrimariesAsync(_ => Task.FromResult(0), Ct);
        await read.Should().ThrowAsync<RedisException>();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Instance_layout_refuses_a_stale_third_primary_without_transition_marks(bool closing)
    {
        await using var kit = await StateKit.ClusterAsync(useScripts: true);
        // CLUSTER NODES needs admin. Without it the layout read opens a connection of its own, which the stale view below never reaches.
        var adminOptions = ConfigurationOptions.Parse(string.Join(",", kit.Mux.GetEndPoints().Select(endpoint => endpoint.ToString())));
        adminOptions.AllowAdmin = true;
        await using var admin = await ConnectionMultiplexer.ConnectAsync(adminOptions);
        var servers = admin.GetServers().Where(server => !server.IsReplica).ToArray();
        servers.Should().HaveCount(3);
        var staleReads = 0;
        var third = InterceptingProxy.Wrap(servers[2], (method, _) => method.Name == nameof(IServer.ClusterNodesAsync)
            ? ChangeThirdViewAsync()
            : InterceptingProxy.Proceed);
        var mux = InterceptingProxy.Wrap<IConnectionMultiplexer>(admin, (method, _) => method.Name == nameof(IConnectionMultiplexer.GetServers)
            ? new[] { servers[0], servers[1], third }
            : InterceptingProxy.Proceed);
        var topology = new MultiplexerTopology(mux, string.Empty, true, fixture.ServerVersion);
        var scanner = new MasterScanner(mux.GetServers, topology, kit.Db.Database, "inventory-no-match:", kit.Time, TimeSpan.Zero, attempts: 1);

        var read = () => scanner.RunOnPrimariesAsync(_ => Task.FromResult(0), Ct);
        await read.Should().ThrowAsync<RedisException>();
        staleReads.Should().Be(closing ? 2 : 1);

        async Task<ClusterConfiguration> ChangeThirdViewAsync()
        {
            var view = (await servers[2].ClusterNodesAsync())!;
            if (++staleReads == (closing ? 2 : 1))
            {
                var node = view.Nodes.First(node => !node.IsMyself && node.Slots.Count > 0);
                var range = node.Slots[0];
                var raw = string.Join('\n', view.Nodes.Select(candidate => candidate == node
                    ? candidate.Raw!.Replace($" {range.From}-{range.To}", $" {range.From + 1}-{range.To}", StringComparison.Ordinal)
                    : candidate.Raw));
                // Reparse a syntactically valid reply from the same endpoint, with no transition markers.
                const System.Reflection.BindingFlags constructor = System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance;
                var strategy = typeof(ClusterConfiguration).GetField("serverSelectionStrategy", constructor)!.GetValue(view);
                return (ClusterConfiguration)typeof(ClusterConfiguration).GetConstructors(constructor).Single().Invoke([strategy, raw, servers[2].EndPoint]);
            }

            return view;
        }
    }

    [Fact]
    public async Task Zero_residue_inventory_rejects_source_promotion_during_the_final_layout_read()
    {
        await using var kit = await StateKit.ClusterAsync(useScripts: true);
        const string prefix = "inventory-no-residue:";
        using var views = MoveViews.Create(kit.Db, kit.Db, string.Empty);
        var side = new InstanceSide(views, RecordSide.Src, new MoveKeyNames(string.Empty, prefix, cluster: true), new SideCapabilities([], ScanMode.PerShard, true, [], []), [prefix]);
        var current = new ServerGeneration("same-endpoint", "before");
        var topology = new HookedTopology(kit.Real)
        {
            Layout = (layout, read) =>
            {
                if (read == 2)
                {
                    current = current with { ReplicationId = "promoted" };
                }

                return layout;
            },
        };
        var scanner = new MasterScanner(kit.Mux.GetServers, topology, kit.Db.Database, prefix, kit.Time, TimeSpan.Zero, attempts: 1);
        var reader = new InstanceInventoryReader(scanner, side, kit.Db, new InstanceKeyRegistration((_, _) => null), kit.Time);
        var generations = Substitute.For<IGenerationSource>();
        // The scan's closing generation read waits until the gate has read, so the gate finds the scan running.
        var closing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reads = 0;
        generations.ReadAsync(RecordSide.Src, Arg.Any<CancellationToken>()).Returns(_ => ReadGenerationAsync());

        var read = () => reader.ReadForGateAsync(generations, RecordSide.Src, DefaultBudget, new(false), Ct);
        await read.Should().ThrowAsync<InstanceEvidenceException>().WithMessage(InstanceInventoryCache.Pending);
        closing.SetResult();
        var flight = () => reader.GateInventoryFlight;
        await flight.Should().ThrowAsync<InstanceEvidenceException>().WithMessage("inventory_generation_changed");

        async Task<ServerGeneration?> ReadGenerationAsync()
        {
            if (Interlocked.Increment(ref reads) == 2)
            {
                await closing.Task;
            }

            return current;
        }
    }

    [Fact]
    public async Task Cluster_inventory_counts_data_on_every_primary_and_in_each_destination_slot()
    {
        await using var kit = await StateKit.ClusterAsync(useScripts: true);
        var library = $"inventory-{Guid.NewGuid():N}:";
        var layout = await kit.Real.ReadLayoutAsync(Ct);
        var samples = layout.Masters.Select(master =>
            Enumerable.Range(0, 16384).Select(index => $"{library}{{{index}}}:data")
                .First(key => master.Slots.Any(range => InRange(key, range)))).ToArray();
        using var views = MoveViews.Create(kit.Db, kit.Db, string.Empty);
        var side = new InstanceSide(views, RecordSide.Dst, new MoveKeyNames(string.Empty, library, cluster: true), new SideCapabilities([], ScanMode.PerShard, true, [], []), [library]);
        var scanner = new MasterScanner(kit.Mux.GetServers, kit.Real, kit.Db.Database, string.Empty, kit.Time, TimeSpan.Zero, attempts: 1);
        var reader = new InstanceInventoryReader(scanner, side, kit.Db, new InstanceKeyRegistration((key, _) => samples.Contains(key) ? "a" : null), kit.Time);

        try
        {
            await Task.WhenAll(samples.Select(key => kit.Db.StringSetAsync(key, "value")));
            var inventory = await reader.ReadAsync(DefaultBudget, Ct);

            inventory.Movable.Should().Be(samples.Length);
            inventory.SlotKeys.Keys.Should().BeEquivalentTo(samples.Select(HashSlot.Of));
            inventory.SlotKeys.Values.Should().OnlyContain(count => count == 1);
        }
        finally
        {
            await Task.WhenAll(samples.Select(key => kit.Db.KeyDeleteAsync(key)));
        }
    }

    private static MasterScanner Scanner(MoveTestEnvironment environment, IReadOnlyList<RedisKey[]>? pages = null, IReadOnlyDictionary<RedisKey, string>? types = null, int[]? populatedDatabases = null, RedisResult? primaryRole = null, ConcurrentQueue<string>? commands = null, ConcurrentQueue<CommandFlags>? typeFlags = null, Exception? typeFailure = null, IScanPace? pace = null)
    {
        var servers = environment.Mux.GetServers();
        if (pages is not null)
        {
            var primary = servers.Single(server => !server.IsReplica);
            servers = [InterceptingProxy.Wrap(primary, (method, args) =>
            {
                if (populatedDatabases is not null && method.Name == nameof(IServer.InfoRawAsync) && args[0] is RedisValue section && section == (RedisValue)"keyspace")
                {
                    return Task.FromResult("# Keyspace\n" + string.Join('\n', populatedDatabases.Select(database => $"db{database}:keys=1")));
                }

                if (primaryRole is not null && method.Name == nameof(IServer.ExecuteAsync) && args is ["ROLE", ..])
                {
                    return Task.FromResult(primaryRole);
                }

                return method.Name == nameof(IServer.ExecuteAsync)
                    ? InventoryReply(args, pages, types, commands, typeFlags, typeFailure)
                    : InterceptingProxy.Proceed;
            }),];
        }

        var topology = new MultiplexerTopology(environment.Mux, string.Empty, true, environment.ServerVersion, expectedReplicasPerMaster: 0);
        return new MasterScanner(
            () => servers,
            topology,
            environment.Db.Database,
            string.Empty,
            TestTime(),
            TimeSpan.Zero,
            attempts: 1,
            pace: pace);
    }

    private static object InventoryReply(
        object?[] args,
        IReadOnlyList<RedisKey[]> pages,
        IReadOnlyDictionary<RedisKey, string>? types,
        ConcurrentQueue<string>? commands,
        ConcurrentQueue<CommandFlags>? typeFlags,
        Exception? typeFailure)
    {
        if (args is not [_, ("SCAN" or "TYPE") and string command, _, CommandFlags flags])
        {
            return InterceptingProxy.Proceed;
        }

        commands?.Enqueue(command);
        if (command == "SCAN")
        {
            return ScanReply(args[2], pages);
        }

        typeFlags?.Enqueue(flags);
        var key = (RedisKey)((object[])args[2]!)[0];
        return typeFailure is null
            ? Task.FromResult(RedisResult.Create((RedisValue)(types?.GetValueOrDefault(key) ?? "string")))
            : Task.FromException<RedisResult>(typeFailure);
    }

    private static Task<RedisResult> ScanReply(object? arguments, IReadOnlyList<RedisKey[]> pages)
    {
        if (arguments is not object[] scan || scan is not [string cursor, _, _, _, _])
        {
            throw new InvalidOperationException("The inventory must use one untyped SCAN.");
        }

        var index = int.Parse(cursor, System.Globalization.CultureInfo.InvariantCulture);
        var next = index + 1 == pages.Count ? "0" : (index + 1).ToString(System.Globalization.CultureInfo.InvariantCulture);
        var pattern = (string)scan[2]!;
        var matched = pages[index].Where(key => pattern == "*" || GlobPatterns.Matches(pattern, (byte[])key!));
        return Task.FromResult(RedisResult.Create([RedisResult.Create((RedisValue)next), RedisResult.Create([.. matched.Select(RedisResult.Create)])]));
    }

    private static bool InRange(string key, SlotRange range)
    {
        var slot = HashSlot.Of(key);
        return slot >= range.From && slot <= range.To;
    }

    private static ManualTimeProvider TestTime() => new(DateTimeOffset.UnixEpoch);
}
