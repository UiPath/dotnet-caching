using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using ClusterLayout = UiPath.Caching.Migration.KeyMove.ClusterLayout;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class InstanceDurabilityProbeTests(RedisContainerFixture fixture)
{
    private const string HealthyPersistence = "\r\naof_enabled:1\r\naof_last_write_status:ok\r\naof_last_bgrewrite_status:ok\r\naof_rewrite_in_progress:0\r\naof_rewrite_scheduled:0\r\n";
    private const string AppendOnlyDisabled = "\r\naof_enabled:0\r\n";
    private const string PrimaryVariable = "PROBE_PRIMARY_CONNECTION_STRING";
    private const string ReplicaVariable = "PROBE_REPLICA_CONNECTION_STRING";
    private const int ManyPrimaries = 24;

    // Whether the probe proves its writes by the mark in the place of the replication id.
    protected virtual bool Marked => false;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_probe_write_a_replica_acknowledges_on_every_primary_gives_a_proof_of_the_current_generation()
    {
        await using var kit = await KitAsync();
        await using var probe = Probe(kit, wait: 1);
        var generation = await GenerationsOf(kit).ReadAsync(RecordSide.Dst, Ct);

        var reading = await probe.ProbeAsync(Ct);

        reading.Should().BeEquivalentTo(new { WaitConfirmed = true, AppendOnly = true, Reason = (string?)null });
        reading.Proof!.Generation.Should().Be(generation);
        reading.Proof.Primaries.Should().ContainSingle();
        (await probe.ReadWaitProofAsync(Ct)).Should().Be(reading.Proof);
        var key = kit.Names.DurabilityProbe(kit.Group, 0);
        (await kit.Db.KeyTimeToLiveAsync(key)).Should().NotBeNull().And.BeLessThanOrEqualTo(TimeSpan.FromMinutes(1));
    }

    [Fact]
    public async Task A_probe_write_stays_under_the_connection_key_prefix()
    {
        const string prefix = "{app}:";
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, prefix: prefix, connectionString: fixture.ConnectionString + ",allowAdmin=true", marked: Marked);
        kit.Topology.Probe = _ => new MasterProbe(1, "noeviction");
        kit.Topology.Info = (_, text) => HealthyPersistence + text;
        await using var probe = Probe(kit, wait: 1);

        (await probe.ProbeAsync(Ct)).Reason.Should().BeNull();

        var key = kit.Names.DurabilityProbe(kit.Group, 0);
        (await kit.ControlDb.KeyExistsAsync(key)).Should().BeTrue();
        (await kit.Db.KeyExistsAsync(key)).Should().BeFalse("a key outside the prefix is not the application's");
    }

    [Fact]
    public async Task A_probe_alone_by_a_user_limited_to_the_connection_key_prefix_is_not_refused_its_write()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        const string prefix = "probeapp:";
        var user = "probeacl" + Guid.NewGuid().ToString("N")[..8];
        await using var admin = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        var server = admin.GetServers()[0];
        await server.ExecuteAsync("ACL", "SETUSER", user, "on", ">prefixpw", $"~{prefix}*", "&*", "+@all");
        try
        {
            await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, prefix: prefix, connectionString: $"{fixture.ConnectionString},allowAdmin=true,user={user},password=prefixpw", marked: Marked);
            kit.Topology.Probe = _ => new MasterProbe(1, "noeviction");
            kit.Topology.Info = (_, text) => HealthyPersistence + text;
            await using var probe = Probe(kit, wait: 1);

            (await probe.ProbeAsync(Ct)).Reason.Should().BeNull();
        }
        finally
        {
            await server.ExecuteAsync("ACL", "DELUSER", user);
        }
    }

    [Theory]
    [InlineData("{app}:")]
    [InlineData("app:")]
    public async Task On_a_cluster_a_tagged_prefix_is_probed_on_the_owner_of_its_slot_and_an_untagged_one_on_every_primary(string prefix)
    {
        Assert.SkipWhen(Marked && prefix == "app:", "With the mark every key of a move is in its slot, which needs a hash tag.");
        await using var kit = await StateKit.ClusterAsync(true, prefix: prefix, marked: Marked);
        var masters = (await kit.Real.ReadLayoutAsync(Ct)).Masters.Where(master => master.Slots.Count > 0).ToArray();
        masters.Length.Should().BeGreaterThan(1);
        kit.Topology.Probe = _ => new MasterProbe(1, "noeviction");
        kit.Topology.Info = (_, text) => HealthyPersistence + text;

        // The generations are read over connections in admin mode, as the node's are.
        await using var admin = await ConnectionMultiplexer.ConnectAsync(Environment.GetEnvironmentVariable("REDIS_CLUSTER_CONNECTION_STRING") + ",allowAdmin=true");
        await using var probe = Probe(kit, wait: 1, generations: Marked ? null : new GenerationReader(_ => admin));

        var reading = await probe.ProbeAsync(Ct);

        reading.Reason.Should().BeNull();
        reading.Proof.Should().NotBeNull();
        var firsts = masters.Select(master => master.Slots[0].From).ToArray();
        var probed = kit.Names.PrefixSlot is { } only ? [only] : firsts;
        foreach (var slot in probed)
        {
            (await kit.ControlDb.KeyExistsAsync(kit.Names.DurabilityProbe(kit.Group, slot))).Should().BeTrue($"the primary of slot {slot} is probed");
        }

        foreach (var slot in firsts.Except(probed))
        {
            (await kit.ControlDb.KeyExistsAsync(kit.Names.DurabilityProbe(kit.Group, slot))).Should().BeFalse("a tagged prefix leaves one primary to probe");
        }
    }

    [Fact]
    public async Task A_probe_write_no_replica_acknowledges_reports_the_wait_and_drops_the_last_proof()
    {
        await using var kit = await KitAsync();
        var acknowledged = 1L;
        await using var probe = Probe(kit, wait: 1);
        kit.Topology.Wait = (_, _) => acknowledged;
        (await probe.ProbeAsync(Ct)).Proof.Should().NotBeNull();
        acknowledged = 0;

        var reading = await probe.ProbeAsync(Ct);

        reading.Should().BeEquivalentTo(new { WaitConfirmed = false, AppendOnly = true, Proof = (InstanceWaitProof?)null });
        reading.Reason.Should().StartWith(InstanceDurabilityProbe.WaitUnconfirmed + ":");
        (await probe.ReadWaitProofAsync(Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_probe_that_throws_drops_the_last_proof()
    {
        await using var kit = await KitAsync();
        var acknowledged = 1L;
        await using var probe = Probe(kit, wait: 1);
        kit.Topology.Wait = (_, _) => acknowledged;
        (await probe.ProbeAsync(Ct)).Proof.Should().NotBeNull();
        acknowledged = 0;
        var reads = 0;
        kit.Topology.Layout = (layout, _) => ++reads == 1 ? layout : throw new RedisTimeoutException(CommandFlags.None, "No layout.", CommandStatus.Sent);

        await probe.Invoking(failing => failing.ProbeAsync(Ct)).Should().ThrowAsync<RedisTimeoutException>();

        (await probe.ReadWaitProofAsync(Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_primary_with_no_append_only_file_still_reports_its_wait()
    {
        await using var kit = await KitAsync(persistence: AppendOnlyDisabled);
        await using var probe = Probe(kit, wait: 1);

        var reading = await probe.ProbeAsync(Ct);

        reading.Should().BeEquivalentTo(new { WaitConfirmed = true, AppendOnly = false, Proof = (InstanceWaitProof?)null });
        reading.Reason.Should().StartWith(InstanceDurabilityProbe.AppendOnlyOff + ":");
    }

    [Fact]
    public async Task A_slot_map_that_moves_while_a_side_with_no_append_only_file_is_probed_confirms_no_wait()
    {
        await using var kit = await KitAsync(persistence: AppendOnlyDisabled);
        kit.Topology.Layout = (layout, read) => read == 1 ? layout : new ClusterLayout([.. layout.Masters.Select(master => master with { Slots = [new SlotRange(0, 1)] })]);
        await using var probe = Probe(kit, wait: 1);

        var reading = await probe.ProbeAsync(Ct);

        reading.WaitConfirmed.Should().BeFalse();
        reading.Reason.Should().StartWith(InstanceDurabilityProbe.AppendOnlyOff + ":");
    }

    [Fact]
    public async Task A_primary_that_lists_no_replica_and_acknowledges_is_confirmed()
    {
        await using var kit = await KitAsync(replicas: 0);
        kit.Topology.Role = () => FakeRoles.Master(0);
        await using var probe = Probe(kit, wait: 1);

        var reading = await probe.ProbeAsync(Ct);

        reading.Should().BeEquivalentTo(new { WaitConfirmed = true, AppendOnly = true, Reason = (string?)null });
        reading.Proof.Should().NotBeNull();
    }

    [Fact]
    public async Task One_unanswered_wait_does_not_make_a_side_unconfirmed()
    {
        await using var kit = await KitAsync();
        kit.Topology.Wait = (_, number) => number == 1 ? 0 : 1;
        await using var probe = Probe(kit, wait: 1);

        var reading = await probe.ProbeAsync(Ct);

        reading.Should().BeEquivalentTo(new { WaitConfirmed = true, Reason = (string?)null });
        kit.Topology.Waits.Should().Be(2);
    }

    [Fact]
    public async Task A_side_is_unconfirmed_only_after_every_attempt_answers_zero()
    {
        await using var kit = await KitAsync();
        await using var probe = Probe(kit, wait: 0);

        var reading = await probe.ProbeAsync(Ct);

        reading.Reason.Should().StartWith(InstanceDurabilityProbe.WaitUnconfirmed + ":");
        kit.Topology.Waits.Should().Be(3);
    }

    [Fact]
    public async Task A_refused_wait_is_unconfirmed()
    {
        Assert.SkipUnless(fixture.Enabled && fixture.SupportsAcl, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        await using var admin = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");
        var server = admin.GetServer(admin.GetEndPoints()[0]);
        var user = $"nowait{Guid.NewGuid():N}";
        await server.ExecuteAsync("ACL", "SETUSER", user, "on", ">nowaitpw", "~*", "&*", "+@all", "-wait");
        try
        {
            await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, connectionString: $"{fixture.ConnectionString},allowAdmin=true,user={user},password=nowaitpw", marked: Marked);
            kit.Topology.Info = (_, text) => HealthyPersistence + text;
            await using var probe = new InstanceDurabilityProbe(
                RecordSide.Dst, kit.Group, kit.Names, kit.Topology, GenerationsOf(kit), () => true, new InstanceDurabilityProbeOptions(), kit.Time, kit.Marks?.Key);

            var reading = await probe.ProbeAsync(Ct);

            reading.WaitConfirmed.Should().BeFalse();
            reading.Reason.Should().StartWith(InstanceDurabilityProbe.WaitUnconfirmed + ":");
        }
        finally
        {
            await server.ExecuteAsync("ACL", "DELUSER", user);
        }
    }

    [Fact]
    public async Task A_lost_connection_says_nothing_about_the_wait()
    {
        await using var kit = await KitAsync();
        kit.Topology.BeforeWait = (_, _) => Task.FromException(new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "lost"));
        await using var probe = Probe(kit, wait: 1);

        var reading = await probe.ProbeAsync(Ct);

        reading.WaitConfirmed.Should().BeFalse();
        reading.Reason.Should().StartWith(InstanceDurabilityProbe.ProbeFailed + ":");
        InstanceDurabilityProbe.SaysWaitFails(reading.Reason).Should().BeFalse();
    }

    [Fact]
    public async Task A_lease_lost_after_the_checks_sends_no_probe_write_and_serves_no_proof()
    {
        await using var kit = await KitAsync();
        var asks = 0;
        await using var probe = Probe(kit, wait: 1, holdsLease: () => Interlocked.Increment(ref asks) == 1);

        var reading = await probe.ProbeAsync(Ct);

        reading.Reason.Should().StartWith(InstanceDurabilityProbe.LeaseLost);
        reading.Proof.Should().BeNull();
        (await kit.Db.KeyExistsAsync(kit.Names.DurabilityProbe(kit.Group, 0))).Should().BeFalse();
        (await probe.ReadWaitProofAsync(Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_proof_is_not_served_once_the_lease_is_lost()
    {
        await using var kit = await KitAsync();
        var holds = true;
        await using var probe = Probe(kit, wait: 1, holdsLease: () => holds);
        (await probe.ProbeAsync(Ct)).Proof.Should().NotBeNull();

        holds = false;

        (await probe.ReadWaitProofAsync(Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_write_proven_on_a_connection_of_another_generation_gives_no_proof()
    {
        await using var kit = await KitAsync();
        var generations = new FakeGenerations();
        await using var probe = Probe(kit, wait: 1, generations: generations);

        var reading = await probe.ProbeAsync(Ct);

        reading.Proof.Should().BeNull();
        reading.Reason.Should().StartWith(InstanceDurabilityProbe.ProbeFailed + ":");
    }

    [Fact]
    public async Task A_slot_map_that_moves_during_the_probe_gives_no_proof()
    {
        await using var kit = await KitAsync();
        kit.Topology.Layout = (layout, read) => read == 1 ? layout : new ClusterLayout([.. layout.Masters.Select(master => master with { Slots = [new SlotRange(0, 1)] })]);
        await using var probe = Probe(kit, wait: 1);

        var reading = await probe.ProbeAsync(Ct);

        reading.Should().BeEquivalentTo(new { Reason = InstanceDurabilityProbe.TopologyChanged, Proof = (InstanceWaitProof?)null, WaitConfirmed = false });
    }

    [Fact]
    public async Task A_wait_that_fails_while_the_slot_map_moves_says_nothing_about_the_wait()
    {
        await using var kit = await KitAsync();
        kit.Topology.Layout = (layout, read) => read == 1 ? layout : new ClusterLayout([.. layout.Masters.Select(master => master with { Slots = [new SlotRange(0, 1)] })]);
        await using var probe = Probe(kit, wait: 0);

        var reading = await probe.ProbeAsync(Ct);

        reading.Reason.Should().Be(InstanceDurabilityProbe.TopologyChanged);
    }

    // A tagged prefix fixes the slot. The names refuse a prefix that makes Redis hash the whole key, so only the connection has one in the second row.
    [Theory]
    [InlineData("{app}:", "{app}:", InstanceDurabilityProbe.NoPrimary)]
    [InlineData("{}app:", "", InstanceDurabilityProbe.ProbeFailed)]
    public async Task A_cluster_primary_that_cannot_be_probed_confirms_nothing(string prefix, string namesPrefix, string reason)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, prefix: prefix, connectionString: fixture.ConnectionString + ",allowAdmin=true", marked: Marked);
        kit.Topology.Probe = _ => new MasterProbe(1, "noeviction");
        kit.Topology.Info = (_, text) => HealthyPersistence + text;
        kit.Topology.Wait = (_, _) => 1;
        kit.Topology.Layout = (layout, _) => new ClusterLayout([.. layout.Masters.Select(master => master with { Slots = [new SlotRange(0, 1)] })]);
        var names = new MoveKeyNames(namesPrefix, kit.Names.LibraryPrefix, cluster: true);
        await using var probe = new InstanceDurabilityProbe(
            RecordSide.Dst, kit.Group, names, kit.Topology, GenerationsOf(kit), () => true, new InstanceDurabilityProbeOptions(), kit.Time, kit.Marks?.Key);

        var reading = await probe.ProbeAsync(Ct);

        reading.Reason.Should().StartWith(reason);
        reading.Proof.Should().BeNull();
    }

    [Fact]
    public async Task A_side_whose_generation_cannot_be_read_is_not_probed()
    {
        await using var kit = await KitAsync();
        var generations = new FakeGenerations();
        generations.Set(RecordSide.Dst, null);
        await using var probe = Probe(kit, wait: 1, generations: generations);

        (await probe.ProbeAsync(Ct)).Reason.Should().Be(InstanceDurabilityProbe.GenerationUnreadable);
    }

    [Fact]
    public async Task The_probe_closes_its_dedicated_connections_on_dispose()
    {
        await using var kit = await KitAsync();
        var probe = Probe(kit, wait: 1);
        (await probe.ProbeAsync(Ct)).Proof.Should().NotBeNull();

        await probe.DisposeAsync();

        (await probe.ReadWaitProofAsync(Ct)).Should().BeNull();
    }

    [Fact]
    public async Task A_closed_probe_is_not_probed_again()
    {
        await using var kit = await KitAsync();
        var probe = Probe(kit, wait: 1);
        await probe.DisposeAsync();

        var reading = await probe.ProbeAsync(Ct);

        reading.Proof.Should().BeNull();
        reading.Reason.Should().Be(InstanceDurabilityProbe.Closed);
        kit.Topology.Waits.Should().Be(0);
    }

    [Fact]
    public async Task A_slow_primary_among_many_holds_one_slot_while_the_others_are_probed_within_the_limit()
    {
        await using var kit = await KitAsync();
        kit.Topology.Layout = (layout, _) => new ClusterLayout([.. Enumerable.Range(0, ManyPrimaries).Select(i => layout.Masters[0] with { Slots = [new SlotRange(i * 100, (i * 100) + 99)] })]);
        // The first WAIT is held until every other primary was answered.
        var others = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int waits = 0, answered = 0, inFlight = 0, most = 0;
        kit.Topology.TransactionInfo = (_, text) =>
        {
            InterlockedMax(ref most, Interlocked.Increment(ref inFlight));
            return text;
        };
        kit.Topology.BeforeWait = (_, _) => Interlocked.Increment(ref waits) == 1 ? others.Task : Task.CompletedTask;
        kit.Topology.Wait = (_, _) =>
        {
            Interlocked.Decrement(ref inFlight);
            if (Interlocked.Increment(ref answered) == ManyPrimaries - 1)
            {
                others.TrySetResult();
            }

            return 1;
        };
        await using var probe = Probe(kit, wait: 1);

        var reading = await probe.ProbeAsync(Ct);

        reading.Should().BeEquivalentTo(new { WaitConfirmed = true, AppendOnly = true, Reason = (string?)null });
        reading.Proof!.Primaries.Should().HaveCount(ManyPrimaries);
        most.Should().BeInRange(2, new InstanceDurabilityProbeOptions().Concurrency);
    }

    [Fact]
    public async Task A_primary_with_a_real_replica_and_append_only_on_gives_a_proof()
    {
        var primary = Environment.GetEnvironmentVariable(PrimaryVariable);
        var replica = Environment.GetEnvironmentVariable(ReplicaVariable);
        Assert.SkipUnless(primary is not null && replica is not null, $"Set {PrimaryVariable} and {ReplicaVariable} to a primary with append only on and its one replica.");
        ReplicaGuard.RequireOnlyReplica(primary, replica);
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, connectionString: primary + ",allowAdmin=true", marked: Marked);
        await using var probe = new InstanceDurabilityProbe(
            RecordSide.Dst, kit.Group, kit.Names, kit.Topology, GenerationsOf(kit), () => true, new InstanceDurabilityProbeOptions(), kit.Time, kit.Marks?.Key);

        var reading = await probe.ProbeAsync(Ct);

        reading.Should().BeEquivalentTo(new { WaitConfirmed = true, AppendOnly = true, Reason = (string?)null });
        reading.Proof.Should().NotBeNull();
    }

    private protected static InstanceDurabilityProbe Probe(StateKit kit, long wait, Func<bool>? holdsLease = null, IGenerationSource? generations = null)
    {
        kit.Topology.Wait ??= (_, _) => wait;
        return new InstanceDurabilityProbe(
            RecordSide.Dst, kit.Group, kit.Names, kit.Topology, generations ?? GenerationsOf(kit), holdsLease ?? (() => true), new InstanceDurabilityProbeOptions(), kit.Time, kit.Marks?.Key);
    }

    private protected async Task<StateKit> KitAsync(int replicas = 1, string persistence = HealthyPersistence)
    {
        var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, connectionString: fixture.ConnectionString + ",allowAdmin=true", marked: Marked);
        kit.Topology.Probe = _ => new MasterProbe(replicas, "noeviction");
        kit.Topology.Info = (_, text) => persistence + text;
        return kit;
    }

    private static void InterlockedMax(ref int target, int value)
    {
        var seen = Volatile.Read(ref target);
        while (value > seen && Interlocked.CompareExchange(ref target, value, seen) is var actual && actual != seen)
        {
            seen = actual;
        }
    }

    private static IGenerationSource GenerationsOf(StateKit kit) => kit.Marks is { } marks ? marks.Generations : new GenerationReader(_ => kit.Mux);
}
