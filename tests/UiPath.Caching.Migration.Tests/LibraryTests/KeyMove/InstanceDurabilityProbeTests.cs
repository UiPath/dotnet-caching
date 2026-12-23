using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using ClusterLayout = UiPath.Caching.Migration.KeyMove.ClusterLayout;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class InstanceDurabilityProbeTests(RedisContainerFixture fixture)
{
    private const string HealthyPersistence = "\r\naof_enabled:1\r\naof_last_write_status:ok\r\naof_last_bgrewrite_status:ok\r\naof_rewrite_in_progress:0\r\naof_rewrite_scheduled:0\r\n";
    private const string AppendOnlyDisabled = "\r\naof_enabled:0\r\n";
    private const string PrimaryVariable = "PROBE_PRIMARY_CONNECTION_STRING";
    private const string ReplicaVariable = "PROBE_REPLICA_CONNECTION_STRING";
    private const int ManyPrimaries = 24;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_probe_write_a_replica_acknowledges_on_every_primary_gives_a_proof_of_the_current_generation()
    {
        await using var kit = await KitAsync();
        await using var probe = Probe(kit, wait: 1);
        var generation = await new GenerationReader(_ => kit.Mux).ReadAsync(RecordSide.Dst, Ct);

        var reading = await probe.ProbeAsync(Ct);

        reading.Should().BeEquivalentTo(new { WaitConfirmed = true, AppendOnly = true, Reason = (string?)null });
        reading.Proof!.Generation.Should().Be(generation);
        reading.Proof.Primaries.Should().ContainSingle();
        (await probe.ReadWaitProofAsync(Ct)).Should().Be(reading.Proof);
        var key = kit.Names.DurabilityProbe(kit.Group, 0);
        (await kit.Db.KeyTimeToLiveAsync(key)).Should().NotBeNull().And.BeLessThanOrEqualTo(TimeSpan.FromMinutes(1));
    }

    [Fact]
    public async Task A_probe_write_stays_outside_the_connection_key_prefix()
    {
        const string prefix = "{app}:";
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, prefix: prefix, connectionString: fixture.ConnectionString + ",allowAdmin=true");
        kit.Topology.Probe = _ => new MasterProbe(1, "noeviction");
        kit.Topology.Info = (_, text) => HealthyPersistence + text;
        await using var probe = Probe(kit, wait: 1);

        (await probe.ProbeAsync(Ct)).Reason.Should().BeNull();

        var key = kit.Names.DurabilityProbe(kit.Group, 0);
        (await kit.Db.KeyExistsAsync(key)).Should().BeTrue();
        (await kit.ControlDb.KeyExistsAsync(key)).Should().BeFalse("a probe under the prefix is a record of the destination inventory and can leave its primary");
    }

    [Fact]
    public async Task The_probe_of_every_cluster_primary_stays_on_it_under_a_tagged_connection_prefix()
    {
        await using var kit = await StateKit.ClusterAsync(true, prefix: "{app}:");
        var masters = (await kit.Real.ReadLayoutAsync(Ct)).Masters.Where(master => master.Slots.Count > 0).ToArray();
        masters.Length.Should().BeGreaterThan(1);

        foreach (var master in masters)
        {
            await using var channel = await kit.Real.OpenAsync(master.Endpoint, Ct);
            var owner = await channel.ProbeOwnerAsync(kit.Names.DurabilityProbe(kit.Group, master.Slots[0].From));

            EndPointMatch.Same(owner!, master.Endpoint).Should().BeTrue($"the probe of {master.Endpoint} is owned by {owner}");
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
    public async Task A_primary_whose_append_only_file_is_off_is_reported_apart_from_the_wait_and_gets_no_probe_write()
    {
        await using var kit = await KitAsync(persistence: AppendOnlyDisabled);
        await using var probe = Probe(kit, wait: 1);

        var reading = await probe.ProbeAsync(Ct);

        reading.Should().BeEquivalentTo(new { WaitConfirmed = false, AppendOnly = false, Proof = (InstanceWaitProof?)null });
        reading.Reason.Should().StartWith(InstanceDurabilityProbe.AppendOnlyOff + ":");
        (await kit.Db.KeyExistsAsync(kit.Names.DurabilityProbe(kit.Group, 0))).Should().BeFalse();
    }

    [Fact]
    public async Task A_primary_with_no_connected_replica_gets_no_probe_write()
    {
        await using var kit = await KitAsync(replicas: 0);
        await using var probe = Probe(kit, wait: 1);

        var reading = await probe.ProbeAsync(Ct);

        reading.WaitConfirmed.Should().BeFalse();
        reading.Reason.Should().StartWith(InstanceDurabilityProbe.NoReplica + ":");
        (await kit.Db.KeyExistsAsync(kit.Names.DurabilityProbe(kit.Group, 0))).Should().BeFalse();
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
        reading.Reason.Should().StartWith(InstanceDurabilityProbe.WaitUnconfirmed + ":");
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
    public async Task A_slow_primary_among_many_holds_one_slot_while_the_others_are_probed_within_the_limit()
    {
        await using var kit = await KitAsync();
        kit.Topology.Layout = (layout, _) => new ClusterLayout([.. Enumerable.Range(0, ManyPrimaries).Select(i => layout.Masters[0] with { Slots = [new SlotRange(i * 100, (i * 100) + 99)] })]);
        // The first WAIT is held until every other primary was answered.
        var others = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int waits = 0, answered = 0, inFlight = 0, most = 0;
        kit.Topology.Probe = _ =>
        {
            var now = Interlocked.Increment(ref inFlight);
            InterlockedMax(ref most, now);
            return new MasterProbe(1, "noeviction");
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
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, connectionString: primary + ",allowAdmin=true");
        await using var probe = new InstanceDurabilityProbe(
            RecordSide.Dst, kit.Group, kit.Names, kit.Topology, new GenerationReader(_ => kit.Mux), () => true, new InstanceDurabilityProbeOptions(), kit.Time);

        var reading = await probe.ProbeAsync(Ct);

        reading.Should().BeEquivalentTo(new { WaitConfirmed = true, AppendOnly = true, Reason = (string?)null });
        reading.Proof.Should().NotBeNull();
    }

    private static void InterlockedMax(ref int target, int value)
    {
        var seen = Volatile.Read(ref target);
        while (value > seen && Interlocked.CompareExchange(ref target, value, seen) is var actual && actual != seen)
        {
            seen = actual;
        }
    }

    private static InstanceDurabilityProbe Probe(StateKit kit, long wait, Func<bool>? holdsLease = null, IGenerationSource? generations = null)
    {
        kit.Topology.Wait ??= (_, _) => wait;
        return new InstanceDurabilityProbe(
            RecordSide.Dst, kit.Group, kit.Names, kit.Topology, generations ?? new GenerationReader(_ => kit.Mux), holdsLease ?? (() => true), new InstanceDurabilityProbeOptions(), kit.Time);
    }

    private async Task<StateKit> KitAsync(int replicas = 1, string persistence = HealthyPersistence)
    {
        var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, connectionString: fixture.ConnectionString + ",allowAdmin=true");
        kit.Topology.Probe = _ => new MasterProbe(replicas, "noeviction");
        kit.Topology.Info = (_, text) => persistence + text;
        return kit;
    }
}
