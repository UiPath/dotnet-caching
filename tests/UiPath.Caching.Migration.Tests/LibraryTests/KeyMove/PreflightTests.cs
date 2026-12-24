using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using ClusterLayout = UiPath.Caching.Migration.KeyMove.ClusterLayout;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class PreflightTests(RedisContainerFixture fixture)
{
    private static readonly KeyMoveStateOptions Attested = new() { ExpectedReplicasPerMaster = 0, EvictionPolicy = "noeviction" };

    [Theory]
    [InlineData("1", "ok", "ok", "0", "0", true)]
    [InlineData("1", "err", "ok", "0", "0", false)]
    [InlineData("1", "ok", "err", "0", "0", false)]
    [InlineData("1", "ok", "ok", "1", "0", false)]
    [InlineData("1", "ok", "ok", "0", "1", false)]
    [InlineData("0", "ok", "ok", "0", "0", false)]
    public void Instance_preflight_requires_a_completed_healthy_append_only_file(string enabled, string write, string rewrite, string running, string scheduled, bool healthy)
    {
        var info = $"aof_enabled:{enabled}\naof_last_write_status:{write}\naof_last_bgrewrite_status:{rewrite}\naof_rewrite_in_progress:{running}\naof_rewrite_scheduled:{scheduled}\n";

        PreflightChecker.AppendOnlyHealthy(info).Should().Be(healthy);
    }

    [Theory]
    [InlineData("aof_enabled")]
    [InlineData("aof_last_write_status")]
    [InlineData("aof_last_bgrewrite_status")]
    [InlineData("aof_rewrite_in_progress")]
    [InlineData("aof_rewrite_scheduled")]
    public void An_append_only_report_without_a_field_is_not_healthy(string missing)
    {
        var fields = new Dictionary<string, string>
        {
            ["aof_enabled"] = "1",
            ["aof_last_write_status"] = "ok",
            ["aof_last_bgrewrite_status"] = "ok",
            ["aof_rewrite_in_progress"] = "0",
            ["aof_rewrite_scheduled"] = "0",
        };
        fields.Remove(missing);

        PreflightChecker.AppendOnlyHealthy(string.Concat(fields.Select(field => $"{field.Key}:{field.Value}\n"))).Should().BeFalse();
    }

    [Theory]
    [InlineData("used_memory_dataset:40", null)]
    [InlineData("used_memory:100\r\nused_memory_startup:20\r\nused_memory_overhead:40\r\nused_memory_dataset:40", 80L)]
    [InlineData("used_memory:100\r\nused_memory_overhead:40", 100L)]
    [InlineData("used_memory:100\r\nused_memory_startup:120", 100L)]
    [InlineData("used_memory:100", 100L)]
    [InlineData("used_memory_rss:100", null)]
    public void The_source_dataset_uses_only_available_info_memory_fields(string info, long? expected) =>
        PrimaryMemory.DatasetBytesFromInfo(info + "\r\n").Should().Be(expected);

    [Fact]
    public async Task Instance_preflight_labels_memory_at_read_time_and_checks_replica_and_layout_evidence()
    {
        var options = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 1, EvictionPolicy = "noeviction" };
        await using var kit = await StateKit.StandaloneAsync(fixture, true, options);
        var preflight = new PreflightChecker(kit.Topology, options, kit.Time);
        kit.Time.Advance(TimeSpan.FromMinutes(3));
        kit.Topology.Probe = _ => new MasterProbe(0, "noeviction");
        var result = await preflight.CheckInstanceAsync(RecordSide.Src, kit.Time, TestContext.Current.CancellationToken);

        result.Failures.Should().BeEmpty("the gate that has the mode of the side judges the replicas");
        var judged = await PreflightChecker.WithReplicaVerdictsAsync(result, () => ValueTask.FromResult(false));
        judged.Failures.Should().ContainSingle().Which.Code.Should().Be("replica_unhealthy");
        var sample = result.Memory.Should().ContainSingle().Subject;
        sample.Side.Should().Be(RecordSide.Src);
        sample.At.Should().Be(kit.Time.GetUtcNow());
        sample.Memory.UsedBytes.Should().BePositive();
        sample.DatasetBytes.Should().BePositive();
        sample.DatasetKeys.Should().NotBeNull();
        sample.AppendOnly.Should().NotBeNull();

        kit.Topology.Layout = (layout, _) => layout.WithUnsettled([1]);
        var unsettled = await preflight.CheckInstanceAsync(RecordSide.Dst, kit.Time, TestContext.Current.CancellationToken);
        unsettled.Failures.Should().ContainSingle().Which.Code.Should().Be("cluster_layout_incomplete");
        unsettled.Memory.Should().BeEmpty();
    }

    [Fact]
    public async Task An_in_place_side_without_a_count_still_blocks()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { EvictionPolicy = "noeviction" });

        var result = await kit.Preflight.CheckAsync(replicasOnly: true, CancellationToken.None);

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("replicas_unknown");
    }

    [Fact]
    public async Task An_in_place_side_that_refuses_ROLE_does_not_start_with_a_count_of_zero()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicy = "noeviction" });
        var refusal = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'role' command");
        kit.Topology.Probe = _ => new MasterProbe(null, "noeviction") { RoleRefusal = refusal };

        var check = () => kit.Preflight.CheckAsync(replicasOnly: true, CancellationToken.None);

        (await check.Should().ThrowAsync<RedisServerException>()).Which.Should().BeSameAs(refusal);
    }

    [Fact]
    public async Task The_destination_of_an_instance_move_that_refuses_WAIT_is_still_read()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        kit.Topology.Probe = _ => new MasterProbe(0, null);
        kit.Topology.BeforeWait = (_, _) => throw RefusedWait();

        var result = await kit.Preflight.CheckAsync(replicasOnly: false, readMemoryLimit: true, CancellationToken.None, destinationConfirms: () => ValueTask.FromResult(false));

        result.Failures.Should().BeEmpty("the durability probe judges the replicas, and the policy comes from the INFO read after WAIT");
        result.Memory.Should().ContainSingle().Which.UsedBytes.Should().BePositive();
    }

    [Fact]
    public async Task An_in_place_side_that_refuses_WAIT_does_not_start()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, Attested);
        kit.Topology.BeforeWait = (_, _) => throw RefusedWait();

        var result = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("wait_unavailable");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_WAIT_the_destination_does_not_answer_still_blocks(bool timeout)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, Attested);
        Exception failure = timeout
            ? new RedisTimeoutException(CommandFlags.None, "The WAIT timed out.", CommandStatus.Sent)
            : new RedisConnectionException(ConnectionFailureType.SocketFailure, CommandFlags.None, "The connection was lost.");
        kit.Topology.BeforeWait = (_, _) => throw failure;

        var result = await kit.Preflight.CheckAsync(replicasOnly: false, readMemoryLimit: true, CancellationToken.None, destinationConfirms: () => ValueTask.FromResult(false));

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("wait_unavailable");
    }

    [Theory]
    [InlineData(9)]
    [InlineData(11)]
    public async Task Instance_preflight_rejects_a_gap_or_overlap_in_complete_layout(int secondStart)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true, Attested);
        kit.Topology.Layout = (layout, _) => new ClusterLayout([layout.Masters[0] with { Slots = [new SlotRange(0, 9), new SlotRange(secondStart, HashSlot.Count - 1)] }]);

        var result = await kit.Preflight.CheckInstanceAsync(RecordSide.Src, kit.Time, TestContext.Current.CancellationToken);

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("cluster_layout_incomplete");
        result.Memory.Should().BeEmpty();
    }

    [Fact]
    public async Task The_generation_read_is_refused_without_an_admin_connection_as_the_client_inventory_is()
    {
        Assert.SkipUnless(fixture.Enabled && !fixture.IsCluster, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        await using var plain = await SettledConnections.ConnectAsync(fixture.ConnectionString);
        await using var admin = await SettledConnections.ConnectAsync(fixture.ConnectionString + ",allowAdmin=true");

        var refused = () => RedisGenerationInfo.ReadAsync(plain.GetServers().Single(), TestContext.Current.CancellationToken);
        var clients = () => plain.GetServers().Single().ClientListAsync();

        await refused.Should().ThrowAsync<RedisCommandException>();
        await clients.Should().ThrowAsync<RedisCommandException>();
        RedisGenerationInfo.ParsePrimary(await RedisGenerationInfo.ReadAsync(admin.GetServers().Single(), TestContext.Current.CancellationToken)).Should().NotBeNull();
    }

    [Theory]
    [InlineData("endpoint")]
    [InlineData("replicas")]
    [InlineData("node_id")]
    [InlineData("epoch")]
    public async Task Instance_preflight_rejects_a_changed_layout_after_reading_the_evidence(string change)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, true, Attested);
        kit.Topology.Layout = (layout, read) =>
        {
            var master = layout.Masters[0];
            var changed = change switch
            {
                "endpoint" => master with { Endpoint = new System.Net.DnsEndPoint("127.0.0.1", 1) },
                "replicas" => master with { ConfiguredReplicas = 2 },
                "node_id" => master with { NodeId = "other" },
                _ => master with { ConfigEpoch = 9 },
            };
            return read == 1 ? layout : new ClusterLayout([changed]);
        };

        var result = await kit.Preflight.CheckInstanceAsync(RecordSide.Dst, kit.Time, TestContext.Current.CancellationToken);

        result.Memory.Should().ContainSingle();
        result.Failures.Should().ContainSingle().Which.Code.Should().Be("cluster_layout_changed");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_server_that_runs_the_protocol_passes_in_script_and_fallback_mode(bool useScripts)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts, Attested);

        var result = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);

        result.Ok.Should().BeTrue(string.Join(", ", result.Failures.Select(f => f.Code)));
        var primary = result.Memory.Should().ContainSingle().Subject;
        primary.UsedBytes.Should().BePositive();
        primary.MaxBytes.Should().BeGreaterThanOrEqualTo(0);
    }

    [Fact]
    public async Task A_key_move_start_is_refused_when_the_application_connection_cannot_read_the_run_id()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, Attested);
        kit.Topology.IdentityReadable = _ => false;

        var key = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);
        var replicas = await kit.Preflight.CheckAsync(replicasOnly: true, CancellationToken.None);

        key.Failures.Should().ContainSingle().Which.Code.Should().Be(PreflightChecker.ServerIdentityUnreadable);
        replicas.Ok.Should().BeTrue("the replica check does not read the run id");
    }

    [Fact]
    public async Task A_policy_the_probe_cannot_read_comes_from_the_info_of_the_dedicated_connection_before_the_attested_one()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        await using var attested = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicy = "volatile-lru" });
        kit.Topology.Probe = _ => new MasterProbe(0, null);
        attested.Topology.Probe = _ => new MasterProbe(0, null);

        var read = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);
        var mismatch = await attested.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);
        var replicaCheck = await attested.Preflight.CheckAsync(replicasOnly: true, CancellationToken.None);

        read.Ok.Should().BeTrue("the test server runs noeviction: " + string.Join(", ", read.Failures.Select(f => f.Detail)));
        mismatch.Failures.Select(f => f.Code).Should().Equal("eviction_policy_mismatch");
        replicaCheck.Ok.Should().BeTrue();
        replicaCheck.Memory.Should().BeEmpty();
    }

    [Fact]
    public async Task A_known_unsafe_policy_blocks_start_even_when_configuration_attests_safety()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, Attested);
        kit.Topology.Probe = _ => new MasterProbe(0, "allkeys-lru");

        (await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None)).Failures.Select(f => f.Code).Should().Equal("eviction_policy_mismatch", "eviction_policy");
    }

    [Theory]
    [InlineData("noeviction", true)]
    [InlineData("volatile-lru", true)]
    [InlineData("volatile-ttl", true)]
    [InlineData("allkeys-lru", false)]
    [InlineData("allkeys-random", false)]
    public async Task Only_noeviction_and_the_volatile_policies_keep_a_control_record(string policy, bool passes)
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);
        kit.Topology.Probe = _ => new MasterProbe(0, policy);

        var result = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);

        result.Ok.Should().Be(passes);
        if (!passes)
        {
            result.Failures.Should().ContainSingle().Which.Code.Should().Be("eviction_policy");
            (await kit.Preflight.CheckAsync(replicasOnly: true, CancellationToken.None)).Ok.Should().BeTrue();
        }
    }

    [Fact]
    public async Task A_master_with_fewer_replicas_connected_than_configured_is_unhealthy()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 2, EvictionPolicy = "noeviction" });
        kit.Topology.Probe = _ => new MasterProbe(1, "noeviction");

        var result = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("replica_unhealthy");
        kit.Topology.Probe = _ => new MasterProbe(2, "noeviction");
        (await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None)).Ok.Should().BeTrue();
    }

    [Fact]
    public async Task A_standalone_connection_with_no_configured_replica_count_fails_instead_of_guessing()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { EvictionPolicy = "noeviction" });

        var result = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("replicas_unknown");
    }

    [Fact]
    public async Task Every_master_of_a_cluster_is_checked()
    {
        await using var kit = await StateKit.ClusterAsync(useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicy = "noeviction" });
        var seen = new List<string>();
        kit.Topology.Probe = master =>
        {
            lock (seen)
            {
                seen.Add(master.ToString()!);
            }

            return null;
        };

        var result = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);

        result.Ok.Should().BeTrue(string.Join(", ", result.Failures.Select(f => f.Detail)));
        seen.Distinct().Should().HaveCount(3);
        result.Memory!.Select(p => p.Endpoint.ToString()).Should().BeEquivalentTo(seen);
    }

    [Fact]
    public async Task A_master_whose_clock_is_past_the_bound_blocks_the_start_and_one_at_the_bound_does_not()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicy = "noeviction", ClockSkewBound = TimeSpan.FromSeconds(2) });
        kit.Topology.Clock = _ => new ClockReading(TimeSpan.FromSeconds(-1.9), TimeSpan.FromSeconds(0.1));
        (await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None)).Ok.Should().BeTrue();

        kit.Topology.Clock = _ => new ClockReading(TimeSpan.FromSeconds(-1.9), TimeSpan.FromSeconds(0.2));
        var result = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("clock_skew");
    }

    [Fact]
    public async Task A_clock_that_cannot_be_read_blocks_the_start()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, Attested);
        kit.Topology.Clock = _ => throw new TimeoutException("no TIME");

        var result = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("clock_skew");
    }

    [Fact]
    public async Task A_clock_that_gives_no_usable_reading_blocks_the_start()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, Attested);
        kit.Topology.Clock = _ => null;

        var result = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("clock_skew");
    }

    [Fact]
    public async Task A_clock_read_that_never_comes_back_fails_the_start_within_the_read_timeout()
    {
        var options = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicy = "noeviction", ClockSkewBound = TimeSpan.FromSeconds(2), ClockSkewCheckInterval = TimeSpan.FromSeconds(10) };
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, options);
        kit.Topology.ClockRead = (_, token) => new TaskCompletionSource<ClockReading?>().Task.WaitAsync(token);
        var time = new ManualTimeProvider();
        var check = new PreflightChecker(kit.Topology, options, time).CheckAsync(replicasOnly: false, TestContext.Current.CancellationToken);

        await time.WhenTimerScheduledAsync();
        time.Advance(options.ClockSkewReadTimeout);

        var result = await check.WaitAsync(TimeSpan.FromSeconds(20), TestContext.Current.CancellationToken);
        var failure = result.Failures.Should().ContainSingle().Subject;
        failure.Code.Should().Be("clock_skew");
        failure.Detail.Should().Contain("not read within");
    }

    [Fact]
    public async Task A_check_that_is_turned_off_reads_no_clock()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicy = "noeviction", ClockSkewBound = Timeout.InfiniteTimeSpan });
        kit.Topology.Clock = _ => throw new InvalidOperationException("the clock must not be read");

        var result = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);

        result.Ok.Should().BeTrue();
    }

    private static RedisServerException RefusedWait() =>
        new(RedisErrorKind.None, CommandFlags.None, "NOPERM this user has no permissions to run the 'wait' command");
}
