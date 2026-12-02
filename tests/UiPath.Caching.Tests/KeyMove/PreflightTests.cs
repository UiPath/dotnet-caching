using UiPath.Caching.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class PreflightTests(RedisContainerFixture fixture)
{
    private static readonly KeyMoveStateOptions Attested = new() { ExpectedReplicasPerMaster = 0, EvictionPolicyAttested = true };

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
    public async Task A_connection_that_cannot_read_the_policy_blocks_start_but_not_replica_checks()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true);

        var unknown = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);
        var replicaCheck = await kit.Preflight.CheckAsync(replicasOnly: true, CancellationToken.None);

        unknown.Failures.Select(f => f.Code).Should().Equal("eviction_policy_unknown");
        replicaCheck.Ok.Should().BeTrue();
        replicaCheck.Memory.Should().BeEmpty();
    }

    [Fact]
    public async Task A_known_unsafe_policy_blocks_start_even_when_configuration_attests_safety()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, Attested);
        kit.Topology.Probe = _ => new MasterProbe(0, "allkeys-lru");

        (await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None)).Failures.Should().ContainSingle().Which.Code.Should().Be("eviction_policy");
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
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 2, EvictionPolicyAttested = true });
        kit.Topology.Probe = _ => new MasterProbe(1, "noeviction");

        var result = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("replica_unhealthy");
        kit.Topology.Probe = _ => new MasterProbe(2, "noeviction");
        (await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None)).Ok.Should().BeTrue();
    }

    [Fact]
    public async Task A_standalone_connection_with_no_configured_replica_count_fails_instead_of_guessing()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { EvictionPolicyAttested = true });

        var result = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);

        result.Failures.Should().ContainSingle().Which.Code.Should().Be("replicas_unknown");
    }

    [Fact]
    public async Task Every_master_of_a_cluster_is_checked()
    {
        await using var kit = await StateKit.ClusterAsync(useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicyAttested = true });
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
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicyAttested = true, ClockSkewBound = TimeSpan.FromSeconds(2) });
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
        var options = new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicyAttested = true, ClockSkewBound = TimeSpan.FromSeconds(2), ClockSkewCheckInterval = TimeSpan.FromSeconds(10) };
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
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 0, EvictionPolicyAttested = true, ClockSkewBound = Timeout.InfiniteTimeSpan });
        kit.Topology.Clock = _ => throw new InvalidOperationException("the clock must not be read");

        var result = await kit.Preflight.CheckAsync(replicasOnly: false, CancellationToken.None);

        result.Ok.Should().BeTrue();
    }
}
