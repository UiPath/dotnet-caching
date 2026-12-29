using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The cases of the barriers of a transition on a real server with the mark in the place of the replication id, and the cases that only this form has.</summary>
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class StateBarrierProofMarkTests(RedisContainerFixture fixture) : StateBarrierProofTests(fixture)
{
    private readonly RedisContainerFixture _fixture = fixture;

    protected override bool Marked => true;

    [Fact]
    public async Task A_run_before_the_first_mark_repeats_its_first_barrier_only()
    {
        await using var kit = await StateKit.StandaloneAsync(_fixture, useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 1, BarrierWait = TimeSpan.FromMilliseconds(50) }, marked: true);
        var init = await kit.InitAsync("a");
        await kit.ControlDb.KeyDeleteAsync(kit.Names.Mark);
        kit.Topology.Wait = (_, _) => 1;

        var result = await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), StateKit.TargetFrom(init, "S1", "fwd", 0), null, CancellationToken.None);

        result.Should().Be(new TransitionResult(TransitionOutcome.Completed));
        kit.Topology.Execs.Should().Be(6, "the first write had no mark that a later read could be compared with");
        kit.Topology.Waits.Should().Be(5);
    }

    [Fact]
    public async Task On_a_cluster_with_a_hash_tag_a_connection_replaced_before_the_wait_is_not_confirmed_and_the_barrier_runs_again()
    {
        await using var kit = await StateKit.ClusterAsync(useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 1, BarrierWait = TimeSpan.FromMilliseconds(50) }, prefix: "{mark-proof}:", marked: true);
        await using var admin = await StackExchange.Redis.ConnectionMultiplexer.ConnectAsync(Environment.GetEnvironmentVariable("REDIS_CLUSTER_CONNECTION_STRING") + ",allowAdmin=true");
        var init = await kit.InitAsync("a");
        var waits = 0;
        kit.Topology.Wait = (_, _) => 1;
        kit.Topology.BeforeWait = async (endpoint, server) =>
        {
            if (Interlocked.Increment(ref waits) == 2)
            {
                await RedisSignals.ReplaceConnectionAsync(kit.Topology.ConnectionFor(endpoint), admin, server);
            }
        };

        var result = await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), StateKit.TargetFrom(init, "S1", "fwd", 0), null, CancellationToken.None);

        result.Should().Be(new TransitionResult(TransitionOutcome.Completed));
        kit.Topology.Waits.Should().Be(6, "one barrier ran twice");
        (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!.Durable.Should().BeTrue();
    }
}
