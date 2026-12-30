using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// Needs a replica of the server in REDIS_CONNECTION_STRING at REDIS_REPLICA_CONNECTION_STRING, started with --enable-debug-command yes so a test can stop it from acknowledging:
// docker run -d --network host redis:7.4 redis-server --port 6391 --replicaof 127.0.0.1 6379 --enable-debug-command yes
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class ReplicaBarrierTests(RedisContainerFixture fixture)
{
    public static TheoryData<string> Repeats => ["ctlsync", "ctlcommit", "gate", "durable", "allack", "transit"];

    [Theory]
    [MemberData(nameof(Repeats))]
    public async Task A_wait_after_a_repeat_waits_for_a_replica_whose_ack_is_delayed(string kind)
    {
        await using var rig = await RigAsync();
        var repeat = await rig.PrepareAsync(kind);
        await rig.Confirmed();

        var held = await rig.WaitedAfterAsync(repeat, TestContext.Current.CancellationToken);

        held.Should().BeTrue($"{kind}: the WAIT stayed pending while the replica could not acknowledge");
    }

    [Theory]
    [MemberData(nameof(Repeats))]
    public async Task A_negative_control_that_repeats_without_writing_returns_at_once_which_is_what_the_harmless_write_prevents(string kind)
    {
        await using var rig = await RigAsync();
        await rig.PrepareAsync(kind);
        await rig.Confirmed();

        var held = await rig.WaitedAfterAsync(() => Task.CompletedTask, TestContext.Current.CancellationToken);

        held.Should().BeFalse($"{kind}: with nothing written the WAIT has nothing to wait for");
    }

    [Fact]
    public async Task A_run_with_a_real_replica_confirms_both_barriers_and_the_state_wait()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 1, BarrierWait = TimeSpan.FromSeconds(3) });
        _ = ReplicaString();
        var init = await kit.InitAsync("a");

        var result = await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), StateKit.TargetFrom(init, "S1", "fwd", 0), null, CancellationToken.None);

        result.Should().Be(new TransitionResult(TransitionOutcome.Completed));
        kit.Reports.Should().BeEmpty();
    }

    [Fact]
    public async Task A_replica_that_does_not_acknowledge_leaves_the_transition_waiting_at_dur_zero_until_it_comes_back()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 1, BarrierWait = TimeSpan.FromMilliseconds(300) });
        _ = ReplicaString();
        await using var replica = await ConnectionMultiplexer.ConnectAsync(ReplicaString() + ",allowAdmin=true");
        var init = await kit.InitAsync("a");
        await using var stall = await ReplicaStall.StartAsync(replica, 3);

        var stuck = await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), StateKit.TargetFrom(init, "S1", "fwd", 0), null, CancellationToken.None);

        stuck.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
        (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!.Durable.Should().BeFalse();
        await stall.FinishedAsync();

        (await kit.Sequence.ResumeAsync(kit.Group, null, CancellationToken.None)).Outcome.Should().Be(TransitionOutcome.Completed);
        (await kit.Store.ReadAsync(kit.Group, CancellationToken.None))!.Durable.Should().BeTrue();
    }

    [Fact]
    public async Task A_resume_after_a_lost_durable_reply_repeats_the_write_and_waits_for_the_replica()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 1, BarrierWait = TimeSpan.FromSeconds(5) });
        await using var replica = await ConnectionMultiplexer.ConnectAsync(ReplicaString() + ",allowAdmin=true");
        var init = await kit.InitAsync("a");
        var target = StateKit.TargetFrom(init, "S1", "fwd", 0);
        (await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), target, null, CancellationToken.None)).Outcome.Should().Be(TransitionOutcome.Completed);
        await using var stall = await ReplicaStall.StartAsync(replica, 3);

        // The controller crashed after DURABLE executed and before its WAIT: the state is durable, its replication unconfirmed.
        var waiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        kit.Topology.BeforeWait = async (_, server) =>
        {
            ((long)await server.ExecuteAsync("WAIT", 1, 1)).Should().Be(0);
            waiting.TrySetResult();
            await release.Task;
        };
        var resume = kit.Sequence.ResumeAsync(kit.Group, null, CancellationToken.None);
        await waiting.Task.WaitAsync(TestContext.Current.CancellationToken);

        resume.IsCompleted.Should().BeFalse("the repeated DURABLE write has a WAIT to wait for");
        await stall.FinishedAsync();
        release.TrySetResult();
        (await resume).Should().Be(new TransitionResult(TransitionOutcome.Completed));
    }

    [Fact(Skip = "Flaky: depends on real time waits on a replica that other tests share")]
    public async Task A_stalled_replica_keeps_the_commit_marker_unconfirmed_so_no_record_is_committed()
    {
        await using var kit = await StateKit.StandaloneAsync(fixture, useScripts: true, new KeyMoveStateOptions { ExpectedReplicasPerMaster = 1, BarrierWait = TimeSpan.FromMilliseconds(250) });
        await using var replica = await ConnectionMultiplexer.ConnectAsync(ReplicaString() + ",allowAdmin=true,syncTimeout=30000,asyncTimeout=30000");
        var init = await kit.InitAsync("a");
        ReplicaStall? stall = null;

        // Pause before dispatching the commit marker, after the epoch sync has been confirmed.
        kit.Topology.LoseBeforeApply = number =>
        {
            if (number == 3)
            {
                stall = ReplicaStall.StartAsync(replica, 4).GetAwaiter().GetResult();
            }

            return false;
        };
        try
        {
            var result = await kit.Sequence.RunAsync(kit.Group, StateKit.Expecting(init), StateKit.TargetFrom(init, "S1", "fwd", 0), null, CancellationToken.None);
            result.Outcome.Should().Be(TransitionOutcome.BarrierStuck);
            (await kit.ControlAsync(0)).Should().NotContain(e => e.Name == "dur" && e.Value == "1");
            (await kit.Db.HashGetAsync(kit.StateKey, "cmt")).HasValue.Should().BeTrue();
        }
        finally
        {
            kit.Topology.LoseBeforeApply = null;
            if (stall is not null)
            {
                await stall.FinishedAsync();
            }
        }

        (await kit.Sequence.ResumeAsync(kit.Group, null, CancellationToken.None)).Outcome.Should().Be(TransitionOutcome.Completed);
    }

    private static string ReplicaString()
    {
        var connection = Environment.GetEnvironmentVariable("REDIS_REPLICA_CONNECTION_STRING");
        Assert.SkipUnless(!string.IsNullOrWhiteSpace(connection), "Set REDIS_REPLICA_CONNECTION_STRING to a replica of REDIS_CONNECTION_STRING to run.");
        ReplicaGuard.RequireOnlyReplica(Environment.GetEnvironmentVariable("REDIS_CONNECTION_STRING") ?? "127.0.0.1:6379", connection!);
        return connection!;
    }

    private async Task<Rig> RigAsync()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        var replicaString = ReplicaString();
        var primary = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var replica = await ConnectionMultiplexer.ConnectAsync(replicaString + ",allowAdmin=true");
        var topology = new MultiplexerTopology(primary, string.Empty, useScripts: true, fixture.ServerVersion, expectedReplicasPerMaster: 1);
        var layout = await topology.ReadLayoutAsync(CancellationToken.None);
        layout.Masters.Should().ContainSingle().Which.ConfiguredReplicas.Should().Be(1);
        return new Rig(primary, replica, await topology.OpenAsync(layout.Masters[0].Endpoint, CancellationToken.None));
    }

    private sealed class Rig(ConnectionMultiplexer primary, ConnectionMultiplexer replica, IMasterChannel channel) : IAsyncDisposable
    {
        private readonly List<RedisKey> _made = [];

        public async Task<Func<Task>> PrepareAsync(string kind)
        {
            var key = new RedisKey($"it-kma-{kind}-{Guid.NewGuid():N}");
            _made.Add(key);
            const string id = "id-6";
            var record = MoveTestEnvironment.Record(6, id, ("c1", "n1"));
            var target = new StateTarget("S1", "fwd", 0, 6, id, "S0:none:0:5:id-5", 1);
            switch (kind)
            {
                case "ctlsync":
                    await channel.Control.ControlSyncAsync(key, record);
                    return () => channel.Control.ControlSyncAsync(key, record);
                case "ctlcommit":
                    await channel.Control.ControlSyncAsync(key, record);
                    await channel.Control.ControlCommitAsync(key, 6, id);
                    return () => channel.Control.ControlCommitAsync(key, 6, id);
                case "gate":
                    await channel.Control.ControlSyncAsync(key, record);
                    await channel.Control.GateAsync(key, id, "c1", "CLOSED:x");
                    return () => channel.Control.GateAsync(key, id, "c1", "CLOSED:x");
                case "durable":
                    await channel.State.TransitAsync(key, StateExpectation.Absent, target);
                    await channel.State.DurableAsync(key, id);
                    return () => channel.State.DurableAsync(key, id);
                case "allack":
                    await channel.State.TransitAsync(key, StateExpectation.Absent, target);
                    await channel.State.AllAckAsync(key, id);
                    return () => channel.State.AllAckAsync(key, id);
                case "transit":
                    await channel.State.TransitAsync(key, StateExpectation.Absent, target);
                    return () => channel.State.TransitAsync(key, StateExpectation.Absent, target);
                default:
                    throw new ArgumentOutOfRangeException(nameof(kind), kind, null);
            }
        }

        public async Task Confirmed() => (await WaitAsync(5000, CancellationToken.None)).Should().BeGreaterThanOrEqualTo(1);

        // The server reports whether the repeat still needs the paused replica to acknowledge.
        public async Task<bool> WaitedAfterAsync(Func<Task> repeat, CancellationToken cancellationToken)
        {
            await using var stall = await ReplicaStall.StartAsync(replica, 4);
            await repeat();
            var pending = await WaitAsync(1, cancellationToken) == 0;
            await stall.FinishedAsync();
            (await WaitAsync(5000, cancellationToken)).Should().BeGreaterThanOrEqualTo(1);
            return pending;
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await primary.GetDatabase().KeyDeleteAsync([.. _made]);
            }
            finally
            {
                await channel.DisposeAsync();
                await replica.DisposeAsync();
                await primary.DisposeAsync();
            }
        }

        private async Task<long> WaitAsync(long milliseconds, CancellationToken cancellationToken) =>
            (long)await channel.StateDatabase.Multiplexer.GetServer(channel.Endpoint).ExecuteAsync("WAIT", 1, milliseconds).WaitAsync(cancellationToken);
    }
}
