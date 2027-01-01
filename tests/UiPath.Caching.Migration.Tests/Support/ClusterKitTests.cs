using System.Net.Sockets;
using StackExchange.Redis;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.Support;

// The faults of the kit do what the fault tests rely on. They share the collection of the other fault tests, so a failover never runs under one of them.
[Collection("RedisIntegration")]
[Trait("Category", "Chaos")]
public sealed class ClusterKitTests(RedisFixture fixture)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_failover_moves_the_slot_to_the_former_replica_and_a_replicated_value_stays(bool takeover)
    {
        await using var kit = await ClusterKit.CreateAsync();
        var key = kit.RestedKey("kit:failover:");
        var db = kit.Mux.GetDatabase();
        var before = kit.MasterOf(key);
        var formerReplica = kit.ReplicaOf(before);
        await db.StringSetAsync(key, "v");
        ((long)await before.ExecuteAsync("WAIT", "1", "5000")).Should().BeGreaterThanOrEqualTo(1);

        var after = await kit.FailoverAsync(key, takeover);

        after.EndPoint.Should().Be(formerReplica.EndPoint);
        kit.MasterOf(key).EndPoint.Should().Be(after.EndPoint);
        ((string?)await db.StringGetAsync(key)).Should().Be("v");
    }

    [Fact]
    public async Task A_second_failover_of_the_same_shard_right_after_the_first_moves_the_slot_back()
    {
        await using var kit = await ClusterKit.CreateAsync();
        var key = kit.RestedKey("kit:failback:");
        var first = kit.MasterOf(key);
        var second = kit.ReplicaOf(first);

        // The first move takes over without an election, so only the second one elects, and it elects the first master.
        (await kit.FailoverAsync(key, takeover: true)).EndPoint.Should().Be(second.EndPoint);
        var back = await kit.FailoverAsync(key);

        back.EndPoint.Should().Be(first.EndPoint);
        kit.MasterOf(key).EndPoint.Should().Be(first.EndPoint);
    }

    [Fact]
    public async Task A_restarted_replica_has_a_new_run_id_and_replication_is_ready()
    {
        await using var kit = await ClusterKit.CreateAsync();
        var key = (RedisKey)("kit:restart:" + Guid.NewGuid().ToString("N"));
        var db = kit.Mux.GetDatabase();
        var master = kit.MasterOf(key);
        var replica = kit.ReplicaOf(master);
        var before = await ClusterKit.ReadRunIdAsync(replica);
        var oldInfo = replica.InfoAsync("server");
        await oldInfo;
        var reads = 0;
        var observedReplica = InterceptingProxy.Wrap(replica, (method, _) =>
            method.Name == nameof(IServer.InfoAsync) && ++reads <= 2 ? oldInfo : InterceptingProxy.Proceed);
        await db.StringSetAsync(key, "before");
        ((long)await master.ExecuteAsync("WAIT", "1", "5000")).Should().Be(1);

        await kit.RestartAsync(observedReplica);

        reads.Should().BeGreaterThanOrEqualTo(3);
        (await ClusterKit.ReadRunIdAsync(replica)).Should().NotBe(before);
        await db.StringSetAsync(key, "after");
        ((long)await master.ExecuteAsync("WAIT", "1", "1000")).Should().Be(1);
        kit.ReplicaOf(kit.MasterOf(key)).EndPoint.Should().Be(replica.EndPoint);
    }

    [Fact]
    public async Task Settlement_waits_for_the_replica_to_resume_replication()
    {
        await using var kit = await ClusterKit.CreateAsync();
        var key = (RedisKey)("kit:replication:" + Guid.NewGuid().ToString("N"));
        var master = kit.MasterOf(key);
        var replica = kit.ReplicaOf(master);
        var password = (await replica.ConfigGetAsync("masterauth")).Single().Value;
        var settling = Task.CompletedTask;
        await replica.ConfigSetAsync("masterauth", "invalid-password");
        try
        {
            ((long)await replica.ExecuteAsync("CLIENT", "KILL", "TYPE", "MASTER")).Should().Be(1);
            await ClusterKit.UntilAsync(async () =>
                ((string?)await replica.ExecuteAsync("INFO", "replication"))?.Contains("master_link_status:down", StringComparison.Ordinal) == true);

            settling = kit.WaitSettledAsync();
            await Assert.ThrowsAsync<TimeoutException>(() => settling.WaitAsync(TimeSpan.FromSeconds(2), TestContext.Current.CancellationToken));
        }
        finally
        {
            await replica.ConfigSetAsync("masterauth", password);
            await settling;
        }

        await kit.Mux.GetDatabase().StringSetAsync(key, "replicated");
        ((long)await master.ExecuteAsync("WAIT", "1", "1000")).Should().Be(1);
    }

    [Fact]
    public async Task Restart_propagates_a_rejected_shutdown()
    {
        await using var kit = await ClusterKit.CreateAsync();
        var replica = kit.ReplicaOf(kit.MasterOf("kit:restart:rejected"));
        var rejection = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "Shutdown rejected.");
        var server = InterceptingProxy.Wrap(replica, (method, args) =>
            method.Name == nameof(IServer.ExecuteAsync) && Equals(args[0], "SHUTDOWN")
                ? Task.FromException<RedisResult>(rejection)
                : InterceptingProxy.Proceed);

        var failure = await Assert.ThrowsAsync<RedisServerException>(() => kit.RestartAsync(server));

        failure.Should().BeSameAs(rejection);
    }

    [Fact]
    public async Task Restart_takes_a_reset_connection_as_the_stop_it_asked_for()
    {
        await using var kit = await ClusterKit.CreateAsync();
        var replica = kit.ReplicaOf(kit.MasterOf("kit:restart:reset"));
        var runId = await ClusterKit.ReadRunIdAsync(replica);
        var server = InterceptingProxy.Wrap(replica, (method, args) =>
            method.Name == nameof(IServer.ExecuteAsync) && Equals(args[0], "SHUTDOWN")
                ? ResetAfterAsync(replica.ExecuteAsync("SHUTDOWN", "NOSAVE"))
                : InterceptingProxy.Proceed);

        (await kit.RestartAsync(server)).Should().NotBe(runId);
    }

    [Fact]
    public void A_socket_failure_that_is_not_a_reset_is_not_taken_for_the_stop()
    {
        ClusterKit.ClosedByShutdown(Failure(ConnectionFailureType.SocketClosed, null)).Should().BeTrue();
        ClusterKit.ClosedByShutdown(Failure(ConnectionFailureType.SocketFailure, new IOException("reset", new SocketException((int)SocketError.ConnectionReset)))).Should().BeTrue();
        ClusterKit.ClosedByShutdown(Failure(ConnectionFailureType.SocketFailure, new IOException("refused", new SocketException((int)SocketError.ConnectionRefused)))).Should().BeFalse();
        ClusterKit.ClosedByShutdown(Failure(ConnectionFailureType.SocketFailure, null)).Should().BeFalse();
        ClusterKit.ClosedByShutdown(Failure(ConnectionFailureType.UnableToConnect, new IOException("reset", new SocketException((int)SocketError.ConnectionReset)))).Should().BeFalse();
    }

    [Fact]
    public async Task Polling_retries_redis_command_timeouts()
    {
        var attempts = 0;
        var time = new SignalingTimeProvider(DateTimeOffset.UnixEpoch);
        var interval = TimeSpan.FromMilliseconds(200);
        var token = TestContext.Current.CancellationToken;

        var polling = ClusterKit.UntilAsync(
            () => ++attempts <= 2
                ? Task.FromException<bool>(new RedisTimeoutException(CommandFlags.None, "Command timed out.", CommandStatus.Sent))
                : Task.FromResult(true),
            time);

        for (var attempt = 1; attempt <= 2; attempt++)
        {
            await time.WaitForTimerWhileRunningAsync(interval, polling, token);
            attempts.Should().Be(attempt);
            time.Advance(interval);
        }

        await polling.WaitAsync(TimeSpan.FromSeconds(10), token);
        attempts.Should().Be(3);
    }

    [Fact]
    public async Task A_failover_that_redis_gave_up_is_asked_for_again()
    {
        var asks = 0;
        var time = new SignalingTimeProvider(DateTimeOffset.UnixEpoch);
        var interval = TimeSpan.FromMilliseconds(200);
        var token = TestContext.Current.CancellationToken;

        var failover = ClusterKit.AskUntilAsync(
            () =>
            {
                asks++;
                return Task.CompletedTask;
            },
            () => Task.FromResult(asks == 2),
            time);

        await time.WaitForTimerWhileRunningAsync(interval, failover, token);
        time.Advance(TimeSpan.FromSeconds(5));
        await time.WaitForTimerWhileRunningAsync(interval, failover, token);
        asks.Should().Be(1, "Redis may still be at work on the first one");
        time.Advance(TimeSpan.FromSeconds(2));
        await time.WaitForTimerWhileRunningAsync(interval, failover, token);
        asks.Should().Be(2);
        time.Advance(interval);

        await failover.WaitAsync(TimeSpan.FromSeconds(10), token);
    }

    [Theory]
    [InlineData("0-5460", "5461-10922", true)]
    [InlineData("0-99 101-5460", "100 5461-10922", false)]
    [InlineData("0-5460 [100->-m2]", "5461-10922", true)]
    public void Two_nodes_agree_only_when_they_give_every_slot_to_the_same_master(string first, string second, bool agree)
    {
        var settled = ShardView.Parse(Nodes("0-5460", "5461-10922"));

        settled.Matches(ShardView.Parse(Nodes(first, second))).Should().Be(agree);

        static string Nodes(string first, string second) =>
            $"m1 127.0.0.1:1@11 myself,master - 0 0 1 connected {first}\n" +
            $"m2 127.0.0.1:2@12 master - 0 0 2 connected {second}\n" +
            "r1 127.0.0.1:3@13 slave m1 0 0 1 connected\n";
    }

    [Fact]
    public async Task A_settle_timeout_disposes_the_cluster_connection()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 to run.");
        await using var mux = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        mux.IsConnected.Should().BeTrue();
        var timeout = new TimeoutException("The cluster did not settle in time.");

        var failure = await Assert.ThrowsAsync<TimeoutException>(() => ClusterKit.CreateAsync(mux, _ => Task.FromException(timeout)));

        failure.Should().BeSameAs(timeout);
        mux.IsConnected.Should().BeFalse();
    }

    [Fact]
    public async Task A_write_made_while_the_replica_cannot_follow_is_acknowledged_and_then_lost_to_the_takeover()
    {
        await using var kit = await ClusterKit.CreateAsync();
        var key = (RedisKey)("kit:lost:" + Guid.NewGuid().ToString("N"));
        var db = kit.Mux.GetDatabase();
        await db.StringSetAsync(key, "v0");
        await kit.MasterOf(key).ExecuteAsync("WAIT", "1", "5000");
        var acknowledged = false;

        await kit.LoseWritesAsync(key, async () => acknowledged = await db.StringSetAsync(key, "v1"));

        acknowledged.Should().BeTrue();
        ((string?)await db.StringGetAsync(key)).Should().Be("v0", "the write never reached the replica that took over");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_rejected_replica_disconnect_restores_anonymous_access(bool closeConnection)
    {
        await using var kit = await ClusterKit.CreateAsync();
        var master = kit.MasterOf("kit:lost:rejected");
        var replica = kit.ReplicaOf(master);
        var options = new ConfigurationOptions { AllowAdmin = true };
        options.EndPoints.Add(master.EndPoint);
        await using var connection = await ConnectionMultiplexer.ConnectAsync(options);
        var rejected = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "Replica disconnect rejected.");
        var faultingMaster = InterceptingProxy.Wrap(connection.GetServer(master.EndPoint), (method, args) =>
            method.Name == nameof(IServer.ExecuteAsync) && Equals(args[0], "CLIENT")
                ? RejectDisconnectAsync()
                : InterceptingProxy.Proceed);
        try
        {
            var failure = await Assert.ThrowsAsync<RedisServerException>(() =>
                kit.LoseWritesAsync(faultingMaster, replica, () => throw new InvalidOperationException("Writes must not run.")));

            failure.Should().BeSameAs(rejected);
            (await master.ConfigGetAsync("requirepass")).Single().Value.Should().BeEmpty();
            await using var anonymous = await ConnectionMultiplexer.ConnectAsync(options);
            ((string?)await anonymous.GetServer(master.EndPoint).ExecuteAsync("PING")).Should().Be("PONG");
        }
        finally
        {
            await master.ConfigSetAsync("requirepass", string.Empty);
        }

        async Task<RedisResult> RejectDisconnectAsync()
        {
            if (closeConnection)
            {
                await connection.CloseAsync(allowCommandsToComplete: false);
            }

            throw rejected;
        }
    }

    [Fact]
    public async Task A_paused_master_holds_a_write_for_the_pause()
    {
        await using var kit = await ClusterKit.CreateAsync();
        var key = (RedisKey)("kit:pause:" + Guid.NewGuid().ToString("N"));
        var db = kit.Mux.GetDatabase();
        await db.StringSetAsync(key, "warm");

        await ClusterKit.PauseAsync(kit.MasterOf(key), TimeSpan.FromMilliseconds(600));
        var started = TimeProvider.System.GetTimestamp();
        await db.StringSetAsync(key, "v");

        TimeProvider.System.GetElapsedTime(started).Should().BeGreaterThan(TimeSpan.FromMilliseconds(400));
    }

    private static RedisConnectionException Failure(ConnectionFailureType type, Exception? inner) =>
        new(type, CommandFlags.None, "The connection failed.", inner, CommandStatus.Sent);

    // The real stop, reported as the reset a server gives when it exits with unread input on the socket.
    private static async Task<RedisResult> ResetAfterAsync(Task<RedisResult> shutdown)
    {
        try
        {
            await shutdown;
        }
        catch (RedisConnectionException)
        {
            // The stop closed the connection, as it does.
        }

        throw Failure(ConnectionFailureType.SocketFailure, new IOException("Connection reset by peer.", new SocketException((int)SocketError.ConnectionReset)));
    }
}
