using System.Net;
using StackExchange.Redis;
using UiPath.Caching.Tests.KeyMove;

namespace UiPath.Caching.Tests.Redis;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class RedisContainerFixtureTests(RedisContainerFixture fixture)
{
    [Fact]
    public async Task A_probe_does_not_turn_a_connection_failure_into_an_unsupported_capability()
    {
        var failure = new StackExchange.Redis.RedisConnectionException(StackExchange.Redis.ConnectionFailureType.UnableToConnect, StackExchange.Redis.CommandFlags.None, "connection unavailable");
        Func<Task<bool>> probe = () => RedisContainerFixture.TryAsync(() => Task.FromException<StackExchange.Redis.RedisResult>(failure));
        (await probe.Should().ThrowAsync<StackExchange.Redis.RedisConnectionException>()).Which.Should().BeSameAs(failure);
    }

    [Theory]
    [InlineData("ERR unknown command", false)]
    [InlineData("LOADING dataset", true)]
    [InlineData("BUSY script", true)]
    public async Task A_probe_distinguishes_an_unsupported_command_from_a_transient_failure(string message, bool transient)
    {
        var failure = new StackExchange.Redis.RedisServerException(StackExchange.Redis.RedisErrorKind.None, StackExchange.Redis.CommandFlags.None, message);
        Func<Task<bool>> probe = () => RedisContainerFixture.TryAsync(() => Task.FromException<StackExchange.Redis.RedisResult>(failure));
        if (transient)
        {
            (await probe.Should().ThrowAsync<StackExchange.Redis.RedisServerException>()).Which.Should().BeSameAs(failure);
        }
        else
        {
            (await probe()).Should().BeFalse();
        }
    }

    [Fact]
    public async Task Capability_probes_wait_for_a_reply_from_a_loading_server()
    {
        var endpoint = new IPEndPoint(IPAddress.Loopback, 6379);
        var connection = Substitute.For<IConnectionMultiplexer>();
        var database = Substitute.For<IDatabase>();
        var server = Substitute.For<IServer>();
        connection.GetDatabase().Returns(database);
        connection.GetEndPoints().Returns([endpoint]);
        connection.GetServer(endpoint).Returns(server);
        server.Version.Returns(new Version(7, 4));
        var ready = new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously);
        database.PingAsync().Returns(ready.Task);
        var loading = new RedisServerException(RedisErrorKind.None, CommandFlags.None, "LOADING dataset");
        var reachedProbe = new InvalidOperationException("Capability probe reached");
        server.ExecuteAsync("ACL", Arg.Any<object[]>()).Returns(_ =>
            Task.FromException<RedisResult>(ready.Task.IsCompletedSuccessfully ? reachedProbe : loading));

        await using var startingFixture = new RedisContainerFixture();
        ConfigurationOptions? settings = null;
        var starting = startingFixture.InitializeAsync("127.0.0.1:6379", options =>
        {
            settings = options;
            return Task.FromResult(connection);
        }).AsTask();

        try
        {
            starting.IsCompleted.Should().BeFalse("the readiness command still has no reply");
            _ = database.Received(1).PingAsync();
            settings!.AbortOnConnectFail.Should().BeFalse();
        }
        finally
        {
            ready.SetResult(TimeSpan.Zero);
        }

        Func<Task> finish = () => starting;
        (await finish.Should().ThrowAsync<InvalidOperationException>()).Which.Should().BeSameAs(reachedProbe);
    }

    [Fact]
    public async Task Command_stats_probe_counts_its_own_reads_during_other_client_traffic()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipUnless(fixture.IsReferenceServer && !fixture.IsCluster && fixture.CountsSubscribersPerClient, "Requires standalone Redis or Valkey.");

        var options = ConfigurationOptions.Parse(fixture.ConnectionString);
        options.AllowAdmin = true;
        await using var probe = await ConnectionMultiplexer.ConnectAsync(options);
        await using var other = await ConnectionMultiplexer.ConnectAsync(options);
        var otherDatabase = other.GetDatabase();
        RedisKey otherKey = $"it-probe:other:{Guid.NewGuid():N}";
        var trafficSent = false;

        object? SendTraffic()
        {
            if (!trafficSent)
            {
                trafficSent = true;
                for (var i = 0; i < 3; i++)
                {
                    otherDatabase.StringGet(otherKey);
                }
            }

            return InterceptingProxy.Proceed;
        }

        var database = probe.GetDatabase();
        var interleaved = InterceptingProxy.Wrap(database, (method, args) => method.Name switch
        {
            nameof(IDatabase.StringGetAsync) => SendTraffic(),
            nameof(IDatabase.CreateTransaction) => InterceptingProxy.Wrap(database.CreateTransaction(args[0]), (queued, _) =>
                queued.Name == nameof(IDatabase.StringGetAsync) ? SendTraffic() : InterceptingProxy.Proceed),
            _ => InterceptingProxy.Proceed,
        });
        var connection = InterceptingProxy.Wrap<IConnectionMultiplexer>(probe, (method, _) =>
            method.Name == nameof(IConnectionMultiplexer.GetDatabase) ? interleaved : InterceptingProxy.Proceed);

        (await RedisContainerFixture.ReportsCommandStatsAsync(connection)).Should().BeTrue();
        trafficSent.Should().BeTrue();
    }

    // A skip on Redis or Valkey would hide a regression, so no probe may be false there.
    [Fact]
    public void Every_capability_flag_is_true_on_a_Redis_or_Valkey_server()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 (Docker required) to run.");
        Assert.SkipWhen(fixture.IsCluster, "A cluster keeps ACL users, scripts and subscriptions per node, so the probes do not all answer as one server's.");
        Assert.SkipUnless(fixture.CountsSubscribersPerClient, "PUBSUB NUMSUB of this server is not a client count (a proxy such as Azure Managed Redis).");
        Assert.SkipUnless(fixture.IsReferenceServer, "Only Redis and Valkey 7 and later must pass every probe; this server is " + (fixture.ServerKind.Length == 0 ? $"version {fixture.ServerVersion}" : fixture.ServerKind) + ".");

        fixture.SupportsStreams.Should().BeTrue();
        fixture.StreamsKeepGroupsAfterDelete.Should().BeFalse();
        fixture.ReportsEntriesRead.Should().BeTrue();
        fixture.SupportsShardedPubSub.Should().BeTrue();
        fixture.SupportsEvalRo.Should().BeTrue();
        fixture.ReportsCommandStats.Should().BeTrue();
        fixture.SupportsClientKillByType.Should().BeTrue();
        fixture.ReportsAclLog.Should().BeTrue();
    }
}
