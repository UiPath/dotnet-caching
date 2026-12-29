using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("RedisIntegration")]
public sealed class ServerInfoTests(RedisFixture fixture)
{
    private const string CategoryTrait = "Category";
    private const string IntegrationCategory = "Integration";
    private const string IntegrationDisabled = "Set RUN_REDIS_INTEGRATION_TESTS=1 to run.";

    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private readonly RedisKey _mark = "server-info:" + Guid.NewGuid().ToString("N") + ":mark";
    private MarkedGenerationSource? _marks;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    [Trait(CategoryTrait, IntegrationCategory)]
    public async Task A_connection_without_admin_mode_reads_the_same_run_id_and_generation_as_one_with_it()
    {
        Assert.SkipUnless(fixture.Enabled, IntegrationDisabled);
        await using var admin = await ConnectionMultiplexer.ConnectAsync($"{fixture.ConnectionString},allowAdmin=true");
        await using var plain = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var adminServer = Primary(admin);
        var plainServer = Primary(plain);
        var info = (await adminServer.ExecuteAsync("INFO").WaitAsync(Ct)).ToString();
        var expected = RedisGenerationInfo.ParsePrimary(info);

        // Twice: the first call meets the refusal and falls back, the second goes straight to the script.
        for (var attempt = 0; attempt < 2; attempt++)
        {
            (await ServerInfo.RunIdAsync(plainServer, Ct)).Should().Be(expected!.Value.RunId);
            (await ServerInfo.GenerationAsync(plainServer, Ct)).Should().Be(expected);
            (await DoneSweep.GenerationAsync(plainServer, null, Ct)).Should().Be(expected);
        }

        (await ServerInfo.RunIdAsync(adminServer, Ct)).Should().Be(expected!.Value.RunId);
    }

    [Fact]
    [Trait(CategoryTrait, IntegrationCategory)]
    public async Task A_connection_that_may_not_run_scripts_fails_the_read_with_the_admin_refusal_it_started_from()
    {
        Assert.SkipUnless(fixture.Enabled, IntegrationDisabled);
        await using var denied = await NoScriptConnection.CreateAsync(fixture.ConnectionString);
        var server = Primary(denied.Connection);

        for (var attempt = 0; attempt < 2; attempt++)
        {
            var read = async () => await ServerInfo.ReadAsync(server, ["server"], Ct);

            var refused = (await read.Should().ThrowAsync<RedisCommandException>()).Which;
            RedisUtils.IsAdminModeRequired(refused).Should().BeTrue();
        }
    }

    [Fact]
    [Trait(CategoryTrait, IntegrationCategory)]
    public async Task A_connection_with_admin_mode_stands_in_for_one_that_may_ask_neither_the_command_nor_the_script()
    {
        Assert.SkipUnless(fixture.Enabled, IntegrationDisabled);
        await using var denied = await NoScriptConnection.CreateAsync(fixture.ConnectionString);
        await using var admin = await ConnectionMultiplexer.ConnectAsync($"{fixture.ConnectionString},allowAdmin=true");
        await using var later = await ConnectionMultiplexer.ConnectAsync($"{fixture.ConnectionString},allowAdmin=true");
        var server = Primary(denied.Connection);
        var runId = await ServerInfo.RunIdAsync(Primary(admin), Ct);
        var read = async () => await ServerInfo.RunIdAsync(server, Ct);

        ServerInfo.ReadOver(Route(denied.Connection, admin));
        (await read()).Should().Be(runId).And.NotBeNull();
        ServerInfo.ReadOver(Route(denied.Connection, later));
        ServerInfo.EndReadOver(Route(denied.Connection, admin));
        (await read()).Should().Be(runId, "the later connection stays");

        await later.DisposeAsync();
        await read.Should().ThrowAsync<RedisConnectionException>("a closed connection is no refusal");
        ServerInfo.EndReadOver(Route(denied.Connection, later));
        RedisUtils.IsAdminModeRequired((await read.Should().ThrowAsync<RedisCommandException>()).Which).Should().BeTrue();
    }

    [Fact]
    [Trait(CategoryTrait, IntegrationCategory)]
    public async Task A_run_id_from_another_connection_binds_a_scan_when_the_mark_shows_the_same_process()
    {
        Assert.SkipUnless(fixture.Enabled, IntegrationDisabled);
        await using var denied = await NoScriptConnection.CreateAsync(fixture.ConnectionString);
        await using var admin = await ConnectionMultiplexer.ConnectAsync($"{fixture.ConnectionString},allowAdmin=true");
        var server = Primary(denied.Connection);
        var runId = await ServerInfo.RunIdAsync(Primary(admin), Ct);
        var route = Route(denied.Connection, admin);
        ServerInfo.ReadOver(route);
        try
        {
            (await ServerInfo.RunIdAsync(server, Ct)).Should().Be(runId).And.NotBeNull();
            (await ServerInfo.BoundRunIdAsync(server, Ct)).Should().Be(runId);
            (await admin.GetDatabase().HashGetAsync(_mark, "r")).ToString().Should().Be(runId, "the check raises the mark");
            (await Task.WhenAll(Enumerable.Range(0, 16).Select(_ => ServerInfo.BoundRunIdAsync(server, Ct)))).Should().AllBe(runId, "one check leaves the token of another alone");

            await admin.GetDatabase().KeyDeleteAsync(_mark);
            (await ServerInfo.BoundRunIdAsync(Primary(admin), Ct)).Should().Be(runId);
            (await admin.GetDatabase().KeyExistsAsync(_mark)).Should().BeFalse("a connection that may ask INFO itself needs no mark");
        }
        finally
        {
            ServerInfo.EndReadOver(route);
            await admin.GetDatabase().KeyDeleteAsync(_mark);
        }
    }

    [Theory]
    [InlineData("NOPERM User x has no permissions to run the 'eval' command")]
    [InlineData("ERR ACL failure in script: User x has no permissions to run the 'info' command")]
    [InlineData("ERR The user executing the script can't run this command or subcommand script: abc, on @user_script:1.")]
    [InlineData("ERR This Redis command is not allowed from script script: abc, on @user_script:1.")]
    public async Task A_script_the_server_refuses_by_any_of_its_wordings_fails_the_read_with_the_admin_refusal(string reply)
    {
        var server = RefusingServer(new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.None, reply));

        var read = async () => await ServerInfo.ReadAsync(server, ["server"], Ct);

        var refused = (await read.Should().ThrowAsync<RedisCommandException>()).Which;
        RedisUtils.IsAdminModeRequired(refused).Should().BeTrue();
    }

    [Fact]
    public async Task A_script_that_fails_for_want_of_memory_is_a_real_failure_and_not_a_refusal()
    {
        var oom = new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.None, "OOM command not allowed when used memory > 'maxmemory'.");
        var server = RefusingServer(oom);

        var read = async () => await ServerInfo.ReadAsync(server, ["server"], Ct);

        (await read.Should().ThrowAsync<RedisServerException>()).Which.Should().BeSameAs(oom);
        RedisUtils.IsAdminModeRequired(oom).Should().BeFalse();
    }

    [Fact]
    public async Task A_run_id_the_server_refuses_with_a_permission_error_is_unreadable_and_a_timeout_is_not_an_answer()
    {
        var endpoint = new System.Net.DnsEndPoint("test", 1);
        var mux = Substitute.For<IConnectionMultiplexer>();
        var server = Substitute.For<IServer>();
        server.Multiplexer.Returns(mux);
        mux.GetServer(endpoint).Returns(server);
        var topology = new MultiplexerTopology(mux, string.Empty, useScripts: true, serverVersion: null);

        server.ExecuteAsync("INFO", Arg.Any<object[]>()).Returns(Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.UnknownError, CommandFlags.None, "NOPERM User x has no permissions to run the 'info' command")));
        (await topology.IdentityReadableAsync(endpoint, Ct)).Should().BeFalse("allowAdmin does not help when the ACL denies INFO, and the start says so instead of failing the step");

        server.ExecuteAsync("INFO", Arg.Any<object[]>()).Returns(Task.FromException<RedisResult>(new RedisTimeoutException(CommandFlags.None, "timed out", CommandStatus.Sent)));
        var timedOut = async () => await topology.IdentityReadableAsync(endpoint, Ct);
        await timedOut.Should().ThrowAsync<RedisTimeoutException>();
    }

    [Theory]
    [InlineData("not listed", "direct")]
    [InlineData("primary without a mark", null)]
    [InlineData("cluster entry address", null)]
    [InlineData("cluster without a node list", null)]
    public async Task A_run_id_is_bound_to_the_connection_that_gave_it(string seen, string? expected)
    {
        var node = new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, 7001);
        System.Net.EndPoint asked = seen == "cluster entry address" ? new System.Net.DnsEndPoint("localhost", 7001) : node;
        var type = seen.StartsWith("cluster", StringComparison.Ordinal) ? ServerType.Cluster : ServerType.Standalone;
        var (application, server) = Listing(asked, type, null);
        var (own, _) = Listing(seen == "not listed" ? new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, 7002) : node, type, "routed");
        ServerInfo.ReadOver(new InfoRoute(application, own, NoMarks(), RecordSide.Dst));

        (await ServerInfo.BoundRunIdAsync(server, Ct)).Should().Be(expected);
        (await ServerInfo.RunIdAsync(server, Ct)).Should().Be(seen == "not listed" ? "direct" : "routed");
    }

    [Fact]
    public async Task A_run_id_of_a_replica_from_another_connection_is_refused_so_the_caller_goes_to_the_primary()
    {
        var node = new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, 7001);
        var (application, server) = Listing(node, ServerType.Standalone, null);
        server.IsReplica.Returns(true);
        ServerInfo.ReadOver(new InfoRoute(application, Listing(node, ServerType.Standalone, "routed").Connection, NoMarks(), RecordSide.Dst));

        var read = async () => await ServerInfo.BoundRunIdAsync(server, Ct);

        RedisUtils.IsAdminModeRequired((await read.Should().ThrowAsync<RedisCommandException>()).Which).Should().BeTrue();
    }

    [Fact]
    public void A_node_is_found_by_its_own_address_before_an_entry_address_that_leads_to_it()
    {
        var node = new System.Net.IPEndPoint(System.Net.IPAddress.Loopback, 7001);
        var entry = Listing(new System.Net.DnsEndPoint("localhost", 7001), ServerType.Cluster, null).Server;
        var own = Listing(node, ServerType.Cluster, null).Server;

        MultiplexerScanUnits.Cluster([entry, own], [new TopologyNode("n1", node, false, false, null, true)]).Should().ContainSingle().Which.Primary.Should().BeSameAs(own);
        EndPointMatch.Find([entry], node).Should().BeSameAs(entry);
    }

    private static MarkedGenerationSource NoMarks() => new(_ => new MarkRecord(Substitute.For<IDatabase>(), "mark"), "n1", new ManualTimeProvider(DateTimeOffset.UnixEpoch));

    // One server on its connection: with admin mode it gives the run id, without it only a script does.
    private static (IConnectionMultiplexer Connection, IServer Server) Listing(System.Net.EndPoint endpoint, ServerType type, string? runId)
    {
        var connection = Substitute.For<IConnectionMultiplexer>();
        var server = Substitute.For<IServer>();
        server.Multiplexer.Returns(connection);
        server.EndPoint.Returns(endpoint);
        server.ServerType.Returns(type);
        server.IsConnected.Returns(true);
        connection.GetServers().Returns([server]);
        server.ExecuteAsync("INFO", Arg.Any<object[]>()).Returns(runId is null
            ? Task.FromException<RedisResult>(new RedisCommandException("This operation is not available unless admin mode is enabled: INFO"))
            : Task.FromResult(RedisResult.Create((RedisValue)$"run_id:{runId}\r\n")));
        server.ExecuteAsync("EVAL", Arg.Any<object[]>()).Returns(Task.FromResult(RedisResult.Create((RedisValue)"run_id:direct\r\n")));
        return (connection, server);
    }

    private static IServer RefusingServer(Exception scriptFailure)
    {
        var server = Substitute.For<IServer>();
        var mux = Substitute.For<IConnectionMultiplexer>();
        server.Multiplexer.Returns(mux);
        server.ExecuteAsync("INFO", Arg.Any<object[]>()).Returns(Task.FromException<RedisResult>(new RedisCommandException("This operation is not available unless admin mode is enabled: INFO")));
        server.ExecuteAsync("EVAL", Arg.Any<object[]>()).Returns(Task.FromException<RedisResult>(scriptFailure));
        return server;
    }

    private static IServer Primary(ConnectionMultiplexer connection) =>
        connection.GetServers().First(server => !server.IsReplica);

    private InfoRoute Route(ConnectionMultiplexer application, ConnectionMultiplexer own) => new(application, own, _marks ??= new MarkedGenerationSource(_ => new MarkRecord(own.GetDatabase(), _mark), "n1", _time), RecordSide.Dst);
}
