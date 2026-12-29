using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("RedisIntegration")]
public sealed class ServerInfoTests(RedisFixture fixture)
{
    private const string CategoryTrait = "Category";
    private const string IntegrationCategory = "Integration";
    private const string IntegrationDisabled = "Set RUN_REDIS_INTEGRATION_TESTS=1 to run.";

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
}
