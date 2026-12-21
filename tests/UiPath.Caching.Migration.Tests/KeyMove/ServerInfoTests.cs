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
            (await DoneSweep.GenerationAsync(plainServer, Ct)).Should().Be(expected);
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
    private static IServer Primary(ConnectionMultiplexer connection) =>
        connection.GetServers().First(server => !server.IsReplica);
}
