using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

[Collection("RedisIntegration")]
public sealed class ServerIdentityTests(RedisFixture fixture)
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
            (await ServerIdentity.RunIdAsync(plainServer, Ct)).Should().Be(expected!.Value.RunId);
            (await ServerIdentity.GenerationAsync(plainServer, Ct)).Should().Be(expected);
            (await DoneSweep.GenerationAsync(plainServer, Ct)).Should().Be(expected);
        }

        (await ServerIdentity.RunIdAsync(adminServer, Ct)).Should().Be(expected!.Value.RunId);
    }

    private static IServer Primary(ConnectionMultiplexer connection) =>
        connection.GetServers().First(server => !server.IsReplica);
}
