using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

// A router Clear of a versioned cache with no key move on one server: the own version through the source, then every other live version's keys by a scan on the library connection. The cluster cases run in KeyMoveBatchClusterTests, which the cluster job runs.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class VersionClearRedisTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("")]
    [InlineData("{vc}:")]
    public async Task A_clear_removes_every_live_version_and_leaves_dead_versions_and_other_caches(string connectorPrefix)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        await using var scenario = new VersionClearScenario(fixture.ConnectionString, connectorPrefix);

        await scenario.RunAsync(Ct);
    }
}
