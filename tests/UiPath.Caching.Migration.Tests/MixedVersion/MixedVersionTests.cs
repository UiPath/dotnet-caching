using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests.MixedVersion;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class MixedVersionTests(RedisFixture fixture)
{
    [Fact(Timeout = 10_000)]
    public async Task Closing_input_cancels_a_worker_waiting_for_its_subscription()
    {
        var token = TestContext.Current.CancellationToken;
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        await using var worker = new PeerProcess(
            fixture.ConnectionString, $"mixed{Guid.NewGuid():N}", "legacy", TimeSpan.FromSeconds(2), broadcast: true, holdSubscription: true);

        var pending = await worker.ExecuteAsync(new PeerCommand("watch", "key"), token);
        Assert.Equal("subscription held", pending.Value);
        Assert.Equal(0, await worker.CloseInputAsync(token));
    }

    [Theory(Timeout = 30_000)]
    [InlineData("hello")]
    [InlineData("")]
    public async Task Released_and_current_libraries_can_read_overwrite_and_delete_each_others_values(string value)
    {
        var token = TestContext.Current.CancellationToken;
        await using var scenario = await MixedVersionScenario.StartAsync(fixture, broadcast: false, token);
        var old = scenario.Legacy;
        var current = scenario.Current;

        await old.WriteAsync("old", value, token);
        Assert.Equal(value, await current.ReadSharedAsync("old", token));
        await current.WriteAsync("old", "current", token);
        Assert.Equal("current", await old.ReadSharedAsync("old", token));
        await old.RemoveAsync("old", token);
        Assert.Null(await current.ReadSharedAsync("old", token));

        await current.WriteAsync("current", value, token);
        Assert.Equal(value, await old.ReadSharedAsync("current", token));
        await old.WriteAsync("current", "legacy", token);
        Assert.Equal("legacy", await current.ReadSharedAsync("current", token));
        await current.RemoveAsync("current", token);
        Assert.Null(await old.ReadSharedAsync("current", token));
    }

    [Fact(Timeout = 30_000)]
    public async Task A_missed_invalidation_keeps_old_values_only_until_the_local_cap_on_every_reader()
    {
        var token = TestContext.Current.CancellationToken;
        await using var scenario = await MixedVersionScenario.StartAsync(fixture, broadcast: false, token);
        await MixedVersionScenario.ProbeAsync(scenario.Legacy, [scenario.Current, scenario.OtherCurrent], deliver: false, token);
        await MixedVersionScenario.ProbeAsync(scenario.Current, [scenario.Legacy, scenario.OtherCurrent], deliver: false, token);
    }

    [Fact(Timeout = 30_000)]
    public async Task Both_versions_invalidate_warm_peers_within_the_delivery_delay()
    {
        var token = TestContext.Current.CancellationToken;
        await using var scenario = await MixedVersionScenario.StartAsync(fixture, broadcast: true, token);
        await MixedVersionScenario.ProbeAsync(scenario.Legacy, [scenario.Current, scenario.OtherCurrent], deliver: true, token);
        await MixedVersionScenario.ProbeAsync(scenario.Current, [scenario.Legacy, scenario.OtherCurrent], deliver: true, token);
    }
}
