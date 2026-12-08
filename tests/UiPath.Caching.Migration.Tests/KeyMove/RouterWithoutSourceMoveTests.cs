using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>A group moved to Done runs on a router that registers its cache with no source.</summary>
[Collection("RedisIntegration")]
public sealed class RouterWithoutSourceMoveTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_group_that_is_done_and_swept_reads_writes_and_removes_on_a_router_with_no_source()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await host.SeedAsync("kept", [1]);
        await MoveToDoneAndSweptAsync(host);

        await host.RestartWithoutSourceAsync();
        await host.StepAsync();

        (await host.Cache.GetAsync("kept", Ct)).Should().Equal(1);
        (await host.SetAsync("fresh", [2], host.Clock.ToDateTimeOffset(TimeSpan.FromMinutes(5)), Ct)).Should().BeTrue();
        (await host.Cache.GetAsync("fresh", Ct)).Should().Equal(2);
        (await host.Db.KeyExistsAsync(host.Standard("fresh")).WaitAsync(Ct)).Should().BeTrue("a write lands on the standard key");
        (await host.Db.KeyExistsAsync(host.InPlace("fresh")).WaitAsync(Ct)).Should().BeFalse();
        await host.Cache.RemoveAsync("kept", Ct);
        (await host.Cache.GetAsync("kept", Ct)).Should().BeNull();
        (await host.Db.KeyExistsAsync(host.Standard("kept")).WaitAsync(Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_group_that_is_not_done_refuses_a_router_with_no_source()
    {
        await using var host = await MovingCacheHost.CreateAsync(fixture);
        await host.SeedAsync("kept", [1]);
        await host.PrepareMoveAsync();

        var restart = async () => await host.RestartWithoutSourceAsync();

        (await restart.Should().ThrowAsync<Exception>()).Which.ToString().Should().Contain("not Done and swept");
    }

    private static async Task MoveToDoneAndSweptAsync(MovingCacheHost host)
    {
        await host.PrepareMoveAsync();
        await host.SetStageAsync(3);
        await host.AdvanceAsync("S1");
        await host.AdvanceAsync("S2");
        await host.AdvanceAsync("S3");
        await host.StartMoverAsync();
        await host.WaitForMoverPassAsync();
        await host.SetStageAsync(4);
        await host.AdvanceAsync("S4");
        await host.SetStageAsync(5);
        await host.AdvanceAsync("S5");
        var done = await host.StateAsync();

        // The host has no sweep driver, so the marker the sweep writes is set by hand. DoneSweep itself is covered by MoverSweepTests.
        await host.Db.HashSetAsync(host.Names.State(MovingCacheHost.Group), StateFields.Swept, done.Id).WaitAsync(Ct);
        (await host.StateAsync()).Swept.Should().Be(done.Id);
    }
}
