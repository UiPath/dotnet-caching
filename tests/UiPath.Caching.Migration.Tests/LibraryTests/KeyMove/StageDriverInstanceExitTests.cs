using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;
using static UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.StageDriverReviewTests;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class StageDriverInstanceExitTests
{
    [Fact]
    public async Task An_instance_exit_purges_no_standard_data_before_it_reaches_off()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var redis = new RedisContainerFixture();
        await redis.InitializeAsync();
        await using var kit = await DriverKit.CreateAsync(redis);
        await using var instance = await TwoServerKit.CreateAsync(new TwoServerFixture());
        await ToCopiedBackAsync(kit);
        var fence = new LeaseFence(instance.Placement.Lead(kit.Group).Key, MoveScripts.NewNonce());
        await kit.Kit.Db.StringSetAsync(fence.Key, fence.Token);
        kit.Fence = fence;
        var state = await kit.StateAsync();
        var driver = kit.CreateDriver(sequence: instance.Sequence);
        kit.Data.Standard = 1;

        try
        {
            var result = await driver.StepAsync(kit.Group, ct);

            result!.Result!.Outcome.Should().NotBe(TransitionOutcome.Completed);
            kit.Data.Calls.Should().NotContain("purge_n");
            kit.Data.Standard.Should().Be(1);
            (await kit.StateAsync()).Id.Should().Be(state.Id);
        }
        finally
        {
            await kit.Kit.Db.KeyDeleteAsync(fence.Key);
        }
    }
}
