using UiPath.Caching.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Tests.KeyMove;

// The leader closes a group only when the old side of its set caches holds no set, or after it deleted what an approval covers.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class StageDriverSetsTests(RedisContainerFixture fixture)
{
    [Fact]
    public async Task Close_waits_for_the_old_sets_and_an_approved_discard_deletes_them_once()
    {
        string old = string.Empty;
        await using var kit = await DriverKit.CreateAsync(fixture, sets: k =>
        {
            var (gate, inPlace, _) = SetDrainGateTests.GateFor(k, fixture.ServerVersion);
            old = inPlace;
            return gate;
        });
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S3");
        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
        kit.Mover.Inventory = new Dictionary<string, long> { ["a"] = 0 };
        await kit.StepUntilAsync("S4");
        await kit.Kit.Db.SetAddAsync(old + "a", ["1", "2"]);

        for (var n = 0; n < 5; n++)
        {
            await kit.StepAsync(TimeSpan.FromSeconds(30));
        }

        (await kit.StateAsync()).State.Should().Be("S4");
        kit.Alerts.Should().Contain(("close_pending", $"{KeyMoveGateIds.CloseSetsDrained}:sets=1,members=2"));
        var confirm = ApprovalKinds.ConfirmTexts[ApprovalKinds.DrainDiscard];
        (await kit.Commands.ApproveAsync(kit.Group, ApprovalKinds.DrainDiscard, confirm, "op", CancellationToken.None)).Should().Be(ApproveResult.Stored);

        var done = await kit.StepUntilAsync("S5", advance: TimeSpan.FromSeconds(30));

        done.Durable.Should().BeTrue();
        (await kit.Kit.Db.KeyExistsAsync(old + "a")).Should().BeFalse();
        kit.Alerts.Should().ContainSingle(a => a.Code == "drain_discarded").Which.Detail.Should().Be($"{DrainSides.Old}:deleted=1,approved=sets=1,members=2");
        kit.Alerts.Should().NotContain(a => a.Code == "drain_discard_void");
    }

    [Fact]
    public async Task A_discard_that_finds_a_count_changed_deletes_nothing_and_says_the_approval_is_void()
    {
        string old = string.Empty;
        await using var kit = await DriverKit.CreateAsync(fixture, sets: k =>
        {
            var (gate, inPlace, _) = SetDrainGateTests.GateFor(k, fixture.ServerVersion);
            old = inPlace;
            return gate;
        });
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S3");
        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
        kit.Mover.Inventory = new Dictionary<string, long> { ["a"] = 0 };
        await kit.StepUntilAsync("S4");
        await kit.Kit.Db.SetAddAsync(old + "a", ["1", "2"]);
        for (var n = 0; n < 5; n++)
        {
            await kit.StepAsync(TimeSpan.FromSeconds(30));
        }

        // The approval and the next step both take the scan of the last step; a pop in between is what SDELD finds.
        await kit.StepAsync(TimeSpan.FromSeconds(1));
        var confirm = ApprovalKinds.ConfirmTexts[ApprovalKinds.DrainDiscard];
        (await kit.Commands.ApproveAsync(kit.Group, ApprovalKinds.DrainDiscard, confirm, "op", CancellationToken.None)).Should().Be(ApproveResult.Stored);
        await kit.Kit.Db.SetRemoveAsync(old + "a", "1");

        await kit.StepAsync(TimeSpan.FromSeconds(1));
        await kit.StepAsync(TimeSpan.FromSeconds(1));

        (await kit.StateAsync()).State.Should().Be("S4", "the set changed after the approval");
        (await kit.Kit.Db.SetLengthAsync(old + "a")).Should().Be(1);
        kit.Alerts.Should().Contain(("drain_discard_void", $"{DrainSides.Old}:sets=1,members=2"));
        kit.Alerts.Should().NotContain(a => a.Code == "drain_discarded", "nothing was deleted");
        kit.Alerts.Should().Contain(("close_pending", $"{KeyMoveGateIds.CloseSetsDrained}:sets=1,members=1"));
    }
}
