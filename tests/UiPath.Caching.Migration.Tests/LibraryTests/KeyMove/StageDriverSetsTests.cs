using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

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
        kit.SettleInventories = true;
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S3");
        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
        kit.Mover.Inventory = new Dictionary<string, long> { ["a"] = 0 };
        await kit.StepUntilAsync("S4");
        await kit.Kit.Db.SetAddAsync(old + "a", ["1", "2"]);

        for (var n = 0; n < 15; n++)
        {
            await kit.StepAsync(TimeSpan.FromSeconds(10));
        }

        (await kit.StateAsync()).State.Should().Be("S4");
        kit.Alerts.Should().Contain(("close_pending", $"{KeyMoveGateIds.CloseSetsDrained}:sets=1,members=2"));
        var confirm = ApprovalKinds.ConfirmTexts[ApprovalKinds.DrainDiscard];
        (await kit.Commands.ApproveAsync(kit.Group, ApprovalKinds.DrainDiscard, confirm, "op", CancellationToken.None)).Should().Be(ApproveResult.Stored);

        var done = await kit.StepUntilAsync("S5", advance: TimeSpan.FromSeconds(10));

        done.Durable.Should().BeTrue();
        (await kit.Kit.Db.KeyExistsAsync(old + "a")).Should().BeFalse();
        kit.Alerts.Should().ContainSingle(a => a.Code == "drain_discarded").Which.Detail.Should().Be($"{DrainSides.Old}:deleted=1,approved=sets=1,members=2");
        kit.Alerts.Should().NotContain(a => a.Code == "drain_discard_void");
    }

    [Fact(Timeout = 60000)]
    public async Task A_start_whose_counts_each_outlast_the_reuse_window_passes_within_the_sum_of_their_walks()
    {
        var ct = TestContext.Current.CancellationToken;
        var step = TimeSpan.FromSeconds(2);
        var standardTakes = TimeSpan.FromSeconds(90);
        var setsTake = TimeSpan.FromSeconds(44);
        SlowScanStart? pace = null;
        await using var kit = await DriverKit.CreateAsync(fixture, sets: k =>
        {
            pace = new SlowScanStart(k.Time, setsTake);
            return SetDrainGateTests.GateFor(k, fixture.ServerVersion, pace: pace).Gate;
        });
        kit.Data.EachCount = token => pace!.HoldAsync(standardTakes, token);
        kit.Settle = async () =>
        {
            // A count reads its pages on real time; the clock moves only once it is parked on the clock or done.
            while (pace!.Changed is var changed && kit.Driver.InventoryFlights(kit.Group) is { IsCompleted: false } flights && !pace.Parked)
            {
                await Task.WhenAny(flights, changed).WaitAsync(ct);
            }
        };
        // Past 8 keys the keyspace has 16 buckets or more, more than one SCAN page of COUNT 1 visits, so the set count has a continuing page to hold.
        for (var filler = 0; filler < 20; filler++)
        {
            await kit.Kit.Db.StringSetAsync($"f{filler}", "1");
        }

        await kit.PrepareAsync();
        var bound = (int)((standardTakes + setsTake) / step) + 3;

        var steps = 0;
        while ((await kit.StateAsync()).State == KeyMoveStates.Off && steps < 300)
        {
            await kit.StepAsync(step);
            steps++;
        }

        TestContext.Current.TestOutputHelper?.WriteLine($"start after {steps} steps, bound {bound}");
        steps.Should().BeLessThanOrEqualTo(bound, $"each count waits for the next of the round, not its own window; alerts: {string.Join(' ', kit.Alerts.TakeLast(4))}");
        kit.Data.Calls.Count(c => c == "count").Should().Be(1, "the standard count is held while the set count runs");
        pace!.Scans.Should().Be(1);
    }

    [Fact]
    public async Task At_the_largest_allowed_step_interval_each_step_reads_the_count_of_the_last_and_close_passes()
    {
        var options = new StageDriverOptions { NodeListStableWindow = TimeSpan.Zero, AckStableWindow = TimeSpan.Zero, CopiedSoak = TimeSpan.Zero, StepInterval = StageDriverOptions.InventoryReuse - TimeSpan.FromTicks(1) };
        await using var kit = await DriverKit.CreateAsync(fixture, options: options, sets: k => SetDrainGateTests.GateFor(k, fixture.ServerVersion).Gate);
        kit.SettleInventories = true;
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S3");
        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
        kit.Mover.Inventory = new Dictionary<string, long> { ["a"] = 0 };
        await kit.StepUntilAsync("S4");

        var done = await kit.StepUntilAsync("S5", max: 20, advance: options.StepInterval);

        done.Durable.Should().BeTrue();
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
        kit.SettleInventories = true;
        await kit.PrepareAsync();
        await kit.StepUntilAsync("S3");
        kit.Mover.Report = FakeMoverStatus.Drained(0, ("a", 0));
        kit.Mover.Inventory = new Dictionary<string, long> { ["a"] = 0 };
        await kit.StepUntilAsync("S4");
        await kit.Kit.Db.SetAddAsync(old + "a", ["1", "2"]);
        for (var n = 0; n < 15; n++)
        {
            await kit.StepAsync(TimeSpan.FromSeconds(10));
        }

        // The approval and the next step both take the scan of the last step; a pop in between is what SDELD finds.
        await kit.StepAsync(TimeSpan.FromSeconds(1));
        var confirm = ApprovalKinds.ConfirmTexts[ApprovalKinds.DrainDiscard];
        (await kit.Commands.ApproveAsync(kit.Group, ApprovalKinds.DrainDiscard, confirm, "op", CancellationToken.None)).Should().Be(ApproveResult.Stored);
        await kit.Kit.Db.SetRemoveAsync(old + "a", "1");

        await kit.StepAsync(TimeSpan.FromSeconds(1));
        await kit.StepAsync(TimeSpan.FromSeconds(1));

        // The void discard drops the count, so the next step reads a new one.
        await kit.StepAsync(TimeSpan.FromSeconds(1));
        (await kit.StateAsync()).State.Should().Be("S4", "the set changed after the approval");
        (await kit.Kit.Db.SetLengthAsync(old + "a")).Should().Be(1);
        kit.Alerts.Should().Contain(("drain_discard_void", $"{DrainSides.Old}:sets=1,members=2"));
        kit.Alerts.Should().NotContain(a => a.Code == "drain_discarded", "nothing was deleted");
        kit.Alerts.Should().Contain(("close_pending", $"{KeyMoveGateIds.CloseSetsDrained}:sets=1,members=1"));
    }
}
