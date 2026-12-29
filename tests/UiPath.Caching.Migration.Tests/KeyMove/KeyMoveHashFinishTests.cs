using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A write of some fields that meets both keys of a hash: the mover, or the read that promoted it, published N and has not deleted L, and never will when it ended there.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveHashFinishTests(RedisFixture fixture)
{
    private static readonly Dictionary<string, string> Original = new() { ["a"] = "1", ["b"] = "2", ["c"] = "3" };
    private static readonly TimeSpan MoverWait = new KeyMoveOptions().SourceDeletePoll;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(true, true, true)]
    [InlineData(true, true, false)]
    [InlineData(true, false, true)]
    [InlineData(false, true, true)]
    [InlineData(false, false, true)]
    [InlineData(false, false, false)]
    public async Task A_merge_finishes_a_move_that_ended_before_its_delete_and_commits(bool byMover, bool noOrigin, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin);
        using var meter = new MeterCollector(kit.Kit.Cid);
        await SeedAsync(kit, Original);
        await EndBeforeDeleteAsync(kit, byMover);

        var merged = await MergeAsync(kit, ("d", "4"), ("a", "11"));

        merged.Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string>(Original) { ["d"] = "4", ["a"] = "11" });
        meter.Count(RouterTelemetry.KeyMoveMergeBlocked, "reason", "changing").Should().Be(0);
        kit.Kit.Schedule.Steps.Count(step => step == SchedulePointStep.CompareDelete).Should().Be(1, "only the last try deletes for the mover");
    }

    [Fact]
    public async Task A_merge_takes_over_from_a_slow_mover_only_after_its_two_waits()
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var signals = new SignalingTimeProvider(clock);
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true, clock: signals, sourceDeletePoll: MoverWait);
        await SeedAsync(kit, Original);
        var mover = new PausingSchedule(SchedulePointStep.CompareDelete);
        using var other = new KeyMoveHashClient<Item>(kit.Parts with { Schedule = mover });
        var moving = MoverOf(other).MoveAsync("k", TimeSpan.Zero, kit.Kit.Id, AlwaysOwned.Instance, null, Ct).AsTask();
        await mover.ReachedAsync.WaitAsync(Ct);
        try
        {
            var merging = MergeAsync(kit, ("d", "4"));
            for (var wait = 0; wait < 2; wait++)
            {
                await signals.WaitForTimerWhileRunningAsync(MoverWait, merging, Ct);
                (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeTrue("the mover still has its time");
                clock.Advance(MoverWait);
            }

            (await merging).Outcome.Should().Be(WriteOutcome.Committed);
            (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        }
        finally
        {
            mover.Release();
        }

        (await moving).SkipReason.Should().BeNull("the mover finds that L is gone");
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string>(Original) { ["d"] = "4" });
    }

    // L is the only place that has what this N lacks: an L that a failover of its server brought back, or that anything else wrote after N was made.
    [Theory]
    [InlineData("a merge made it", true)]
    [InlineData("a merge made it", false)]
    [InlineData("a field was removed", true)]
    [InlineData("a field cannot be read", true)]
    [InlineData("a field cannot be read", false)]
    [InlineData("it holds tags", true)]
    [InlineData("reads go past it", true)]
    [InlineData("it is no hash", true)]
    public async Task A_merge_beside_an_N_that_does_not_hold_all_of_L_is_refused_and_leaves_both(string state, bool noOrigin)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: noOrigin);
        using var meter = new MeterCollector(kit.Kit.Cid);
        await SeedAsync(kit, Original);
        if (state == "it is no hash")
        {
            await kit.Db.StringSetAsync(kit.N("k"), "other");
        }
        else
        {
            await kit.SetAsync(kit.N("k"), StandardOf(state));
        }

        var before = await kit.Db.KeyDumpAsync(kit.N("k"));

        (await MergeAsync(kit, ("d", "4"))).Outcome.Should().Be(WriteOutcome.NotSent);

        meter.Count(RouterTelemetry.KeyMoveMergeBlocked, "reason", "changing").Should().Be(1);
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(Original);
        (await kit.Db.KeyDumpAsync(kit.N("k"))).Should().Equal(before);
    }

    // A name that is not UTF-8 reads as the text of a valid one, and Redis values that spell one number in two ways compare as equal.
    [Theory]
    [InlineData("\uFFFD", new byte[] { 0xFF })]
    [InlineData("01", new byte[] { 0x31 })]
    public async Task A_merge_beside_an_N_that_has_only_a_similar_name_is_refused_and_leaves_both(string name, byte[] similar)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        using var meter = new MeterCollector(kit.Kit.Cid);
        var held = new Dictionary<string, string> { ["a"] = "1", [name] = "2" };
        await SeedAsync(kit, held);
        await kit.Db.HashSetAsync(kit.N("k"), [new("a", "1"), new(similar, "2")]);
        var before = await kit.Db.KeyDumpAsync(kit.N("k"));

        (await MergeAsync(kit, ("d", "4"))).Outcome.Should().Be(WriteOutcome.NotSent);

        meter.Count(RouterTelemetry.KeyMoveMergeBlocked, "reason", "changing").Should().Be(1);
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(held);
        (await kit.Db.KeyDumpAsync(kit.N("k"))).Should().Equal(before);
    }

    // The copy of an L with null fields alone is empty, so every N holds it, but a write goes only into an N that can be read.
    [Theory]
    [InlineData("a merge made it", true)]
    [InlineData("a field cannot be read", false)]
    [InlineData("it holds tags", false)]
    [InlineData("reads go past it", false)]
    public async Task A_merge_deletes_an_L_of_null_fields_only_beside_an_N_that_can_be_read(string state, bool stored)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true, inPlaceNulls: true);
        using var meter = new MeterCollector(kit.Kit.Cid);
        await SeedAsync(kit, new Dictionary<string, string> { ["none"] = string.Empty });
        await kit.SetAsync(kit.N("k"), StandardOf(state));
        var expected = await kit.FieldsAsync(kit.N("k"));

        (await MergeAsync(kit, ("e", "5"))).Outcome.Should().Be(stored ? WriteOutcome.Committed : WriteOutcome.NotSent);

        meter.Count(RouterTelemetry.KeyMoveMergeBlocked, "reason", "changing").Should().Be(stored ? 0 : 1);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().Be(!stored);
        if (stored)
        {
            expected["e"] = "5";
        }

        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(expected);
    }

    [Fact]
    public async Task A_last_try_deletes_an_L_of_null_fields_that_has_no_N_beside_it()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true, inPlaceNulls: true);
        await SeedAsync(kit, new Dictionary<string, string> { ["none"] = string.Empty });

        (await kit.Client.Promotion.PromoteAsync("k", HashPromotionFlavour.Finish, Ct)).Status.Should().Be(HashPromotionStatus.Complete);

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    // The server of L failed over and brought back a hash that was moved and then written on N.
    [Fact]
    public async Task A_merge_beside_an_older_L_keeps_the_newer_fields_of_N()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await SeedAsync(kit, Original);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string>(Original) { ["a"] = "11", ["e"] = "5" });

        (await MergeAsync(kit, ("d", "4"))).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string>(Original) { ["a"] = "11", ["e"] = "5", ["d"] = "4" });
    }

    // N holds what a copy of L would hold, which is not every stored field: a null has none where N caches no nulls.
    [Theory]
    [InlineData("1", false)]
    [InlineData("1", true)]
    [InlineData("", true)]
    public async Task A_null_field_does_not_keep_a_merge_from_finishing_the_move(string value, bool standardNulls)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true, standardNulls: standardNulls, inPlaceNulls: true);
        await SeedAsync(kit, new Dictionary<string, string> { ["a"] = value, ["none"] = string.Empty });
        await EndBeforeDeleteAsync(kit, byMover: true);
        (await kit.FieldsAsync(kit.N("k"))).ContainsKey("none").Should().Be(standardNulls);

        (await MergeAsync(kit, ("d", "4"))).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        var expected = new Dictionary<string, string> { ["a"] = value, ["d"] = "4" };
        if (standardNulls)
        {
            expected["none"] = string.Empty;
        }

        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(expected);
    }

    // Reads stop at such an N, though it has no field but the marker.
    [Fact]
    public async Task A_hash_that_is_cached_empty_does_not_keep_a_merge_from_finishing_the_move()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true, standardNulls: true, inPlace: new ItemHashCodec(cachesNulls: true, systemFields: true));
        var empty = new Dictionary<string, string> { [KnownFieldNames.MetadataKey] = string.Empty };
        await SeedAsync(kit, empty);
        await EndBeforeDeleteAsync(kit, byMover: true);
        (await kit.AllFieldsAsync(kit.N("k"))).Should().BeEquivalentTo(empty);

        (await MergeAsync(kit, ("d", "4"))).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.FieldsAsync(kit.N("k"))).Should().Contain("d", "4");
    }

    [Theory]
    [InlineData("N is gone", true)]
    [InlineData("N is gone", false)]
    [InlineData("L has another field", true)]
    [InlineData("L has another field", false)]
    [InlineData("the stage is another one", true)]
    [InlineData("the stage is another one", false)]
    public async Task A_merge_deletes_no_L_after_a_change_between_its_check_and_its_delete(string change, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin: true);
        await SeedAsync(kit, Original);
        await EndBeforeDeleteAsync(kit, byMover: true);
        kit.Kit.Schedule.Hook = (step, _) => (step == SchedulePointStep.CompareDelete, change) switch
        {
            (false, _) => Task.CompletedTask,
            (_, "N is gone") => kit.Db.KeyDeleteAsync(kit.N("k")),
            (_, "L has another field") => kit.Db.HashSetAsync(kit.L("k"), "late", "1"),
            _ => kit.Kit.AdvanceRecordsAsync("k", kit.Kit.Ep + 1, "next"),
        };

        (await MergeAsync(kit, ("d", "4"))).Outcome.Should().Be(WriteOutcome.NotSent);

        kit.Kit.Schedule.Steps.Should().Contain(SchedulePointStep.CompareDelete);
        (await kit.FieldsAsync(kit.L("k"))).Should().Contain(Original);
        (await kit.FieldsAsync(kit.N("k"))).Should().NotContainKey("d");
    }

    [Theory]
    [InlineData("too_large")]
    [InlineData("unreadable")]
    public async Task A_merge_beside_an_L_that_no_promotion_takes_is_refused_for_that_reason(string reason)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true, maxFields: 3);
        using var meter = new MeterCollector(kit.Kit.Cid);
        var held = new Dictionary<string, string>(Original) { [reason == "too_large" ? "e" : "c"] = reason == "too_large" ? "5" : "junk:3" };
        await SeedAsync(kit, held);
        await kit.SetAsync(kit.N("k"), Original);

        (await MergeAsync(kit, ("d", "4"))).Outcome.Should().Be(WriteOutcome.NotSent);

        meter.Count(RouterTelemetry.KeyMoveMergeBlocked, "reason", reason).Should().Be(1);
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(held);
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Original);
    }

    // The capture of the last try found no N, and another node published it before this one did.
    [Fact]
    public async Task A_last_try_that_loses_its_publish_finishes_the_move_of_the_copy_that_won()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await SeedAsync(kit, Original);
        kit.Kit.Schedule.Hook = (step, _) => step == SchedulePointStep.Publish ? kit.SetAsync(kit.N("k"), Original) : Task.CompletedTask;

        var last = await kit.Client.Promotion.PromoteAsync("k", HashPromotionFlavour.Finish, Ct);

        last.Status.Should().Be(HashPromotionStatus.Complete);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(Original);
        kit.Kit.Schedule.Steps.Count(step => step == SchedulePointStep.ReadSource).Should().Be(1, "L was read for the lost publish");
    }

    [Fact]
    public async Task A_merge_that_meets_one_key_sends_no_step_more()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await SeedAsync(kit, Original);

        (await MergeAsync(kit, ("d", "4"))).Outcome.Should().Be(WriteOutcome.Committed);
        kit.Kit.Schedule.Steps.Should().Equal(
            SchedulePointStep.ProbeSource,
            SchedulePointStep.Capture,
            SchedulePointStep.ReadSource,
            SchedulePointStep.StageHash,
            SchedulePointStep.Publish,
            SchedulePointStep.ConfirmDestination,
            SchedulePointStep.CompareDelete,
            SchedulePointStep.HashWrite);

        kit.Kit.Schedule.Reset();
        (await MergeAsync(kit, ("e", "5"))).Outcome.Should().Be(WriteOutcome.Committed);
        kit.Kit.Schedule.Steps.Should().Equal(SchedulePointStep.ProbeSource, SchedulePointStep.HashWrite);
    }

    // On the way back N outranks L, so a try copies N again over the L that a mover left, and deletes N.
    [Theory]
    [InlineData(false, true, true)]
    [InlineData(false, false, false)]
    [InlineData(true, true, false)]
    [InlineData(true, false, true)]
    public async Task On_the_way_back_the_first_try_of_a_write_finishes_a_move_that_ended_before_its_delete(bool removal, bool noOrigin, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin, sourceDeletePoll: MoverWait);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3", direction: "rev");
        await kit.SetAsync(kit.N("k"), Original);
        kit.Kit.Schedule.Hook = (step, _) => step == SchedulePointStep.CompareDelete ? throw new OperationCanceledException() : Task.CompletedTask;
        var moving = async () => await MoverOf(kit.Client).MoveBackAsync("k", kit.Kit.Id, AlwaysOwned.Instance, Ct);
        await moving.Should().ThrowAsync<OperationCanceledException>();
        await AssertBothAsync(kit);

        var written = removal ? await kit.Client.RemoveFieldsAsync("k", ["a"], Ct) : await MergeAsync(kit, ("a", "11"));

        written.Outcome.Should().Be(WriteOutcome.Committed);
        kit.Kit.Schedule.Steps.Count(step => step == SchedulePointStep.Capture).Should().Be(1);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        var expected = new Dictionary<string, string>(Original) { ["a"] = "11" };
        if (removal)
        {
            expected.Remove("a");
        }

        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(expected);
    }

    private static Dictionary<string, string> StandardOf(string state) => state switch
    {
        "a merge made it" => new() { ["d"] = "0" },
        "a field was removed" => new() { ["a"] = "1", ["c"] = "3" },
        "a field cannot be read" => new(Original) { ["c"] = "junk:3" },
        "it holds tags" => new(Original) { [KnownFieldNames.TagsKey] = "t" },
        _ => new() { [KnownFieldNames.VersionKey] = "1" },
    };

    private static async Task SeedAsync(KeyMoveHashKit kit, Dictionary<string, string> fields)
    {
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S3");
        await kit.SetAsync(kit.L("k"), fields, TimeSpan.FromMinutes(5));
    }

    private static HashMover<Item> MoverOf(KeyMoveHashClient<Item> client) => new(client.Parts, client.Promotion, client.ReversePromotion);

    private static async Task EndBeforeDeleteAsync(KeyMoveHashKit kit, bool byMover)
    {
        kit.Kit.Schedule.Hook = (step, _) => step == SchedulePointStep.CompareDelete ? throw new OperationCanceledException() : Task.CompletedTask;
        Func<Task> moving = byMover
            ? async () => await MoverOf(kit.Client).MoveAsync("k", TimeSpan.Zero, kit.Kit.Id, AlwaysOwned.Instance, null, Ct)
            : async () => await kit.Client.ReadAsync("k", null, Ct);
        await moving.Should().ThrowAsync<OperationCanceledException>();
        await AssertBothAsync(kit);
    }

    private static async Task AssertBothAsync(KeyMoveHashKit kit)
    {
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeTrue();
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeTrue();
        kit.Kit.Schedule.Hook = null;
        kit.Kit.Schedule.Reset();
    }

    private static Task<WriteResult> MergeAsync(KeyMoveHashKit kit, params (string Field, string? Value)[] fields) =>
        kit.Client.SetAsync("k", KeyMoveHashKit.Items(fields), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct).AsTask();
}
