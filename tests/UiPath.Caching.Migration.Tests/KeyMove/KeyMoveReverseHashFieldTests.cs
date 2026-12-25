using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// Field writes of a hash cache without an origin while its group copies back and is copied back: a hash too large for one staging chunk, its field deletes, and its conditional writes.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveReverseHashFieldTests(RedisFixture fixture)
{
    private static readonly Dictionary<string, string> Large = Enumerable.Range(0, 1100).ToDictionary(i => $"field{i}", i => $"{i}");

    private static readonly TimeSpan TenDays = TimeSpan.FromDays(10);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(KeyMoveStates.Copying, MoveSide.Standard)]
    [InlineData(KeyMoveStates.Copying, MoveSide.InPlace)]
    [InlineData(KeyMoveStates.Copied, MoveSide.InPlace)]
    public async Task A_field_delete_is_kept_by_every_later_read_and_promotion(string state, object heldOn)
    {
        await using var kit = await StartAsync(state, (MoveSide)heldOn);
        var expected = new Dictionary<string, string>(Large);
        expected.Remove("field7");
        expected.Remove("field900");

        (await kit.Client.RemoveFieldsAsync("k", ["field7", "field900"], Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        await ExpectAsync(kit, expected);
        _ = await new HashMover<Item>(kit.Client.Parts, kit.Client.Promotion, kit.Client.ReversePromotion).MoveBackAsync("k", kit.Kit.Id, AlwaysOwned.Instance, Ct);
        await ExpectAsync(kit, expected);
        await ExpectOneCopyAsync(kit, MoveSide.InPlace);
    }

    // An older in-place copy is left by an earlier write that failed between its steps; the standard hash hides it.
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task A_delete_of_every_field_never_shows_an_older_in_place_copy(bool noOrigin, bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts, noOrigin);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(KeyMoveStates.Copying, direction: MoverPasses.Reverse);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["a"] = "1", ["b"] = "2" });
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["old"] = "0" });

        (await kit.Client.RemoveFieldsAsync("k", ["a", "b"], Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Client.ReadAsync("k", null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
    }

    [Theory]
    [InlineData("a", "1", 2, "too_large")]
    [InlineData("a", "junk:x", 4096, "unreadable")]
    public async Task A_field_delete_is_not_sent_while_the_standard_hash_cannot_move_back(string field, string stored, int maxFields, string reason)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true, maxFields: maxFields);
        using var meters = new MeterCollector(kit.Kit.Cid);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(KeyMoveStates.Copying, direction: MoverPasses.Reverse);
        var held = new Dictionary<string, string> { [field] = stored, ["b"] = "2", ["c"] = "3" };
        await kit.SetAsync(kit.N("k"), held);

        (await kit.Client.RemoveFieldsAsync("k", ["b"], Ct)).Outcome.Should().Be(WriteOutcome.NotSent);

        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(held);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        meters.Count(RouterTelemetry.KeyMoveMergeBlocked, "reason", reason).Should().Be(1);
    }

    [Theory]
    [InlineData(KeyMoveStates.Copying, MoveSide.Standard)]
    [InlineData(KeyMoveStates.Copying, MoveSide.InPlace)]
    [InlineData(KeyMoveStates.Copied, MoveSide.InPlace)]
    public async Task A_write_of_one_field_keeps_every_other_field_of_a_large_hash(string state, object heldOn)
    {
        await using var kit = await StartAsync(state, (MoveSide)heldOn);

        (await MergeAsync(kit)).Outcome.Should().Be(WriteOutcome.Committed);

        await ExpectAsync(kit, new Dictionary<string, string>(Large) { ["field7"] = "new" });
        await ExpectOneCopyAsync(kit, MoveSide.InPlace);
    }

    // The drain lets a group into copied-back only once no such hash is left; a write that found one would hide its other fields.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_write_of_one_field_is_refused_while_a_copied_back_group_still_holds_the_standard_hash(bool delete)
    {
        await using var kit = await StartAsync(KeyMoveStates.Copied, MoveSide.Standard);

        var write = delete ? await kit.Client.RemoveFieldsAsync("k", ["field7"], Ct) : await MergeAsync(kit);

        write.Outcome.Should().Be(WriteOutcome.NotSent);

        await ExpectAsync(kit, Large);
        await ExpectOneCopyAsync(kit, MoveSide.Standard);
    }

    [Theory]
    [InlineData(KeyMoveStates.Copying, MoveSide.Standard)]
    [InlineData(KeyMoveStates.Copying, MoveSide.InPlace)]
    [InlineData(KeyMoveStates.Copied, MoveSide.Standard)]
    [InlineData(KeyMoveStates.Copied, MoveSide.InPlace)]
    public async Task Conditional_writes_answer_unavailable_and_change_nothing(string state, object heldOn)
    {
        await using var kit = await StartAsync(state, (MoveSide)heldOn);

        var set = await kit.Client.SetFieldsIfAsync("k", "field7", new Item("7"), KeyMoveHashKit.Items(("field8", "new")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct);
        var remove = await kit.Client.RemoveIfAsync("k", "field7", new Item("7"), Ct);

        (set.Outcome, set.ConditionUnavailable).Should().Be((WriteOutcome.NotSent, true));
        (remove.Outcome, remove.ConditionUnavailable).Should().Be((WriteOutcome.NotSent, true));
        kit.Kit.Schedule.Steps.Should().BeEmpty();
        await ExpectOneCopyAsync(kit, (MoveSide)heldOn);
        (await kit.AllFieldsAsync(KeyOn(kit, (MoveSide)heldOn))).Should().BeEquivalentTo(Large);
    }

    private static string KeyOn(KeyMoveHashKit kit, MoveSide side) => side == MoveSide.Standard ? kit.N("k") : kit.L("k");

    private static async Task<WriteResult> MergeAsync(KeyMoveHashKit kit) =>
        await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("field7", "new")), new HashWriteOptions(HashCacheSetOption.HashReplace, kit.Kit.Clock.ToDateTimeOffset(TenDays)), Ct);

    private static async Task ExpectAsync(KeyMoveHashKit kit, Dictionary<string, string> expected)
    {
        var read = await kit.Client.ReadAsync("k", null, Ct);
        read.Kind.Should().Be(ReadOutcome.Found);
        read.Fields!.ToDictionary(f => f.Key, f => f.Value!.Name).Should().BeEquivalentTo(expected);
    }

    private static async Task ExpectOneCopyAsync(KeyMoveHashKit kit, MoveSide side)
    {
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().Be(side == MoveSide.Standard);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().Be(side == MoveSide.InPlace);
        (await kit.Db.KeyTimeToLiveAsync(KeyOn(kit, side)))!.Value.Should().BeCloseTo(TenDays, TimeSpan.FromMinutes(1));
    }

    private async Task<KeyMoveHashKit> StartAsync(string state, MoveSide heldOn)
    {
        var kit = await KeyMoveHashKit.CreateAsync(fixture, noOrigin: true);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync(state, direction: MoverPasses.Reverse);
        await kit.SetAsync(KeyOn(kit, heldOn), Large, TenDays);
        return kit;
    }
}
