using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The conditional writes of the instance move hash client: in the one-copy states (off, and done after the sweep) the guard and the effect run in one script on the copy that holds the hash;
// while the move writes two copies the call answers that the condition did not hold, and nothing is written on either side.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveHashConditionalTests(TwoServerFixture fixture)
{
    private const string Key = "k";

    private static readonly HashWriteOptions Replace = new(HashCacheSetOption.KeyReplace, null);
    private static readonly HashWriteOptions Merge = new(HashCacheSetOption.HashReplace, null);

    public static TheoryData<string> OneCopyStages => [KeyMoveStates.Off, InstanceMoveRig.DoneSwept];

    public static TheoryData<string, bool> MovingStages => new()
    {
        { KeyMoveStates.Preparing, false },
        { KeyMoveStates.Copying, false },
        { KeyMoveStates.Copied, false },
        { KeyMoveStates.Done, false },
        { KeyMoveStates.Preparing, true },
        { KeyMoveStates.Copying, true },
        { KeyMoveStates.Copied, true },
    };

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_merge_whose_guard_holds_is_applied_keeps_the_other_fields_and_the_lifetime_and_one_whose_guard_differs_writes_nothing(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var client = rig.HashClient;
        (await client.SetAsync(Key, Fields(("T", "1"), ("F", "1"), ("D", "d")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var side = stage == KeyMoveStates.Off ? RecordSide.Src : RecordSide.Dst;
        await rig.Raw(side).KeyExpireAsync(rig.Data(side, Key), TimeSpan.FromMinutes(10));

        var applied = await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "0")), Merge, Ct);
        applied.Outcome.Should().Be(WriteOutcome.Committed);
        (await ReadAsync(client)).Should().BeEquivalentTo(Names(("T", "1"), ("F", "0"), ("D", "d")));
        (await rig.Raw(side).KeyTimeToLiveAsync(rig.Data(side, Key))).Should().BeGreaterThan(TimeSpan.FromMinutes(5), "a merge with no deadline leaves the lifetime the hash has");

        var stale = await client.SetFieldsIfAsync(Key, "T", new Item("0"), Fields(("F", "9")), Merge, Ct);
        stale.Outcome.Should().Be(WriteOutcome.NotSent);
        stale.ConditionNotMet.Should().BeTrue();
        (await ReadAsync(client)).Should().BeEquivalentTo(Names(("T", "1"), ("F", "0"), ("D", "d")));
    }

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_merge_with_no_fields_changes_only_the_lifetime_and_never_overwrites_the_metadata(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var client = rig.HashClient;
        (await client.SetAsync(Key, Fields(("T", "1"), ("D", "d")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var side = stage == KeyMoveStates.Off ? RecordSide.Src : RecordSide.Dst;
        var data = rig.Data(side, Key);
        var metadata = await rig.Raw(side).HashGetAsync(data, "_metadata_");

        (await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(), Merge, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await rig.Raw(side).KeyTimeToLiveAsync(data)).Should().BeNull("no expiry leaves the hash as it was, which had none");
        (await rig.Raw(side).HashGetAsync(data, "_metadata_")).Should().Be(metadata);

        var stale = await client.SetFieldsIfAsync(Key, "T", new Item("0"), Fields(), Merge, Ct);
        stale.ConditionNotMet.Should().BeTrue("the guard is checked for an empty merge too");
        (await ReadAsync(client)).Should().BeEquivalentTo(Names(("T", "1"), ("D", "d")));
    }
    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_removal_whose_guard_holds_deletes_the_hash_and_a_missing_hash_or_guard_field_never_matches(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var client = rig.HashClient;
        (await client.SetAsync(Key, Fields(("T", "1"), ("D", "d")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await client.RemoveIfAsync(Key, "T", new Item("0"), Ct)).ConditionNotMet.Should().BeTrue();
        (await client.RemoveIfAsync(Key, "missing", new Item("1"), Ct)).ConditionNotMet.Should().BeTrue();
        (await ReadAsync(client)).Should().BeEquivalentTo(Names(("T", "1"), ("D", "d")));

        (await client.RemoveIfAsync(Key, "T", new Item("1"), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await client.ReadAsync(Key, null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
        var again = await client.RemoveIfAsync(Key, "T", new Item("1"), Ct);
        again.ConditionNotMet.Should().BeTrue();
        (await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "0")), Merge, Ct)).ConditionNotMet.Should().BeTrue();
        (await client.ReadAsync(Key, null, Ct)).Kind.Should().Be(ReadOutcome.Absent, "a conditional merge never creates the hash");
    }

    [Theory]
    [MemberData(nameof(MovingStages))]
    public async Task While_the_move_writes_two_copies_a_conditional_write_answers_that_the_condition_did_not_hold_and_writes_nothing(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var client = rig.HashClient;
        (await client.SetAsync(Key, Fields(("T", "1"), ("F", "1")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var before = await ReadAsync(client);

        var merge = await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "0")), Merge, Ct);
        var removal = await client.RemoveIfAsync(Key, "T", new Item("1"), Ct);

        merge.ConditionNotMet.Should().BeTrue();
        removal.ConditionNotMet.Should().BeTrue();
        (await ReadAsync(client)).Should().BeEquivalentTo(before);
    }

    private static Dictionary<string, Item?> Fields(params (string Field, string Value)[] fields) =>
        fields.ToDictionary(f => f.Field, f => (Item?)new Item(f.Value), StringComparer.Ordinal);

    private static Dictionary<string, string> Names(params (string Field, string Value)[] fields) =>
        fields.ToDictionary(f => f.Field, f => f.Value, StringComparer.Ordinal);

    private static async Task<Dictionary<string, string>> ReadAsync(InstanceMoveHashClient<Item> client)
    {
        var read = await client.ReadAsync(Key, null, Ct);
        read.Kind.Should().Be(ReadOutcome.Found);
        return read.Fields!.ToDictionary(f => f.Key, f => f.Value!.Name, StringComparer.Ordinal);
    }
}
