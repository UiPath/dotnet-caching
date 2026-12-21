using StackExchange.Redis;
using StackExchange.Redis.KeyspaceIsolation;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The conditional writes of the instance move hash client: in the one-copy states (off, and done after the sweep) the guard and the effect run in one script on the copy that holds the hash;
// while the move writes two copies the call is not sent and is unavailable, and nothing is written on either side.
[Collection("TwoServers")]
[Trait("Category", "Integration")]
public sealed class InstanceMoveHashConditionalTests(TwoServerFixture fixture)
{
    private const string Key = "k";

    private static readonly HashWriteOptions Replace = new(HashCacheSetOption.KeyReplace, null);
    private static readonly HashWriteOptions Merge = new(HashCacheSetOption.HashReplace, null);
    private static readonly HashWriteOptions NoExpiry = new(HashCacheSetOption.HashReplace, null) { Persist = true };
    private static readonly HashWriteOptions Elapsed = new(HashCacheSetOption.HashReplace, DateTimeOffset.UnixEpoch);
    private static readonly HashWriteOptions Later = new(HashCacheSetOption.HashReplace, new DateTimeOffset(2100, 1, 1, 0, 0, 0, TimeSpan.Zero));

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
    public async Task A_merge_clears_the_tag_marker_in_the_same_step_so_the_hash_reads_as_whole(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var client = rig.HashClient;
        (await client.SetAsync(Key, Fields(("T", "1"), ("F", "1")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var side = stage == KeyMoveStates.Off ? RecordSide.Src : RecordSide.Dst;
        var data = rig.Data(side, Key);
        await rig.Raw(side).HashSetAsync(data, "_tags_", "x");

        (await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "0")), Merge, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await rig.Raw(side).HashExistsAsync(data, "_tags_")).Should().BeFalse();
        (await ReadAsync(client)).Should().BeEquivalentTo(Names(("T", "1"), ("F", "0")));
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
    public async Task A_merge_that_asks_for_no_expiry_takes_it_off_and_one_with_a_deadline_sets_it_while_one_that_names_none_keeps_it(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var client = rig.HashClient;
        (await client.SetAsync(Key, Fields(("T", "1"), ("D", "d")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var side = stage == KeyMoveStates.Off ? RecordSide.Src : RecordSide.Dst;
        var data = rig.Data(side, Key);
        await rig.Raw(side).KeyExpireAsync(data, TimeSpan.FromMinutes(10));

        (await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "0")), Merge, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await rig.Raw(side).KeyTimeToLiveAsync(data)).Should().NotBeNull("a merge that names no expiry keeps the one the hash has");

        (await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "1")), NoExpiry, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await rig.Raw(side).KeyTimeToLiveAsync(data)).Should().BeNull("an expiry that is asked for none is taken off");

        (await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "2")), Later, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await rig.Raw(side).KeyTimeToLiveAsync(data)).Should().BeGreaterThan(TimeSpan.FromDays(1));
    }

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_deadline_that_has_passed_when_the_command_goes_out_deletes_the_hash_only_when_the_guard_holds(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var client = rig.HashClient;
        (await client.SetAsync(Key, Fields(("T", "1"), ("D", "d")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await client.SetFieldsIfAsync(Key, "T", new Item("0"), Fields(("F", "0")), Elapsed, Ct)).ConditionNotMet.Should().BeTrue();
        (await ReadAsync(client)).Should().BeEquivalentTo(Names(("T", "1"), ("D", "d")));

        (await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "0")), Elapsed, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await client.ReadAsync(Key, null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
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
    public async Task While_the_move_writes_two_copies_a_conditional_write_is_unavailable_and_writes_nothing(string stage, bool reverse)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, reverse);
        await rig.UseAsync(stage, reverse);
        var client = rig.HashClient;
        (await client.SetAsync(Key, Fields(("T", "1"), ("F", "1")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var before = await ReadAsync(client);

        var merge = await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "0")), Merge, Ct);
        var removal = await client.RemoveIfAsync(Key, "T", new Item("1"), Ct);

        merge.ConditionUnavailable.Should().BeTrue();
        removal.ConditionUnavailable.Should().BeTrue();
        merge.ConditionNotMet.Should().BeFalse();
        merge.Outcome.Should().Be(WriteOutcome.NotSent);
        (await ReadAsync(client)).Should().BeEquivalentTo(before);
    }

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_cancelled_token_is_not_sent_and_does_not_throw(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var client = rig.HashClient;
        (await client.SetAsync(Key, Fields(("T", "1"), ("F", "1")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        var merge = await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "0")), Merge, cancelled.Token);
        var removal = await client.RemoveIfAsync(Key, "T", new Item("1"), cancelled.Token);

        merge.Outcome.Should().Be(WriteOutcome.NotSent);
        removal.Outcome.Should().Be(WriteOutcome.NotSent);
        (await ReadAsync(client)).Should().BeEquivalentTo(Names(("T", "1"), ("F", "1")));
    }

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_refused_eval_means_the_script_never_ran_so_the_write_is_not_sent_and_not_unknown(string stage)
    {
        var refusing = false;
        IDatabase Refuse(IDatabase database) => InterceptingProxy.Wrap(database, (method, _) =>
            refusing && method.Name == nameof(IDatabase.ScriptEvaluateAsync)
                ? Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.Unknown, CommandFlags.None, "ERR unknown command 'EVAL', with args beginning with: "))
                : InterceptingProxy.Proceed);

        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { EffectsOnSrc = Refuse, EffectsOnDst = Refuse });
        await rig.UseAsync(stage);
        var client = rig.HashClient;
        (await client.SetAsync(Key, Fields(("T", "1"), ("F", "1")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        refusing = true;

        var merge = await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "0")), Merge, Ct);
        var removal = await client.RemoveIfAsync(Key, "T", new Item("1"), Ct);

        merge.Outcome.Should().Be(WriteOutcome.NotSent);
        removal.Outcome.Should().Be(WriteOutcome.NotSent);
        refusing = false;
        (await ReadAsync(client)).Should().BeEquivalentTo(Names(("T", "1"), ("F", "1")));
    }

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_guard_on_a_field_the_library_reads_but_does_not_let_a_caller_write_is_checked(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { HashCodec = new ItemHashCodec(systemFields: true, rejectReserved: true) });
        await rig.UseAsync(stage);
        var client = rig.HashClient;
        (await client.SetAsync(Key, Fields(("F", "1")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var side = stage == KeyMoveStates.Off ? RecordSide.Src : RecordSide.Dst;
        await rig.Raw(side).HashSetAsync(rig.Data(side, Key), "_revision_", "5");

        var stale = await client.SetFieldsIfAsync(Key, "_revision_", new Item("4"), Fields(("F", "0")), Merge, Ct);
        var held = await client.SetFieldsIfAsync(Key, "_revision_", new Item("5"), Fields(("F", "0")), Merge, Ct);

        stale.ConditionNotMet.Should().BeTrue();
        held.Outcome.Should().Be(WriteOutcome.Committed);
        (await ReadAsync(client)).Should().Contain("F", "0");
    }

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_data_key_that_is_not_a_hash_is_a_condition_that_does_not_hold_and_not_an_unknown_outcome(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var side = stage == KeyMoveStates.Off ? RecordSide.Src : RecordSide.Dst;
        var data = rig.Data(side, Key);
        await rig.Raw(side).StringSetAsync(data, "text");

        var merge = await rig.HashClient.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "0")), Merge, Ct);
        var removal = await rig.HashClient.RemoveIfAsync(Key, "T", new Item("1"), Ct);

        merge.ConditionNotMet.Should().BeTrue();
        removal.ConditionNotMet.Should().BeTrue();
        (await rig.Raw(side).StringGetAsync(data)).ToString().Should().Be("text");
    }

    // The deadline is an instant the server judges: a clock of this node that has not reached it yet does not give the hash more life.
    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_deadline_the_server_has_passed_ends_the_hash_though_the_clock_of_the_node_has_not_reached_it(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var client = rig.HashClient;
        (await client.SetAsync(Key, Fields(("T", "1"), ("F", "1")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        rig.Kit.Time.StepUtc(TimeSpan.FromHours(-1));
        var deadline = rig.Kit.Time.GetUtcNow().AddMinutes(1);

        var merge = await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, deadline), Ct);

        merge.Outcome.Should().Be(WriteOutcome.Committed);
        (await client.ReadAsync(Key, null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
    }

    [Theory]
    [MemberData(nameof(OneCopyStages))]
    public async Task A_relative_life_is_counted_by_the_server_when_the_script_runs(string stage)
    {
        await using var rig = await InstanceMoveRig.OpenAsync(fixture);
        await rig.UseAsync(stage);
        var client = rig.HashClient;
        (await client.SetAsync(Key, Fields(("T", "1"), ("F", "1")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        var side = stage == KeyMoveStates.Off ? RecordSide.Src : RecordSide.Dst;

        var merge = await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null) { Relative = TimeSpan.FromSeconds(30) }, Ct);

        merge.Outcome.Should().Be(WriteOutcome.Committed);
        (await rig.Raw(side).KeyTimeToLiveAsync(rig.Data(side, Key))).Should().BeGreaterThan(TimeSpan.FromSeconds(25)).And.BeLessThanOrEqualTo(TimeSpan.FromSeconds(30));
    }
    // The clock is read before the first write: where the server refuses it to the user of the data connection, a merge that carries a deadline fails with the hash as it was.
    [Fact]
    public async Task A_deadline_merge_changes_nothing_when_the_server_refuses_the_clock()
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1, TWO_SERVER_SRC and TWO_SERVER_DST to run.");
        var user = $"notime{Guid.NewGuid():N}"[..20];
        await using var admin = await ConnectionMultiplexer.ConnectAsync(TwoServerFixture.Src + ",allowAdmin=true");
        await admin.GetDatabase().ExecuteAsync("ACL", "SETUSER", user, "on", ">pw", "~*", "&*", "+@all", "-time");
        try
        {
            await using var restricted = await ConnectionMultiplexer.ConnectAsync($"{TwoServerFixture.Src},user={user},password=pw");
            await using var rig = await InstanceMoveRig.OpenAsync(fixture, options: new InstanceMoveRig.RigOptions { EffectsOnSrc = prefixed => RestrictedLike(prefixed, admin, restricted) });
            await rig.UseAsync(KeyMoveStates.Off);
            var client = rig.HashClient;
            (await client.SetAsync(Key, Fields(("T", "1"), ("F", "1")), Replace, Ct)).Outcome.Should().Be(WriteOutcome.Committed);

            var merge = await client.SetFieldsIfAsync(Key, "T", new Item("1"), Fields(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, rig.Kit.Time.GetUtcNow().AddMinutes(10)), Ct);

            merge.Outcome.Should().NotBe(WriteOutcome.Committed);
            (await ReadAsync(client)).Should().BeEquivalentTo(Names(("T", "1"), ("F", "1")), "nothing was written before the script failed");
        }
        finally
        {
            await admin.GetDatabase().ExecuteAsync("ACL", "DELUSER", user);
        }
    }

    // The same keys as the database of the rig, on the connection of another user: the prefix of the rig is found by writing one key through it and asking the server what it is called.
    private static IDatabase RestrictedLike(IDatabase prefixed, ConnectionMultiplexer admin, ConnectionMultiplexer restricted)
    {
        var probe = $"probe{Guid.NewGuid():N}";
        prefixed.StringSet(probe, "1", TimeSpan.FromSeconds(30));
        var stored = (string)admin.GetServers()[0].Keys(pattern: "*" + probe).Single()!;
        prefixed.KeyDelete(probe);
        return restricted.GetDatabase().WithKeyPrefix(stored[..^probe.Length]);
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
