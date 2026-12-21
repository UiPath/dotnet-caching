using StackExchange.Redis;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The conditional writes of the key move hash client: where the cache is not moving, or the move is done and swept, they are the plain path's; while its keys move they are not sent and are unavailable.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveHashConditionalTests(RedisFixture fixture)
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Where_writes_are_plain_a_conditional_write_goes_to_the_plain_client()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S0");

        (await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Client.RemoveIfAsync("k", "T", new Item("1"), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        kit.Plain.ConditionalSets.Should().Be(1);
        kit.Plain.ConditionalRemoves.Should().Be(1);
    }

    [Fact]
    public async Task Once_the_move_is_done_and_swept_a_conditional_write_goes_to_the_one_standard_copy()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);

        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1", ["D"] = "data", ["_tags_"] = "x" }, TimeSpan.FromMinutes(10));

        (await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        var stored = await kit.AllFieldsAsync(kit.N("k"));
        stored.Should().Contain("F", "0").And.Contain("T", "1").And.Contain("D", "data");
        stored.Should().NotContainKey("_tags_", "the write clears the marker, so the hash reads as whole");
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k"))).Should().NotBeNull("a merge that names no expiry keeps the life of the hash");

        (await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "2")), new HashWriteOptions(HashCacheSetOption.HashReplace, null) { Persist = true }, Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k"))).Should().BeNull();

        var missed = await kit.Client.SetFieldsIfAsync("k", "T", new Item("9"), KeyMoveHashKit.Items(("F", "3")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct);
        missed.ConditionNotMet.Should().BeTrue();
        (await kit.FieldsAsync(kit.N("k")))["F"].Should().Be("2");

        (await kit.Client.RemoveIfAsync("k", "T", new Item("1"), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Db.KeyExistsAsync(kit.N("k"))).Should().BeFalse();

        kit.Plain.ConditionalSets.Should().Be(0, "the plain client is the in-place copy, which is gone");
        kit.Plain.ConditionalRemoves.Should().Be(0);
    }

    [Fact]
    public async Task A_move_that_started_again_after_the_plan_was_taken_refuses_the_write_and_changes_nothing()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        var original = new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" };
        await kit.SetAsync(kit.N("k"), original);

        // The records of both sides already hold the identity of a move in the other direction; the node's rules have not caught up.
        await kit.Kit.AdvanceRecordsAsync("k", 99, "reverse");

        var merge = await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct);
        var removal = await kit.Client.RemoveIfAsync("k", "T", new Item("1"), Ct);

        merge.ConditionUnavailable.Should().BeTrue();
        merge.Outcome.Should().Be(WriteOutcome.NotSent);
        removal.ConditionUnavailable.Should().BeTrue();
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(original);
    }

    [Fact]
    public async Task A_failed_standard_step_that_is_still_being_retried_makes_the_conditional_write_unavailable_until_it_ends()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        var original = new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" };
        await kit.SetAsync(kit.N("k"), original);
        kit.Client.Retries.Add("k", kit.Kit.Clock.GetUtcNow().AddMinutes(1), _ => Task.FromResult(false));
        var options = new HashWriteOptions(HashCacheSetOption.HashReplace, null);

        var merge = await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), options, Ct);
        var removal = await kit.Client.RemoveIfAsync("k", "T", new Item("1"), Ct);

        merge.ConditionUnavailable.Should().BeTrue();
        removal.ConditionUnavailable.Should().BeTrue();
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(original);
    }

    [Fact]
    public async Task A_command_that_may_have_run_is_unknown_and_keeps_the_settle_bound_of_the_library()
    {
        var failing = false;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, interceptDb: db => InterceptingProxy.Wrap(db, (method, _) =>
            failing && method.Name == nameof(IDatabase.ScriptEvaluateAsync)
                ? Task.FromException<RedisResult>(new TimeoutException("the answer was lost"))
                : InterceptingProxy.Proceed));
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });
        failing = true;

        var merge = await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct);

        merge.Outcome.Should().Be(WriteOutcome.Unknown);
        merge.SettleWithin.Should().Be(TimeSpan.FromSeconds(30));
    }

    [Fact]
    public async Task A_cancelled_token_is_not_sent_and_is_unavailable_on_the_standard_copy()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        var merge = await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), cancelled.Token);

        merge.ConditionUnavailable.Should().BeTrue();
        (await kit.FieldsAsync(kit.N("k")))["F"].Should().Be("1");
    }

    [Fact]
    public async Task Done_but_not_yet_swept_a_conditional_write_is_unavailable()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: false);

        var merge = await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct);

        merge.ConditionUnavailable.Should().BeTrue();
        kit.Plain.ConditionalSets.Should().Be(0);
    }

    [Theory]
    [InlineData("S1")]
    [InlineData("S3")]
    [InlineData("S5")]
    public async Task While_the_keys_move_a_conditional_write_is_unavailable_and_writes_nothing(string state)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        var original = new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" };
        await kit.SetAsync(kit.L("k"), original);
        await kit.Kit.SetStateAsync(state, nPop: state == "S1" ? 0 : 1);

        var merge = await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct);
        var removal = await kit.Client.RemoveIfAsync("k", "T", new Item("1"), Ct);

        merge.ConditionUnavailable.Should().BeTrue();
        removal.ConditionUnavailable.Should().BeTrue();
        merge.ConditionNotMet.Should().BeFalse();
        kit.Plain.ConditionalSets.Should().Be(0);
        kit.Plain.ConditionalRemoves.Should().Be(0);
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(original);
    }
}
