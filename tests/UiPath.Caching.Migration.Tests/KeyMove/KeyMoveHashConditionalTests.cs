using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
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

    // A write of the standard copy that failed while the move was done but not swept is retried by the node that sent it, and another node may have applied a conditional write by then.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_retry_of_a_standard_step_is_dropped_once_another_node_applied_a_conditional_write(bool retriedIsDelete)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: false);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.StandardWrite)
            {
                kit.Kit.Connected = false;
            }

            return Task.CompletedTask;
        };
        var stuck = retriedIsDelete
            ? await kit.Client.RemoveAsync("k", Ct)
            : await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("F", "9")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), Ct);
        stuck.Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Client.Retries.Count.Should().Be(1);
        kit.Kit.Schedule.Hook = null;
        kit.Kit.Connected = true;
        kit.Kit.ApplyRules("S5", swept: true);
        var peer = kit.CreatePeer();

        var applied = retriedIsDelete
            ? await peer.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct)
            : await peer.RemoveIfAsync("k", "T", new Item("1"), Ct);
        applied.Outcome.Should().Be(WriteOutcome.Committed);
        await kit.Client.Retries.RunDueAsync(all: true);

        kit.Client.Retries.Count.Should().Be(0);
        if (retriedIsDelete)
        {
            (await kit.FieldsAsync(kit.N("k"))).Should().Contain("F", "0", "the delete that was retried must not undo the merge that applied after it");
        }
        else
        {
            (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse("the write that was retried must not bring back a hash that was removed after it");
        }
    }

    [Fact]
    public async Task A_retry_of_a_standard_step_lands_when_no_conditional_write_applied_since()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: false);
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.StandardWrite)
            {
                kit.Kit.Connected = false;
            }

            return Task.CompletedTask;
        };
        (await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("F", "9")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Kit.Schedule.Hook = null;
        kit.Kit.Connected = true;
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse("the source was deleted before the disconnection");

        await kit.Client.Retries.RunDueAsync(all: true);

        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["F"] = "9" });
        kit.Client.Retries.Count.Should().Be(0);
    }

    // The fence is a key of its own, so it can be evicted before its life ends (a volatile-* policy does) or expire between two attempts. Absence proves nothing, so the retry that finds it gone is dropped.
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task A_retry_that_finds_the_fence_gone_is_dropped_whether_it_was_evicted_or_expired_and_whether_or_not_a_conditional_write_applied(bool peerApplied, bool expired)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: false);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.StandardWrite)
            {
                kit.Kit.Connected = false;
            }

            return Task.CompletedTask;
        };
        (await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("F", "9")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Kit.Schedule.Hook = null;
        kit.Kit.Connected = true;
        (await kit.Kit.FenceAsync("k")).Should().NotBeNull("the token the retry is judged against was taken before the first attempt");
        if (peerApplied)
        {
            kit.Kit.ApplyRules("S5", swept: true);
            (await kit.CreatePeer().RemoveIfAsync("k", "T", new Item("1"), Ct)).Outcome.Should().Be(WriteOutcome.Committed);
        }

        var fence = kit.Kit.Names.ForwardFence(kit.N("k"));
        if (expired)
        {
            (await kit.Db.KeyExpireAsync(fence, new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Utc))).Should().BeTrue();
        }
        else
        {
            (await kit.Db.KeyDeleteAsync(fence)).Should().BeTrue();
        }

        await kit.Client.Retries.RunDueAsync(all: true);

        kit.Client.Retries.Count.Should().Be(0);
        if (peerApplied)
        {
            (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse("the retry must not bring back what the conditional delete removed");
        }
        else
        {
            (await kit.FieldsAsync(kit.N("k"))).Should().Contain("F", "1", "a retry that cannot prove that nothing moved is not applied");
        }
    }

    // The token is taken before the source is touched, so a failure to take it leaves the source as it was and nothing pending.
    [Fact]
    public async Task A_write_whose_fence_token_cannot_be_taken_leaves_the_source_and_the_copy_as_they_were()
    {
        var failing = false;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, interceptDb: db => InterceptingProxy.Wrap(db, (method, _) =>
            failing && method.Name == nameof(IDatabase.StringSetAsync)
                ? Task.FromException<bool>(new TimeoutException("the connection dropped"))
                : InterceptingProxy.Proceed));
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: false);
        var original = new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" };
        await kit.SetAsync(kit.L("k"), original);
        await kit.SetAsync(kit.N("k"), original);
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            failing = step == SchedulePointStep.FenceObserve;
            return Task.CompletedTask;
        };

        var result = await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("F", "9")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), Ct);

        result.Outcome.Should().Be(WriteOutcome.NotSent);
        (await kit.FieldsAsync(kit.L("k"))).Should().BeEquivalentTo(original, "the source copy is deleted only once the token is held");
        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(original);
        kit.Client.Retries.Count.Should().Be(0);
    }

    [Fact]
    public async Task A_conditional_write_that_applies_replaces_the_forward_fence_and_one_that_does_not_leaves_it()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });

        (await kit.Client.SetFieldsIfAsync("k", "T", new Item("9"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct)).ConditionNotMet.Should().BeTrue();
        (await kit.Kit.FenceAsync("k")).Should().BeNull();
        (await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Kit.FenceAsync("k")).Should().NotBeNull();
        (await kit.Db.KeyTimeToLiveAsync(kit.Kit.Names.ForwardFence(kit.N("k")))).Should().BeLessThanOrEqualTo(TimeSpan.FromSeconds(60));
    }

    [Fact]
    public async Task A_relative_life_is_counted_by_the_server_when_the_script_runs()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });

        var merge = await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null) { Relative = TimeSpan.FromSeconds(30) }, Ct);

        merge.Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Db.KeyTimeToLiveAsync(kit.N("k"))).Should().BeGreaterThan(TimeSpan.FromSeconds(25)).And.BeLessThanOrEqualTo(TimeSpan.FromSeconds(30));
    }

    // The deadline is an instant the server judges: a clock of this node that has not reached it yet does not give the hash more life.
    [Fact]
    public async Task A_deadline_the_server_has_passed_ends_the_hash_though_the_clock_of_the_node_has_not_reached_it()
    {
        // The clock of the node is years behind the server, so the deadline is ahead of the node and behind the server.
        var clock = new ManualTimeProvider(new DateTimeOffset(2020, 1, 1, 0, 0, 0, TimeSpan.Zero));
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, clock: clock);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });
        var deadline = clock.GetUtcNow().AddMinutes(1);

        var merge = await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, deadline), Ct);

        merge.Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    [Fact]
    public async Task A_guard_on_a_field_the_library_reads_but_does_not_let_a_caller_write_is_checked()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, standard: new ItemHashCodec(systemFields: true, rejectReserved: true));
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["_revision_"] = "5", ["F"] = "1" });

        var stale = await kit.Client.SetFieldsIfAsync("k", "_revision_", new Item("4"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct);
        var held = await kit.Client.SetFieldsIfAsync("k", "_revision_", new Item("5"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct);

        stale.ConditionNotMet.Should().BeTrue();
        held.Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.AllFieldsAsync(kit.N("k")))["F"].Should().Be("0");
        var write = () => ((IKeyMoveHashCodec<Item>)new ItemHashCodec(systemFields: true, rejectReserved: true)).EncodeFields(KeyMoveHashKit.Items(("_revision_", "5")), null);
        write.Should().Throw<ArgumentException>("a write of that field is refused, so the guard cannot have gone through the write encoding");
    }

    [Fact]
    public async Task A_data_key_that_is_not_a_hash_is_a_condition_that_does_not_hold_and_not_an_unknown_outcome()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.Db.StringSetAsync(kit.N("k"), "text");

        var merge = await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct);
        var removal = await kit.Client.RemoveIfAsync("k", "T", new Item("1"), Ct);

        merge.ConditionNotMet.Should().BeTrue();
        removal.ConditionNotMet.Should().BeTrue();
        (await kit.Db.StringGetAsync(kit.N("k"))).ToString().Should().Be("text");
    }

    [Fact]
    public async Task A_refused_eval_means_the_script_never_ran_so_the_write_is_unavailable_and_not_unknown()
    {
        var refusing = false;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, interceptDb: db => InterceptingProxy.Wrap(db, (method, _) =>
            refusing && method.Name == nameof(IDatabase.ScriptEvaluateAsync)
                ? Task.FromException<RedisResult>(new RedisServerException(RedisErrorKind.Unknown, CommandFlags.None, "ERR unknown command 'EVAL', with args beginning with: "))
                : InterceptingProxy.Proceed));
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });
        var data = kit.Kit.Plane.Held!;
        kit.Kit.Plane.Data = data with { Scripts = new MoveScripts(data.Db, true, new Version(7, 0), allowFallback: false) };
        refusing = true;

        var merge = await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct);
        var removal = await kit.Client.RemoveIfAsync("k", "T", new Item("1"), Ct);

        merge.ConditionUnavailable.Should().BeTrue();
        removal.ConditionUnavailable.Should().BeTrue();
        (await kit.FieldsAsync(kit.N("k")))["F"].Should().Be("1");
    }}
