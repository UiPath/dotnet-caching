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
    }

    // The server judges the deadline with the commands the cache user already needed: a user without PEXPIREAT can still merge until a deadline, and a deadline that has passed deletes the hash.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_deadline_merge_needs_no_command_beyond_the_expiry_commands_the_user_already_had(bool passed)
    {
        var clock = new ManualTimeProvider(new DateTimeOffset(2020, 1, 1, 0, 0, 0, TimeSpan.Zero));
        await using var kit = passed
            ? await KeyMoveHashKit.CreateAsync(fixture, clock: clock)
            : await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });
        var user = $"nopexpireat{Guid.NewGuid():N}"[..20];
        await kit.Db.ExecuteAsync("ACL", "SETUSER", user, "on", ">pw", "~*", "&*", "+@all", "-pexpireat");
        try
        {
            var options = ConfigurationOptions.Parse(fixture.ConnectionString);
            options.User = user;
            options.Password = "pw";
            await using var restricted = await ConnectionMultiplexer.ConnectAsync(options);
            var db = restricted.GetDatabase();
            var data = kit.Kit.Plane.Held!;
            kit.Kit.Plane.Data = data with { Db = db, Scripts = new MoveScripts(db, true, new Version(7, 0)) };
            var deadline = (passed ? clock.GetUtcNow() : kit.Kit.Time.GetUtcNow()).AddMinutes(10);

            var merge = await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, deadline), Ct);

            merge.Outcome.Should().Be(WriteOutcome.Committed);
            if (passed)
            {
                (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse("the server had passed the deadline");
            }
            else
            {
                (await kit.FieldsAsync(kit.N("k")))["F"].Should().Be("0");
                (await kit.Db.KeyTimeToLiveAsync(kit.N("k"))).Should().BeGreaterThan(TimeSpan.FromMinutes(9)).And.BeLessThanOrEqualTo(TimeSpan.FromMinutes(10));
            }
        }
        finally
        {
            await kit.Db.ExecuteAsync("ACL", "DELUSER", user);
        }
    }

    // A server at its memory limit refuses a new key but runs a delete. The token that a retry is judged against is a new key, so a whole-key delete does not wait for one.
    [Fact]
    public async Task A_whole_key_delete_is_sent_when_the_server_is_too_full_to_take_a_token_and_a_write_is_not()
    {
        var full = false;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, interceptDb: db => InterceptingProxy.Wrap(db, (method, _) =>
            full && method.Name == nameof(IDatabase.StringSetAsync)
                ? Task.FromException<bool>(new RedisServerException(RedisErrorKind.OutOfMemory, CommandFlags.None, "OOM command not allowed when used memory > 'maxmemory'."))
                : InterceptingProxy.Proceed));
        await kit.Kit.PrepareAsync("k", "m");
        await kit.Kit.SetStateAsync("S5", swept: false);
        var original = new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" };
        foreach (var key in new[] { "k", "m" })
        {
            await kit.SetAsync(kit.L(key), original);
            await kit.SetAsync(kit.N(key), original);
        }

        full = true;
        var write = await kit.Client.SetAsync("m", KeyMoveHashKit.Items(("F", "9")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), Ct);
        var removal = await kit.Client.RemoveAsync("k", Ct);

        write.Outcome.Should().Be(WriteOutcome.NotSent);
        (await kit.FieldsAsync(kit.L("m"))).Should().BeEquivalentTo(original, "a write that cannot take its token leaves the source as it was");
        (await kit.FieldsAsync(kit.N("m"))).Should().BeEquivalentTo(original);
        removal.Outcome.Should().Be(WriteOutcome.Committed);
        (await kit.Kit.ExistsAsync(kit.L("k"))).Should().BeFalse();
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Kit.FenceAsync("k")).Should().NotBeNull("the delete sets the fence after it has freed what it deleted");
    }

    // With no token, a retry of a delete that did not reach the server is dropped, not applied over whatever happened since.
    [Fact]
    public async Task A_retry_of_a_delete_that_had_no_token_is_dropped_after_another_node_applied_a_conditional_write()
    {
        var full = false;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, interceptDb: db => InterceptingProxy.Wrap(db, (method, _) =>
            full && method.Name == nameof(IDatabase.StringSetAsync)
                ? Task.FromException<bool>(new RedisServerException(RedisErrorKind.OutOfMemory, CommandFlags.None, "OOM command not allowed when used memory > 'maxmemory'."))
                : InterceptingProxy.Proceed));
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: false);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });
        full = true;
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.StandardWrite)
            {
                kit.Kit.Connected = false;
            }

            return Task.CompletedTask;
        };
        (await kit.Client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Kit.Schedule.Hook = null;
        kit.Kit.Connected = true;
        full = false;
        kit.Kit.ApplyRules("S5", swept: true);
        (await kit.CreatePeer().SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        await kit.Client.Retries.RunDueAsync(all: true);

        kit.Client.Retries.Count.Should().Be(0);
        (await kit.FieldsAsync(kit.N("k"))).Should().Contain("F", "0", "the delete that was retried must not undo the merge");
    }

    // The scripts and the transaction fallback judge a retry the same way: it applies while the fence holds the token taken before the first attempt, and not once another token has replaced it.
    [Theory]
    [InlineData("set", true, false)]
    [InlineData("set", false, false)]
    [InlineData("set", true, true)]
    [InlineData("set", false, true)]
    [InlineData("remove", true, false)]
    [InlineData("remove", false, false)]
    [InlineData("remove", true, true)]
    [InlineData("remove", false, true)]
    [InlineData("fields", true, false)]
    [InlineData("fields", false, false)]
    [InlineData("fields", true, true)]
    [InlineData("fields", false, true)]
    public async Task A_retry_of_a_standard_step_applies_over_its_token_and_not_over_another_with_or_without_scripts(string operation, bool scripts, bool moved)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: false);
        var original = new Dictionary<string, string> { ["T"] = "1", ["F"] = "1", ["X"] = "1" };
        await kit.SetAsync(kit.L("k"), original);
        await kit.SetAsync(kit.N("k"), original);
        kit.Kit.Schedule.Hook = (step, _) =>
        {
            if (step == SchedulePointStep.StandardWrite)
            {
                kit.Kit.Connected = false;
            }

            return Task.CompletedTask;
        };
        var stuck = operation switch
        {
            "set" => await kit.Client.SetAsync("k", KeyMoveHashKit.Items(("F", "9")), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), Ct),
            "remove" => await kit.Client.RemoveAsync("k", Ct),
            _ => await kit.Client.RemoveFieldsAsync("k", ["X"], Ct),
        };
        stuck.Outcome.Should().Be(WriteOutcome.Unknown);
        kit.Kit.Schedule.Hook = null;
        kit.Kit.Connected = true;
        if (moved)
        {
            await kit.Db.StringSetAsync(kit.Kit.Names.ForwardFence(kit.N("k")), "another-token", TimeSpan.FromMinutes(1));
        }

        await kit.Client.Retries.RunDueAsync(all: true);

        kit.Client.Retries.Count.Should().Be(0);
        var left = await kit.FieldsAsync(kit.N("k"));
        if (moved)
        {
            left.Should().BeEquivalentTo(original, "a retry that finds another token is dropped");
            return;
        }

        switch (operation)
        {
            case "set":
                left.Should().BeEquivalentTo(new Dictionary<string, string> { ["F"] = "9" });
                break;
            case "remove":
                (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
                break;
            default:
                left.Should().BeEquivalentTo(new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });
                break;
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_whole_key_delete_with_no_retry_leaves_a_fence_of_its_own_with_scripts_and_none_without_them(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: false);
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["T"] = "1" });
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1" });

        (await kit.Client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        if (scripts)
        {
            (await kit.Kit.FenceAsync("k")).Should().NotBeNull("the script sets it in the same step");
        }
        else
        {
            (await kit.Kit.FenceAsync("k")).Should().BeNull("nothing is written after the transaction that deleted");
        }
    }

    // The clock is read before the first write: a user who may write but may not read the time gets a script that fails with nothing changed, the fence included.
    [Fact]
    public async Task A_deadline_merge_changes_nothing_when_the_server_refuses_the_clock()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });

        await UsingRestrictedUserAsync(kit, "-time", async () =>
        {
            var deadline = kit.Kit.Time.GetUtcNow().AddMinutes(10);

            var merge = await kit.Client.SetFieldsIfAsync("k", "T", new Item("1"), KeyMoveHashKit.Items(("F", "0")), new HashWriteOptions(HashCacheSetOption.HashReplace, deadline), Ct);

            merge.Outcome.Should().NotBe(WriteOutcome.Committed);
            (await kit.FieldsAsync(kit.N("k")))["F"].Should().Be("1");
            (await kit.Kit.FenceAsync("k")).Should().BeNull("a change that did not apply leaves the fence as it was");
        });
    }

    // A server at its memory limit runs a delete and refuses a new key, and a script that has deleted may still write. The delete comes first, the old token goes with it, and a token that is refused is not an error.
    [Fact]
    public async Task A_guarded_delete_ends_with_no_token_that_an_older_retry_could_use_even_when_the_server_refuses_a_new_one()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });
        await kit.Db.StringSetAsync(kit.Kit.Names.ForwardFence(kit.N("k")), "older-token", TimeSpan.FromMinutes(1));

        await UsingRestrictedUserAsync(kit, "-set", async () =>
        {
            var removal = await kit.Client.RemoveIfAsync("k", "T", new Item("1"), Ct);

            removal.Outcome.Should().Be(WriteOutcome.Committed);
            (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
            (await kit.Kit.FenceAsync("k")).Should().BeNull("the token that was valid before the delete is not valid after it");
        });
    }

    // Without scripts the delete and the end of the old token are one transaction, and no token is written after it: a token that was retired is not restored by this attempt or by an older one, whatever else has happened to the fence since.
    [Fact]
    public async Task A_delete_without_scripts_leaves_the_fence_absent_and_takes_no_token_after_it_even_when_the_server_is_too_full_for_one()
    {
        var takes = 0;
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, useScripts: false, interceptDb: db => InterceptingProxy.Wrap(db, (method, arguments) =>
        {
            if (method.Name != nameof(IDatabase.StringSetAsync))
            {
                return InterceptingProxy.Proceed;
            }

            return Interlocked.Increment(ref takes) == 1
                ? InterceptingProxy.Proceed
                : Task.FromException<bool>(new RedisServerException(RedisErrorKind.OutOfMemory, CommandFlags.None, "OOM command not allowed when used memory > 'maxmemory'."));
        }));
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: false);
        await kit.SetAsync(kit.L("k"), new Dictionary<string, string> { ["T"] = "1" });
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1" });

        (await kit.Client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Committed);

        takes.Should().Be(1, "only the token taken before the delete");
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Kit.FenceAsync("k")).Should().BeNull("the token before the delete went with it and none was written after");
    }

    // A retry finds the token it was sent with or its own, and nothing else: a fence that is absent, or that another node has set, ends it, so a delete that already ran is not run again over what was written since.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_retry_of_a_delete_is_dropped_when_the_fence_is_absent_or_another_node_has_set_it_and_the_retired_token_does_not_come_back(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture, scripts);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: false);
        var fence = kit.Kit.Names.ForwardFence(kit.N("k"));
        var keys = new FencedKeys(fence, kit.N("k"), kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N("k")));
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1" });
        await kit.Db.StringSetAsync(fence, "baseline", TimeSpan.FromMinutes(1));

        (await kit.Kit.Scripts.StandardDeleteAsync(keys, kit.Kit.Id, "nonce", 60_000, new FenceRetry("baseline"))).Should().Be(1);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        (await kit.Kit.FenceAsync("k")).Should().Be(scripts ? "nonce" : null);

        // Another node has written since, and an older retry that held the token from before comes late.
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "2" });
        await kit.Db.StringSetAsync(fence, "peer", TimeSpan.FromMinutes(1));
        (await kit.Kit.Scripts.StandardDeleteAsync(keys, kit.Kit.Id, "nonce", 60_000, new FenceRetry("baseline"))).Should().Be(MoveScripts.Superseded);
        (await kit.Kit.FenceAsync("k")).Should().Be("peer");

        await kit.Db.KeyDeleteAsync(fence);
        (await kit.Kit.Scripts.StandardDeleteAsync(keys, kit.Kit.Id, "nonce", 60_000, new FenceRetry("baseline"))).Should().Be(MoveScripts.Superseded);
        (await kit.FieldsAsync(kit.N("k")))["T"].Should().Be("2");
        (await kit.Kit.FenceAsync("k")).Should().BeNull("a retry that was dropped writes no token");
    }

    // The data and the old fence go in one command, so a user who may not remove the fence loses nothing: the server refuses the command before it removes either key.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_delete_by_a_user_who_may_not_remove_the_fence_removes_neither_key(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        Assert.SkipUnless(RedisFixture.GetPrimaryVersion(kit.Db.Multiplexer).Major >= 7, "Needs ACL selectors, which Redis 7 adds.");
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1", ["F"] = "1" });
        var fence = kit.Kit.Names.ForwardFence(kit.N("k"));
        await kit.Db.StringSetAsync(fence, "older-token", TimeSpan.FromMinutes(1));
        var keys = new FencedKeys(fence, kit.N("k"), kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N("k")));

        async Task Attempt()
        {
            if (scripts)
            {
                var removal = await kit.Client.RemoveIfAsync("k", "T", new Item("1"), Ct);
                removal.Outcome.Should().NotBe(WriteOutcome.Committed);
            }

            var moveScripts = kit.Kit.Plane.Data!.Scripts;
            var direct = async () => await moveScripts.StandardDeleteAsync(keys, kit.Kit.Id, "nonce", 60_000);
            if (scripts)
            {
                await direct.Should().ThrowAsync<RedisServerException>();
                return;
            }

            // A transaction with a command the user may not run is refused whole when it is queued: it fails or never commits, and what matters is that neither key is gone.
            await Record.ExceptionAsync(async () => await direct());
        }

        // A script removes keys with DEL and the client's transaction with UNLINK, so the command that is held back is the one that the path uses.
        var command = scripts ? "del" : "unlink";
        await UsingRestrictedUserAsync(kit, [$"-{command}", $"(~{GlobEscaped(kit.N("k"))} +{command})"], Attempt, scripts);

        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeTrue("the data was not removed without the fence");
        (await kit.Kit.FenceAsync("k")).Should().Be("older-token");
    }

    // A field delete and an expiry set the new fence after the change, so a full server (here, a user who may not write the key) still makes the change, and no token from before it is left.
    [Theory]
    [InlineData("fields")]
    [InlineData("expiry")]
    [InlineData("absent")]
    public async Task A_field_delete_or_an_expiry_changes_the_hash_and_leaves_no_old_token_when_the_new_fence_is_refused(string operation)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        if (operation != "absent")
        {
            await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["a"] = "1", ["b"] = "1" });
        }

        var fence = kit.Kit.Names.ForwardFence(kit.N("k"));
        await kit.Db.StringSetAsync(fence, "older-token", TimeSpan.FromMinutes(1));
        var control = kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N("k"));
        var bump = new FenceBump(fence, "nonce", 60_000);

        await UsingRestrictedUserAsync(kit, "-set", async () =>
        {
            var scripts = kit.Kit.Plane.Data!.Scripts;
            var code = operation == "fields"
                ? await scripts.HashDeleteFieldsAsync(kit.N("k"), control, kit.Kit.Id, ["a"], fence: bump)
                : await scripts.HashExpireAsync(kit.N("k"), control, kit.Kit.Id, kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromSeconds(-1)).ToUnixTimeMilliseconds(), bump);

            code.Should().Be(operation == "absent" ? 0 : 1);
        });

        if (operation == "fields")
        {
            (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["b"] = "1" });
        }
        else
        {
            (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
        }

        (await kit.Kit.FenceAsync("k")).Should().BeNull("the token from before the change is not valid after it");
    }

    // The old fence goes first, before anything changes: a user who may change the hash but not remove the fence gets a refusal with the hash as it was, not a change that nothing can undo while the old token still matches.
    [Theory]
    [InlineData("fields")]
    [InlineData("expiry")]
    public async Task A_field_delete_or_an_expiry_by_a_user_who_may_not_remove_the_fence_changes_nothing(string operation)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["a"] = "1", ["b"] = "1" });
        var fence = kit.Kit.Names.ForwardFence(kit.N("k"));
        await kit.Db.StringSetAsync(fence, "older-token", TimeSpan.FromMinutes(1));
        var control = kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N("k"));
        var bump = new FenceBump(fence, "nonce", 60_000);

        await UsingRestrictedUserAsync(kit, "-del", async () =>
        {
            var scripts = kit.Kit.Plane.Data!.Scripts;
            var change = operation == "fields"
                ? async () => await scripts.HashDeleteFieldsAsync(kit.N("k"), control, kit.Kit.Id, ["a"], fence: bump)
                : (Func<Task<long>>)(async () => await scripts.HashExpireAsync(kit.N("k"), control, kit.Kit.Id, kit.Kit.Clock.ToDateTimeOffset(TimeSpan.FromSeconds(-1)).ToUnixTimeMilliseconds(), bump));

            await change.Should().ThrowAsync<RedisServerException>();
        });

        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["a"] = "1", ["b"] = "1" });
        (await kit.Kit.FenceAsync("k")).Should().Be("older-token");
    }

    // The delete of the standard copy needs GET and DEL and nothing else for its result: the count of the one DEL is the data less the fence that was there, with scripts and in the transaction.
    [Theory]
    [InlineData(true, true, true)]
    [InlineData(true, true, false)]
    [InlineData(true, false, true)]
    [InlineData(true, false, false)]
    [InlineData(false, true, true)]
    [InlineData(false, true, false)]
    [InlineData(false, false, true)]
    [InlineData(false, false, false)]
    public async Task A_delete_of_the_standard_copy_reports_whether_the_data_was_there_whether_or_not_the_fence_was(bool scripts, bool dataThere, bool fenceThere)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        var fence = kit.Kit.Names.ForwardFence(kit.N("k"));
        var keys = new FencedKeys(fence, kit.N("k"), kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N("k")));
        if (dataThere)
        {
            await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1" });
        }

        if (fenceThere)
        {
            await kit.Db.StringSetAsync(fence, "older-token", TimeSpan.FromMinutes(1));
        }

        long result = 0;
        // The transaction's own conditions use EXISTS, so only the script is held to doing without it.
        await UsingRestrictedUserAsync(kit, scripts ? ["-exists", "-type"] : ["-type"], async () => result = await kit.Kit.Plane.Data!.Scripts.StandardDeleteAsync(keys, kit.Kit.Id, "nonce", 60_000), scripts);

        // The count says that a key went, not which: one removed reads as 1, and never as a negative result, which a caller reads as a changed identity.
        result.Should().Be(dataThere || fenceThere ? 1 : 0);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    // A failed command reports WRONGTYPE as a table or as a plain string, and a server that wraps its errors (Kvrocks: "Invalid argument: WRONGTYPE ...") puts a prefix before it: the type error is found anywhere in the text and any other error is not taken for it.
    [Theory]
    [InlineData("WRONGTYPE Operation against a key holding the wrong kind of value", "string", "WRONGTYPE Operation against a key holding the wrong kind of value")]
    [InlineData("WRONGTYPE Operation against a key holding the wrong kind of value", "table", "WRONGTYPE Operation against a key holding the wrong kind of value")]
    [InlineData("Invalid argument: WRONGTYPE Operation against a key holding the wrong kind of value", "string", "WRONGTYPE Operation against a key holding the wrong kind of value")]
    [InlineData("Invalid argument: WRONGTYPE Operation against a key holding the wrong kind of value", "table", "WRONGTYPE Operation against a key holding the wrong kind of value")]
    [InlineData("OOM command not allowed when used memory > 'maxmemory'.", "string", "")]
    [InlineData("OOM command not allowed when used memory > 'maxmemory'.", "table", "")]
    public async Task A_type_error_is_found_in_the_error_text_of_a_failed_command_in_either_form(string message, string form, string expected)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        var script = MoveScripts.WrongTypeLua + "local failure = ARGV[1]\nif ARGV[2] == 'table' then failure = { err = ARGV[1] } end\nreturn wrong_type(failure) or ''";

        var found = await kit.Db.ScriptEvaluateAsync(script, null, [message, form]);

        ((string?)found).Should().Be(expected);
    }

    // A first attempt does not read the fence, so a user who may not read it (GET) still deletes, with scripts and in the transaction; only a retry, which has to judge the fence, reads it.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_first_delete_of_the_standard_copy_needs_no_read_of_the_fence(bool scripts)
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        var fence = kit.Kit.Names.ForwardFence(kit.N("k"));
        var keys = new FencedKeys(fence, kit.N("k"), kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N("k")));
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["T"] = "1" });
        await kit.Db.StringSetAsync(fence, "older-token", TimeSpan.FromMinutes(1));

        long result = 0;
        await UsingRestrictedUserAsync(kit, ["-get"], async () => result = await kit.Kit.Plane.Data!.Scripts.StandardDeleteAsync(keys, kit.Kit.Id, "nonce", 60_000), scripts);

        result.Should().Be(1);
        (await kit.Kit.ExistsAsync(kit.N("k"))).Should().BeFalse();
    }

    // The kind of the key is learned from the error of the first hash command, so a user who may change the hash but not ask for its type still deletes the fields, and the fence is replaced.
    [Fact]
    public async Task A_field_delete_by_a_user_who_may_not_ask_for_the_type_deletes_the_fields_and_replaces_the_fence()
    {
        await using var kit = await KeyMoveHashKit.CreateAsync(fixture);
        await kit.Kit.PrepareAsync("k");
        await kit.Kit.SetStateAsync("S5", swept: true);
        await kit.SetAsync(kit.N("k"), new Dictionary<string, string> { ["a"] = "1", ["b"] = "1" });
        var fence = kit.Kit.Names.ForwardFence(kit.N("k"));
        await kit.Db.StringSetAsync(fence, "older-token", TimeSpan.FromMinutes(1));
        var control = kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N("k"));

        await UsingRestrictedUserAsync(kit, "-type", async () =>
            (await kit.Kit.Plane.Data!.Scripts.HashDeleteFieldsAsync(kit.N("k"), control, kit.Kit.Id, ["a"], fence: new FenceBump(fence, "nonce", 60_000))).Should().Be(1));

        (await kit.FieldsAsync(kit.N("k"))).Should().BeEquivalentTo(new Dictionary<string, string> { ["b"] = "1" });
        (await kit.Kit.FenceAsync("k")).Should().Be("nonce");
    }

    private static string GlobEscaped(string key) => key.Replace("\\", "\\\\", StringComparison.Ordinal).Replace("[", "\\[", StringComparison.Ordinal).Replace("]", "\\]", StringComparison.Ordinal).Replace("*", "\\*", StringComparison.Ordinal).Replace("?", "\\?", StringComparison.Ordinal);
    // Runs the body with the data plane on a connection of a user who may run everything but the command named by the rule.
    private async Task UsingRestrictedUserAsync(KeyMoveHashKit kit, string rule, Func<Task> body, bool scripts = true) => await UsingRestrictedUserAsync(kit, [rule], body, scripts);

    private async Task UsingRestrictedUserAsync(KeyMoveHashKit kit, string[] rules, Func<Task> body, bool scripts = true)
    {
        var user = $"restricted{Guid.NewGuid():N}"[..20];
        await kit.Db.ExecuteAsync("ACL", ["SETUSER", user, "on", ">pw", "~*", "&*", "+@all", .. rules]);
        try
        {
            var options = ConfigurationOptions.Parse(fixture.ConnectionString);
            options.User = user;
            options.Password = "pw";
            await using var restricted = await ConnectionMultiplexer.ConnectAsync(options);
            var db = restricted.GetDatabase();
            var data = kit.Kit.Plane.Held!;
            kit.Kit.Plane.Data = data with { Db = db, Scripts = new MoveScripts(db, scripts, new Version(7, 0)) };
            await body();
        }
        finally
        {
            await kit.Db.ExecuteAsync("ACL", "DELUSER", user);
        }
    }
}