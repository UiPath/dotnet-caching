using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public partial class MoveScriptsIntegrationTests
{
    private const string Old = DrainSides.Old;
    private const string New = DrainSides.New;
    private const long Minute = 60_000;

    [Theory]
    [InlineData(0, "fwd", "S1", Old)]
    [InlineData(0, "rev", "S3", Old)]
    [InlineData(1, "fwd", "S3", New)]
    [InlineData(1, "fwd", "S5", New)]
    [InlineData(1, "rev", "S1", New)]
    [InlineData(1, "rev", "S3", Old)]
    [InlineData(1, "rev", "S4", Old)]
    public async Task Adds_go_only_to_the_target_side_of_the_control_record(long nPop, string direction, string state, string target)
    {
        await using var env = await DrainEnvironmentAsync(nPop, direction, state);
        var other = target == Old ? New : Old;
        var set = env.Make("set");

        DrainSides.Target(nPop, direction, state).Should().Be(target);
        (await env.Scripts.SetAddAsync(set, env.Ctl, MoveTestEnvironment.Id, other, "x", MoveScripts.KeepExpiry, true)).Should().Be(MoveScripts.DrainSideMismatch);
        (await env.Db.KeyExistsAsync(set)).Should().BeFalse("the other side is add-closed");
        (await env.Scripts.SetAddAsync(set, env.Ctl, MoveTestEnvironment.Id, target, "x", MoveScripts.KeepExpiry, true)).Should().Be(1);
        (await env.Scripts.SetPresentAsync(set, env.Ctl, MoveTestEnvironment.Id, target, "x", MoveScripts.KeepExpiry)).Code.Should().Be(MoveScripts.DrainSideMismatch);
        (await env.Scripts.StreamAddAsync(env.Make("stream"), env.Ctl, MoveTestEnvironment.Id, other, null, false, [new("f", "v")])).Code.Should().Be(MoveScripts.DrainSideMismatch);
    }

    [Theory]
    [InlineData("present")]
    [InlineData("add")]
    [InlineData("expire")]
    [InlineData("remove")]
    [InlineData("discard")]
    [InlineData("publish")]
    [InlineData("retire")]
    public async Task Every_drain_script_checks_the_identity_before_durability_and_both_before_anything_else(string script)
    {
        await using var env = await DrainEnvironmentAsync(durable: "0");
        var key = env.Make(script);

        (await RunAsync(env, script, key, "another-id")).Should().Be(MoveScripts.IdentityMismatch, "the identity comes first, also for an absent key");
        (await RunAsync(env, script, key, MoveTestEnvironment.Id)).Should().Be(MoveScripts.DrainNotDurable);
        (await env.Db.KeyExistsAsync(key)).Should().BeFalse();
    }

    [Fact]
    public async Task Spresent_tests_and_refreshes_the_other_side_in_one_step()
    {
        await using var env = await DrainEnvironmentAsync();
        var set = env.Make("set");

        (await env.Scripts.SetPresentAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, "x", Minute)).Should().Be(new DrainPresence(2, -2), "there is no set");
        (await env.Db.KeyExistsAsync(set)).Should().BeFalse();
        await env.Db.SetAddAsync(set, "y");
        await env.Db.KeyExpireAsync(set, TimeSpan.FromSeconds(10));

        var absent = await env.Scripts.SetPresentAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, "x", Minute);
        absent.Code.Should().Be(0, "the set exists without x");
        absent.RemainingMs.Should().BeGreaterThan(10_000, "the answer carries the life after the refresh");
        (await PttlAsync(env, set)).Should().BeGreaterThan(10_000, "an earlier deadline is extended");
        (await env.Scripts.SetPresentAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, "x", MoveScripts.KeepExpiry)).RemainingMs.Should().BeGreaterThan(10_000, "a keep leaves the deadline");
        await env.Db.SetAddAsync(set, "x");
        (await env.Scripts.SetPresentAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, "x", 10_000)).Code.Should().Be(1);
        (await PttlAsync(env, set)).Should().BeGreaterThan(10_000, "extend-only never shortens");
        (await env.Scripts.SetPresentAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, "x", MoveScripts.NoExpiry)).Should().Be(new DrainPresence(1, -1));
        (await PttlAsync(env, set)).Should().Be(-1, "a refresh with no expiration wins");
        (await env.Scripts.SetPresentAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, "x", Minute)).Code.Should().Be(1);
        (await PttlAsync(env, set)).Should().Be(-1, "a key with no deadline keeps none");
    }

    [Fact]
    public async Task Saddc_gives_a_new_key_the_add_deadline_and_only_extends_while_the_other_side_may_exist()
    {
        await using var env = await DrainEnvironmentAsync();
        var set = env.Make("set");

        (await env.Scripts.SetAddAsync(set, env.Ctl, MoveTestEnvironment.Id, New, "x", 10_000, true)).Should().Be(1);
        (await PttlAsync(env, set)).Should().BeInRange(1, 10_000, "a new target key takes the add's deadline");
        (await env.Scripts.SetAddAsync(set, env.Ctl, MoveTestEnvironment.Id, New, "x", Minute, true)).Should().Be(0);
        (await PttlAsync(env, set)).Should().BeGreaterThan(10_000);
        (await env.Scripts.SetAddAsync(set, env.Ctl, MoveTestEnvironment.Id, New, "y", 10_000, true)).Should().Be(1);
        (await PttlAsync(env, set)).Should().BeGreaterThan(10_000, "a shorter add does not shorten while the other side may exist");
        (await env.Scripts.SetAddAsync(set, env.Ctl, MoveTestEnvironment.Id, New, "z", 10_000, false)).Should().Be(1);
        (await PttlAsync(env, set)).Should().BeLessThanOrEqualTo(10_000, "with the other side known absent the plain replace rule applies");
        (await env.Scripts.SetAddAsync(set, env.Ctl, MoveTestEnvironment.Id, New, "z", MoveScripts.NoExpiry, true)).Should().Be(0);
        (await PttlAsync(env, set)).Should().Be(-1);
        (await env.Db.SetMembersAsync(set)).Select(m => m.ToString()).Should().BeEquivalentTo("x", "y", "z");
    }

    [Fact]
    public async Task Sexpc_refreshes_an_existing_set_on_either_side_and_never_creates_one()
    {
        await using var env = await DrainEnvironmentAsync();
        var set = env.Make("set");

        (await env.Scripts.SetExpireAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, Minute, true)).Should().Be(0);
        (await env.Db.KeyExistsAsync(set)).Should().BeFalse();
        await env.Db.SetAddAsync(set, "x");
        await env.Db.KeyExpireAsync(set, TimeSpan.FromMinutes(2));

        (await env.Scripts.SetExpireAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, Minute, true)).Should().Be(1);
        (await PttlAsync(env, set)).Should().BeGreaterThan(Minute, "max never shortens");
        (await env.Scripts.SetExpireAsync(set, env.Ctl, MoveTestEnvironment.Id, New, Minute, false)).Should().Be(1);
        (await PttlAsync(env, set)).Should().BeLessThanOrEqualTo(Minute, "set replaces once the other side is known absent");
        (await env.Scripts.SetExpireAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, MoveScripts.KeepExpiry, false)).Should().Be(1);
        (await PttlAsync(env, set)).Should().BeGreaterThan(0, "keep leaves the deadline");
        (await env.Scripts.SetExpireAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, MoveScripts.NoExpiry, true)).Should().Be(1);
        (await PttlAsync(env, set)).Should().Be(-1);
    }

    [Fact]
    public async Task Sremc_removes_on_either_side_and_bounds_the_members_of_one_call()
    {
        await using var env = await DrainEnvironmentAsync();
        var set = env.Make("set");
        await env.Db.SetAddAsync(set, ["a", "b", "c"]);

        (await env.Scripts.SetRemoveAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, ["a", "b", "missing"])).Should().Be(2);
        (await env.Scripts.SetRemoveAsync(set, env.Ctl, MoveTestEnvironment.Id, New, ["c"])).Should().Be(1);
        (await env.Db.KeyExistsAsync(set)).Should().BeFalse("a set vanishes at zero members");
        await FluentActions.Awaiting(() => env.Scripts.SetRemoveAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, [])).Should().ThrowAsync<ArgumentOutOfRangeException>();
        RedisValue[] tooMany = [.. Enumerable.Range(0, MoveScripts.MaxDrainMembers + 1).Select(i => (RedisValue)i)];
        await FluentActions.Awaiting(() => env.Scripts.SetRemoveAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, tooMany)).Should().ThrowAsync<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task Sdeld_deletes_the_other_side_only_while_it_holds_the_approved_count()
    {
        await using var env = await DrainEnvironmentAsync();
        var set = env.Make("set");

        (await env.Scripts.SetDiscardAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, 2)).Should().Be(0, "there is no set");
        await env.Db.SetAddAsync(set, ["a", "b", "c"]);
        (await env.Scripts.SetDiscardAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, 2)).Should().Be(MoveScripts.DrainCountChanged);
        (await env.Db.SetLengthAsync(set)).Should().Be(3);
        (await env.Scripts.SetDiscardAsync(set, env.Ctl, MoveTestEnvironment.Id, New, 3)).Should().Be(MoveScripts.DrainSideMismatch, "the target is never discarded");
        (await env.Scripts.SetDiscardAsync(set, env.Ctl, MoveTestEnvironment.Id, Old, 3)).Should().Be(1);
        (await env.Db.KeyExistsAsync(set)).Should().BeFalse();
    }

    [Theory]
    [InlineData("present", 4, "not-a-number")]
    [InlineData("present", 4, "1.5")]
    [InlineData("present", 4, "inf")]
    [InlineData("present", 4, "-2")]
    [InlineData("present", 4, "100000000000000")]
    [InlineData("present", 4, "1e20")]
    [InlineData("add", 4, "not-a-number")]
    [InlineData("add", 4, "1.5")]
    [InlineData("add", 4, "inf")]
    [InlineData("add", 4, "-2")]
    [InlineData("add", 4, "100000000000000")]
    [InlineData("add", 4, "1e20")]
    [InlineData("expire", 3, "not-a-number")]
    [InlineData("expire", 3, "1.5")]
    [InlineData("expire", 3, "inf")]
    [InlineData("expire", 3, "-2")]
    [InlineData("expire", 3, "100000000000000")]
    [InlineData("expire", 3, "1e20")]
    [InlineData("discard", 3, "not-a-number")]
    [InlineData("discard", 3, "1.5")]
    [InlineData("discard", 3, "inf")]
    [InlineData("discard", 3, "-2")]
    [InlineData("discard", 3, "100000000000000")]
    [InlineData("discard", 3, "1e20")]
    public async Task A_drain_script_refuses_a_number_that_is_not_a_whole_bound_and_writes_nothing(string script, int argument, string value)
    {
        await using var env = await DrainEnvironmentAsync();
        var set = env.Make("set");
        await env.Db.SetAddAsync(set, "a");
        var source = script switch
        {
            "present" => MoveScripts.SetPresentScript,
            "add" => MoveScripts.SetAddScript,
            "expire" => MoveScripts.SetExpireScript,
            _ => MoveScripts.SetDiscardScript,
        };
        var side = script == "add" ? New : Old;
        var arguments = new List<RedisValue> { MoveTestEnvironment.Id, side, "x", "x", "max" };
        arguments[argument - 1] = value;

        ((long)await env.Db.ScriptEvaluateAsync(source, [set, env.Ctl], [.. arguments])).Should().Be(MoveScripts.DrainBadArgument);
        (await env.Db.SetMembersAsync(set)).Should().Equal((RedisValue)"a");
        (await PttlAsync(env, set)).Should().Be(-1);
    }

    [Fact]
    public async Task Xaddc_publishes_on_the_target_with_an_exact_or_approximate_bound()
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");

        for (var i = 0; i < 5; i++)
        {
            var published = await env.Scripts.StreamAddAsync(stream, env.Ctl, MoveTestEnvironment.Id, New, 3, false, [new("n", i)]);
            published.Code.Should().Be(1);
            published.EntryId.IsNullOrEmpty.Should().BeFalse();
        }

        (await env.Db.StreamLengthAsync(stream)).Should().Be(3, "an exact bound trims at each publish");
        var approximate = env.Make("stream");
        for (var i = 0; i < 5; i++)
        {
            (await env.Scripts.StreamAddAsync(approximate, env.Ctl, MoveTestEnvironment.Id, New, 3, true, [new("n", i)])).Code.Should().Be(1);
        }

        (await env.Db.StreamLengthAsync(approximate)).Should().Be(5, "an approximate bound trims only whole nodes, so a short stream keeps every entry");
        for (var i = 5; i < 300; i++)
        {
            await env.Scripts.StreamAddAsync(approximate, env.Ctl, MoveTestEnvironment.Id, New, 3, true, [new("n", i)]);
        }

        (await env.Db.StreamLengthAsync(approximate)).Should().BeInRange(3, 299, "a stream longer than a whole node is trimmed");
        (await env.Scripts.StreamAddAsync(stream, env.Ctl, MoveTestEnvironment.Id, New, null, false, [new("n", 6), new("m", 7)])).Code.Should().Be(1);
        (await env.Db.StreamRangeAsync(stream, "-", "+", 1, Order.Descending))[0].Values.Select(v => v.Name.ToString()).Should().Equal("n", "m");
        (await env.Scripts.StreamAddAsync(stream, env.Ctl, MoveTestEnvironment.Id, Old, null, false, [new("n", 8)])).Should().Be(new DrainPublish(MoveScripts.DrainSideMismatch, RedisValue.Null));
    }

    [Fact]
    public async Task Streamretire_returns_two_for_an_absent_stream_and_refuses_the_target()
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");

        (await Retire(env, stream)).Should().Be(MoveScripts.StreamAbsent);
        (await env.Scripts.StreamRetireAsync(stream, env.Ctl, "another-id", Old, null, [])).Should().Be(MoveScripts.IdentityMismatch, "the identity is checked before the absence");
        await env.Db.StreamAddAsync(stream, "f", "v");
        (await env.Scripts.StreamRetireAsync(stream, env.Ctl, MoveTestEnvironment.Id, New, null, [])).Should().Be(MoveScripts.DrainSideMismatch);
        (await env.Db.KeyExistsAsync(stream)).Should().BeTrue();
    }

    [Theory]
    [InlineData("no_group")]
    [InlineData("pending")]
    [InlineData("unread")]
    [InlineData("pending_after_trim")]
    public async Task Streamretire_refuses_a_stream_that_is_not_drained(string residue)
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");
        var first = await env.Db.StreamAddAsync(stream, "f", "1");
        await env.Db.StreamAddAsync(stream, "f", "2");
        if (residue != "no_group")
        {
            await env.Db.StreamCreateConsumerGroupAsync(stream, "g", "0-0");
            var read = await env.Db.StreamReadGroupAsync(stream, "g", "c", ">", count: residue == "unread" ? 1 : 2);
            if (residue == "unread")
            {
                await env.Db.StreamAcknowledgeAsync(stream, "g", read[0].Id);
            }

            if (residue == "pending_after_trim")
            {
                await env.Db.StreamDeleteAsync(stream, [first, read[1].Id]);
                (await env.Db.StreamLengthAsync(stream)).Should().Be(0, "a payload trimmed away leaves its pending entry");
            }
        }

        (await Retire(env, stream)).Should().Be(MoveScripts.StreamNotDrained);
        (await env.Db.KeyExistsAsync(stream)).Should().BeTrue();
    }

    [Theory]
    [InlineData("acked")]
    [InlineData("tail_deleted_unread")]
    [InlineData("abandoned")]
    [InlineData("empty")]
    public async Task Streamretire_deletes_a_drained_stream(string shape)
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");
        await env.Db.StreamAddAsync(stream, "f", "1");
        var tail = await env.Db.StreamAddAsync(stream, "f", "2");
        await env.Db.StreamCreateConsumerGroupAsync(stream, "g", "0-0");
        var read = await env.Db.StreamReadGroupAsync(stream, "g", "c", ">", count: shape == "tail_deleted_unread" ? 1 : 2);
        await env.Db.StreamAcknowledgeAsync(stream, "g", [.. read.Select(entry => entry.Id)]);
        (string, string)[] abandoned = [];
        switch (shape)
        {
            case "tail_deleted_unread":
                await env.Db.StreamDeleteAsync(stream, [tail]);
                break;
            case "abandoned":
                await env.Db.StreamCreateConsumerGroupAsync(stream, "idle", "0-0");
                abandoned = [("idle", "0-0")];
                break;
            case "empty":
                await env.Db.StreamTrimAsync(stream, 0);
                break;
        }

        (await env.Scripts.StreamRetireAsync(stream, env.Ctl, MoveTestEnvironment.Id, Old, null, abandoned)).Should().Be(1);
        (await env.Db.KeyExistsAsync(stream)).Should().BeFalse();
    }

    [Fact]
    public async Task Streamgroupsdestroy_destroys_only_the_named_groups_under_the_identity_and_never_on_the_target()
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");
        await env.Db.StreamAddAsync(stream, "f", "1");
        await env.Db.StreamCreateConsumerGroupAsync(stream, "keep", "0-0");
        await env.Db.StreamCreateConsumerGroupAsync(stream, "gone", "0-0");

        async Task<long> DestroyAsync(RedisKey key, string id, string side, params string[] names) =>
            (await env.Scripts.StreamGroupsDestroyAsync(key, env.Ctl, id, side, [.. names.Select(name => new StreamGroupEvidence(name))])).Code;

        (await DestroyAsync(stream, "another-id", Old, "gone")).Should().Be(MoveScripts.IdentityMismatch);
        (await DestroyAsync(stream, MoveTestEnvironment.Id, New, "gone")).Should().Be(MoveScripts.DrainSideMismatch);
        (await DestroyAsync(stream, MoveTestEnvironment.Id, Old, "gone", "never")).Should().Be(1);
        (await env.Db.StreamGroupInfoAsync(stream)).Select(g => g.Name).Should().Equal("keep");
        (await DestroyAsync(env.Make("absent"), MoveTestEnvironment.Id, Old, "gone")).Should().Be(0);
    }

    [Fact]
    public async Task Streamgroupsdestroy_leaves_a_group_that_holds_nothing()
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");
        await env.Db.StreamAddAsync(stream, "f", "1");
        await env.Db.StreamCreateConsumerGroupAsync(stream, "done", "0-0");
        var read = await env.Db.StreamReadGroupAsync(stream, "done", "c", ">");
        await env.Db.StreamAcknowledgeAsync(stream, "done", read[0].Id);
        var at = (await env.Db.StreamGroupInfoAsync(stream))[0].LastDeliveredId!;

        foreach (var evidence in new[] { new StreamGroupEvidence("done"), new StreamGroupEvidence("done", at) })
        {
            (await env.Scripts.StreamGroupsDestroyAsync(stream, env.Ctl, MoveTestEnvironment.Id, Old, [evidence])).Code.Should().Be(0);
        }

        (await env.Db.StreamGroupInfoAsync(stream)).Should().ContainSingle();
    }

    [Fact]
    public async Task Streamgroupsdestroy_leaves_a_group_that_no_longer_matches_what_it_was_judged_on()
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");
        await env.Db.StreamAddAsync(stream, "f", "1");
        foreach (var name in new[] { "moved", "read", "silent", "idle" })
        {
            await env.Db.StreamCreateConsumerGroupAsync(stream, name, "0-0");
        }

        await env.Db.StreamReadGroupAsync(stream, "moved", "c", ">");
        await env.Db.StreamReadGroupAsync(stream, "read", "c", ">");
        await env.Db.StreamReadGroupAsync(stream, "idle", "c", ">");
        var positions = (await env.Db.StreamGroupInfoAsync(stream)).ToDictionary(g => g.Name, g => g.LastDeliveredId!);

        var (destroyed, kept) = await env.Scripts.StreamGroupsDestroyAsync(
            stream,
            env.Ctl,
            MoveTestEnvironment.Id,
            Old,
        [
            new StreamGroupEvidence("moved", "0-0"),
            new StreamGroupEvidence("read", positions["read"], TimeSpan.FromHours(1)),
            new StreamGroupEvidence("silent", "0-0", TimeSpan.FromMilliseconds(-1)),
            new StreamGroupEvidence("idle", positions["idle"], TimeSpan.FromMilliseconds(-1)),
        ]);

        destroyed.Should().Be(1);
        kept.Should().Equal("moved", "read", "silent");
        (await env.Db.StreamGroupInfoAsync(stream)).Select(g => g.Name).Order().Should().Equal("moved", "read", "silent");
    }

    [Fact]
    public async Task Streamretire_counts_an_abandoned_group_that_moved_since_its_position_was_checked()
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");
        await env.Db.StreamAddAsync(stream, "f", "1");
        await env.Db.StreamCreateConsumerGroupAsync(stream, "live", "0-0");
        var live = await env.Db.StreamReadGroupAsync(stream, "live", "c", ">");
        await env.Db.StreamAcknowledgeAsync(stream, "live", live[0].Id);
        await env.Db.StreamCreateConsumerGroupAsync(stream, "dead", "0-0");
        await env.Db.StreamReadGroupAsync(stream, "dead", "c", ">");
        var moved = (await env.Db.StreamGroupInfoAsync(stream)).Single(g => g.Name == "dead").LastDeliveredId!;
        static RedisValue[] AbandonedAt(string position) => [MoveTestEnvironment.Id, Old, "-", "-", "-", string.Empty, "dead", position];

        ((long)await env.Db.ScriptEvaluateAsync(MoveScripts.StreamRetireScript, [stream, env.Ctl], AbandonedAt("0-0"))).Should().Be(MoveScripts.StreamNotDrained, "the group is no longer where it was checked");
        (await env.Db.KeyExistsAsync(stream)).Should().BeTrue();
        ((long)await env.Db.ScriptEvaluateAsync(MoveScripts.StreamRetireScript, [stream, env.Ctl], AbandonedAt(moved))).Should().Be(1);
    }

    [Fact]
    public async Task Streamretire_deletes_only_once_every_live_group_is_drained()
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");
        await env.Db.StreamAddAsync(stream, "f", "1");
        await env.Db.StreamAddAsync(stream, "f", "2");
        await env.Db.StreamCreateConsumerGroupAsync(stream, "a", "0-0");
        await env.Db.StreamCreateConsumerGroupAsync(stream, "b", "0-0");
        var readA = await env.Db.StreamReadGroupAsync(stream, "a", "c", ">", count: 2);
        await env.Db.StreamAcknowledgeAsync(stream, "a", [.. readA.Select(entry => entry.Id)]);
        var readB = await env.Db.StreamReadGroupAsync(stream, "b", "c", ">", count: 1);

        (await Retire(env, stream)).Should().Be(MoveScripts.StreamNotDrained, "the second group has not read the tail");
        await env.Db.StreamAcknowledgeAsync(stream, "b", readB[0].Id);
        (await Retire(env, stream)).Should().Be(MoveScripts.StreamNotDrained, "the second group still has not read the tail");
        var tailB = await env.Db.StreamReadGroupAsync(stream, "b", "c", ">", count: 1);
        (await Retire(env, stream)).Should().Be(MoveScripts.StreamNotDrained, "the second group has a pending entry");
        (await env.Db.KeyExistsAsync(stream)).Should().BeTrue();

        await env.Db.StreamAcknowledgeAsync(stream, "b", tailB[0].Id);
        (await Retire(env, stream)).Should().Be(1);
        (await env.Db.KeyExistsAsync(stream)).Should().BeFalse();
    }

    [Fact]
    public async Task Streamretire_up_to_an_entry_ignores_what_came_after_it()
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");
        var first = await env.Db.StreamAddAsync(stream, "f", "1");
        var upTo = (await env.Db.StreamAddAsync(stream, "f", "2")).ToString();
        await env.Db.StreamAddAsync(stream, "f", "3");
        await env.Db.StreamAddAsync(stream, "f", "4");
        await env.Db.StreamCreateConsumerGroupAsync(stream, "g", "0-0");
        await env.Db.StreamReadGroupAsync(stream, "g", "c", ">", count: 1);
        (await RetireUpToAsync()).Should().Be(MoveScripts.StreamNotDrained, "the group is before the entry");

        await env.Db.StreamReadGroupAsync(stream, "g", "c", ">", count: 2);
        await env.Db.StreamAcknowledgeAsync(stream, "g", first);
        (await RetireUpToAsync()).Should().Be(MoveScripts.StreamNotDrained, "the entry itself is pending");

        await env.Db.StreamAcknowledgeAsync(stream, "g", upTo);
        (await Retire(env, stream)).Should().Be(MoveScripts.StreamNotDrained, "with no entry to pass, the group must reach the newest one and have none pending");
        (await RetireUpToAsync()).Should().Be(1);
        (await env.Db.KeyExistsAsync(stream)).Should().BeFalse();

        Task<long> RetireUpToAsync() => env.Scripts.StreamRetireAsync(stream, env.Ctl, MoveTestEnvironment.Id, Old, null, [], upTo);
    }

    [Fact]
    public async Task Streamretire_up_to_an_entry_that_was_trimmed_unread_needs_the_newest_one_left_before_it()
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");
        await env.Db.StreamAddAsync(stream, "f", "1");
        var second = await env.Db.StreamAddAsync(stream, "f", "2");
        var upTo = (await env.Db.StreamAddAsync(stream, "f", "3")).ToString();
        await env.Db.StreamAddAsync(stream, "f", "4");
        await env.Db.StreamCreateConsumerGroupAsync(stream, "g", "0-0");
        var read = await env.Db.StreamReadGroupAsync(stream, "g", "c", ">", count: 1);
        await env.Db.StreamAcknowledgeAsync(stream, "g", read[0].Id);
        await env.Db.StreamDeleteAsync(stream, [upTo]);

        (await RetireUpToAsync()).Should().Be(MoveScripts.StreamNotDrained, "the second entry is unread");
        await env.Db.StreamDeleteAsync(stream, [second]);
        (await RetireUpToAsync()).Should().Be(1, "nothing up to the entry is left to read");

        Task<long> RetireUpToAsync() => env.Scripts.StreamRetireAsync(stream, env.Ctl, MoveTestEnvironment.Id, Old, null, [], upTo);
    }

    [Fact]
    public async Task Streamretire_up_to_an_entry_counts_every_pending_entry_where_the_server_refuses_to_list_them()
    {
        await using var env = await DrainEnvironmentAsync();
        Assert.SkipUnless(fixture.SupportsAcl, "The server allows no ACL SETUSER.");
        var stream = env.Make("stream");
        var upTo = (await env.Db.StreamAddAsync(stream, "f", "1")).ToString();
        var later = await env.Db.StreamAddAsync(stream, "f", "2");
        await env.Db.StreamAddAsync(stream, "f", "3");
        await env.Db.StreamCreateConsumerGroupAsync(stream, "g", "0-0");
        await env.Db.StreamReadGroupAsync(stream, "g", "c", ">", count: 2);
        await env.Db.StreamAcknowledgeAsync(stream, "g", upTo);
        var user = $"nopending{Guid.NewGuid():N}"[..20];
        await env.Db.ExecuteAsync("ACL", "SETUSER", user, "on", ">pw", "~*", "&*", "+@all", "-xpending");
        try
        {
            await using var restricted = await ConnectionMultiplexer.ConnectAsync($"{fixture.ConnectionString},user={user},password=pw");
            var scripts = new MoveScripts(restricted.GetDatabase(), useScripts: true, env.ServerVersion);
            (await scripts.StreamRetireAsync(stream, env.Ctl, MoveTestEnvironment.Id, Old, null, [], upTo)).Should().Be(MoveScripts.StreamNotDrained, "the pending entry may be one up to there");

            await env.Db.StreamAcknowledgeAsync(stream, "g", later);
            (await scripts.StreamRetireAsync(stream, env.Ctl, MoveTestEnvironment.Id, Old, null, [], upTo)).Should().Be(1);
        }
        finally
        {
            await env.Db.ExecuteAsync("ACL", "DELUSER", user);
        }
    }

    [Theory]
    [InlineData("x")]
    [InlineData("-1")]
    [InlineData("1.5")]
    [InlineData("100000000000000")]
    public async Task Xaddc_refuses_a_bound_that_is_not_a_whole_length_and_writes_nothing(string maxLength)
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");

        ((long)await env.Db.ScriptEvaluateAsync(MoveScripts.StreamAddScript, [stream, env.Ctl], [MoveTestEnvironment.Id, New, maxLength, "0", "f", "v"])).Should().Be(MoveScripts.DrainBadArgument);
        (await env.Db.KeyExistsAsync(stream)).Should().BeFalse();
        await FluentActions.Awaiting(() => env.Scripts.StreamAddAsync(stream, env.Ctl, MoveTestEnvironment.Id, New, -1, false, [new("f", "v")])).Should().ThrowAsync<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task Saddc_takes_the_largest_whole_deadline()
    {
        await using var env = await DrainEnvironmentAsync();
        var set = env.Make("set");

        (await env.Scripts.SetAddAsync(set, env.Ctl, MoveTestEnvironment.Id, New, "a", 99_999_999_999_999, false)).Should().Be(1);
        (await PttlAsync(env, set)).Should().BePositive();
    }

    [Fact]
    public async Task Streamretire_with_an_approved_discard_deletes_only_while_both_counts_match()
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");
        await env.Db.StreamAddAsync(stream, "f", "1");
        var last = (await env.Db.StreamAddAsync(stream, "f", "2")).ToString();
        await env.Db.StreamCreateConsumerGroupAsync(stream, "g", "0-0");
        await env.Db.StreamReadGroupAsync(stream, "g", "c", ">", count: 1);
        await env.Db.StreamCreateConsumerGroupAsync(stream, "idle", "0-0");
        await env.Db.StreamReadGroupAsync(stream, "idle", "c", ">", count: 2);
        var idle = (await env.Db.StreamGroupInfoAsync(stream)).Single(g => g.Name == "idle").LastDeliveredId!;

        (await env.Scripts.StreamRetireAsync(stream, env.Ctl, MoveTestEnvironment.Id, Old, (2, 1, last), [])).Should().Be(MoveScripts.DrainCountChanged, "the total counts every group that is not abandoned");
        (await env.Scripts.StreamRetireAsync(stream, env.Ctl, MoveTestEnvironment.Id, Old, (3, 1, last), [("idle", idle)])).Should().Be(MoveScripts.DrainCountChanged, "the entry count changed");
        (await env.Scripts.StreamRetireAsync(stream, env.Ctl, MoveTestEnvironment.Id, Old, (2, 1, "1-1"), [("idle", idle)])).Should().Be(MoveScripts.DrainCountChanged, "the approval inspected a stream with another last entry");
        ((long)await env.Db.ScriptEvaluateAsync(MoveScripts.StreamRetireScript, [stream, env.Ctl], [MoveTestEnvironment.Id, Old, "x", "1"])).Should().Be(MoveScripts.DrainBadArgument);
        (await env.Db.KeyExistsAsync(stream)).Should().BeTrue();

        (await env.Scripts.StreamRetireAsync(stream, env.Ctl, MoveTestEnvironment.Id, Old, (2, 1, last), [("idle", idle)])).Should().Be(1);
        (await env.Db.KeyExistsAsync(stream)).Should().BeFalse();
    }

    [Fact]
    public async Task Sdrainset_marks_one_side_of_one_stream_under_the_state_identity_move_and_direction()
    {
        await using var env = await DrainEnvironmentAsync();
        var state = env.Make("state");
        await env.Db.HashSetAsync(state, [new("id", MoveTestEnvironment.Id), new("dur", "1"), new("moveId", "m1"), new("dir", "fwd"), new("nPop", "1")]);
        var field = MoveScripts.DrainMarkField("orders", Old);

        (await Mark(env, state)).Should().Be(1);
        (await env.Db.HashGetAsync(state, field)).Should().Be((RedisValue)"m1:fwd:old:7");
        (await Mark(env, state)).Should().Be(2, "a repeat leaves the mark as it is");
        (await Mark(env, state, id: "another-id")).Should().Be(MoveScripts.IdentityMismatch);
        (await Mark(env, state, moveId: "m0")).Should().Be(MoveScripts.DrainSideMismatch, "a mark of an earlier move is refused");
        (await Mark(env, state, direction: "rev")).Should().Be(MoveScripts.DrainSideMismatch, "a paused leader's mark after a reverse is refused");
        ((long)await env.Db.ScriptEvaluateAsync(MoveScripts.DrainMarkScript, [state], [MoveTestEnvironment.Id, "m1", "fwd", "sd:orders:new", Old, 1, "0"])).Should().Be(MoveScripts.DrainBadArgument, "the field names another side");
        ((long)await env.Db.ScriptEvaluateAsync(MoveScripts.DrainMarkScript, [state], [MoveTestEnvironment.Id, "m1", "fwd", "orders:old", Old, 1, "0"])).Should().Be(MoveScripts.DrainBadArgument);

        await env.Db.HashSetAsync(state, "nPop", "0");
        (await Mark(env, state, stream: "audit")).Should().Be(MoveScripts.DrainBadArgument, "only a cleanup retire marks before nPop 1");
        (await Mark(env, state, stream: "audit", cleanup: true)).Should().Be(1);
        await env.Db.HashSetAsync(state, "dur", "0");
        (await Mark(env, state)).Should().Be(MoveScripts.IdentityMismatch, "a state that is not durable is refused like a changed identity");
    }

    [Fact]
    public async Task Every_drain_call_needs_scripts_and_never_falls_back_to_a_transaction()
    {
        await using var env = await NewEnvironmentAsync(useScripts: false, openControl: false);
        var set = env.Make("set");

        await FluentActions.Awaiting(() => env.Scripts.SetAddAsync(set, env.Ctl, MoveTestEnvironment.Id, New, "x", MoveScripts.KeepExpiry, true))
            .Should().ThrowAsync<DrainScriptsRequiredException>().WithMessage(DrainScriptsRequiredException.Reason);
        await FluentActions.Awaiting(() => env.Scripts.StreamRetireAsync(env.Make("stream"), env.Ctl, MoveTestEnvironment.Id, Old, null, []))
            .Should().ThrowAsync<DrainScriptsRequiredException>();
        (await env.Db.KeyExistsAsync(set)).Should().BeFalse();
    }

    [Theory]
    [InlineData("every_group_abandoned")]
    [InlineData("no_group")]
    public async Task Streamretire_keeps_entries_with_no_live_group_until_a_discard_with_both_counts(string shape)
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");
        await env.Db.StreamAddAsync(stream, "f", "1");
        var last = (await env.Db.StreamAddAsync(stream, "f", "2")).ToString();
        (string, string)[] abandoned = [];
        if (shape == "every_group_abandoned")
        {
            await env.Db.StreamCreateConsumerGroupAsync(stream, "idle", "0-0");
            abandoned = [("idle", "0-0")];
        }

        (await env.Scripts.StreamRetireAsync(stream, env.Ctl, MoveTestEnvironment.Id, Old, null, abandoned)).Should().Be(MoveScripts.StreamNotDrained);
        (await env.Db.KeyExistsAsync(stream)).Should().BeTrue("no live group read the entries");
        (await env.Scripts.StreamRetireAsync(stream, env.Ctl, MoveTestEnvironment.Id, Old, (2, 0, last), abandoned)).Should().Be(1);
        (await env.Db.KeyExistsAsync(stream)).Should().BeFalse();
    }

    [Theory]
    [InlineData("9-0", "10-0")]
    [InlineData("5-9", "5-10")]
    public async Task Streamretire_compares_entry_ids_as_numbers(string delivered, string last)
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("stream");
        await env.Db.StreamAddAsync(stream, "f", "1", delivered);
        await env.Db.StreamAddAsync(stream, "f", "2", last);
        await env.Db.StreamCreateConsumerGroupAsync(stream, "g", "0-0");
        var read = await env.Db.StreamReadGroupAsync(stream, "g", "c", ">", count: 1);
        await env.Db.StreamAcknowledgeAsync(stream, "g", read[0].Id);

        (await Retire(env, stream)).Should().Be(MoveScripts.StreamNotDrained, $"{delivered} is before {last}, though it sorts after it as text");
        var rest = await env.Db.StreamReadGroupAsync(stream, "g", "c", ">", count: 1);
        await env.Db.StreamAcknowledgeAsync(stream, "g", rest[0].Id);
        (await Retire(env, stream)).Should().Be(1);
    }

    [Fact]
    public async Task Streamretire_refuses_bad_approval_arguments_before_it_looks_at_the_stream()
    {
        await using var env = await DrainEnvironmentAsync();
        var stream = env.Make("absent");

        foreach (var (length, pending) in new[] { ("x", "1"), ("1", "x"), ("1.5", "0"), ("2", "-1") })
        {
            ((long)await env.Db.ScriptEvaluateAsync(MoveScripts.StreamRetireScript, [stream, env.Ctl], [MoveTestEnvironment.Id, Old, length, pending]))
                .Should().Be(MoveScripts.DrainBadArgument, "the arguments are checked before the absence of the stream");
        }
    }

    [Fact]
    public async Task A_state_that_is_not_durable_is_refused_before_the_side_and_the_arguments()
    {
        await using var env = await DrainEnvironmentAsync(durable: "0");
        var set = env.Make("set");

        ((long)await env.Db.ScriptEvaluateAsync(MoveScripts.SetAddScript, [set, env.Ctl], [MoveTestEnvironment.Id, Old, "x", "x", "max"])).Should().Be(MoveScripts.DrainNotDurable);
        ((long)await env.Db.ScriptEvaluateAsync(MoveScripts.SetDiscardScript, [set, env.Ctl], [MoveTestEnvironment.Id, New, "x"])).Should().Be(MoveScripts.DrainNotDurable);
    }

    [Fact]
    public async Task Sdrainset_refuses_a_bad_side_and_a_field_longer_than_its_bound()
    {
        await using var env = await DrainEnvironmentAsync();
        var state = env.Make("state");
        await env.Db.HashSetAsync(state, [new(StateFields.Id, MoveTestEnvironment.Id), new(StateFields.Durable, "1"), new(StateFields.MoveId, "m1"), new(StateFields.Direction, "fwd"), new(StateFields.NPop, "1")]);
        var tooLong = MoveScripts.DrainMarkField(new string('s', 600), Old);

        ((long)await env.Db.ScriptEvaluateAsync(MoveScripts.DrainMarkScript, [state], [MoveTestEnvironment.Id, "m1", "fwd", "sd:orders:x", "x", 1, "0"])).Should().Be(MoveScripts.DrainBadArgument);
        ((long)await env.Db.ScriptEvaluateAsync(MoveScripts.DrainMarkScript, [state], [MoveTestEnvironment.Id, "m1", "fwd", tooLong, Old, 1, "0"])).Should().Be(MoveScripts.DrainBadArgument);
        await FluentActions.Awaiting(() => env.Scripts.DrainMarkAsync(state, MoveTestEnvironment.Id, "m1", "fwd", new string('\u00e9', 300), Old, 1, false))
            .Should().ThrowAsync<ArgumentOutOfRangeException>("the bound counts bytes, as the script does");
        (await env.Db.HashLengthAsync(state)).Should().Be(5);
    }

    [Fact]
    public async Task Xaddc_bounds_the_fields_of_one_publish()
    {
        await using var env = await DrainEnvironmentAsync();
        NameValueEntry[] fields = [.. Enumerable.Range(0, MoveScripts.MaxDrainMembers + 1).Select(i => new NameValueEntry($"f{i}", i))];

        await FluentActions.Awaiting(() => env.Scripts.StreamAddAsync(env.Make("stream"), env.Ctl, MoveTestEnvironment.Id, New, null, false, fields)).Should().ThrowAsync<ArgumentOutOfRangeException>();
    }

    private static Task<long> Retire(MoveTestEnvironment env, RedisKey stream) => env.Scripts.StreamRetireAsync(stream, env.Ctl, MoveTestEnvironment.Id, Old, null, []);

    private static Task<long> Mark(
        MoveTestEnvironment env, RedisKey state, string id = MoveTestEnvironment.Id, string moveId = "m1", string direction = "fwd", string stream = "orders", bool cleanup = false) =>
        env.Scripts.DrainMarkAsync(state, id, moveId, direction, stream, Old, 7, cleanup);

    private static async Task<long> RunAsync(MoveTestEnvironment env, string script, RedisKey key, string id) => script switch
    {
        "present" => (await env.Scripts.SetPresentAsync(key, env.Ctl, id, Old, "x", Minute)).Code,
        "add" => await env.Scripts.SetAddAsync(key, env.Ctl, id, New, "x", Minute, true),
        "expire" => await env.Scripts.SetExpireAsync(key, env.Ctl, id, New, Minute, true),
        "remove" => await env.Scripts.SetRemoveAsync(key, env.Ctl, id, Old, ["x"]),
        "discard" => await env.Scripts.SetDiscardAsync(key, env.Ctl, id, Old, 0),
        "publish" => (await env.Scripts.StreamAddAsync(key, env.Ctl, id, New, null, false, [new("f", "v")])).Code,
        _ => await env.Scripts.StreamRetireAsync(key, env.Ctl, id, Old, null, []),
    };

    private static async Task<long> PttlAsync(MoveTestEnvironment env, RedisKey key) => (long)await env.Db.ExecuteAsync("PTTL", key);

    // A forward copying record, so the new side is the target and the old side the other side, unless the case says otherwise.
    private async Task<MoveTestEnvironment> DrainEnvironmentAsync(long nPop = 1, string direction = "fwd", string state = "S3", string durable = "1")
    {
        var env = await NewEnvironmentAsync(useScripts: true, openControl: false);
        await env.Db.HashSetAsync(env.Ctl, [new("id", MoveTestEnvironment.Id), new("dur", durable), new("np", nPop), new("dir", direction), new("st", state)]);
        return env;
    }
}
