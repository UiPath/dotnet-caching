using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// The drain switch of a set cache through its client: the target side of each state, the other-side check of an add, the read order, the absence hint,
// the expiration rules, and the plain and closed paths. Old is L, new is N.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class KeyMoveSetClientTests(RedisFixture fixture)
{
    private const string Key = "queue";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(KeyMoveStates.Preparing, 0, MoverPasses.Forward, false)]
    [InlineData(KeyMoveStates.Switching, 0, MoverPasses.Forward, false)]
    [InlineData(KeyMoveStates.Copying, 1, MoverPasses.Forward, true)]
    [InlineData(KeyMoveStates.Copied, 1, MoverPasses.Forward, true)]
    [InlineData(KeyMoveStates.Done, 1, MoverPasses.Forward, true)]
    [InlineData(KeyMoveStates.Preparing, 1, MoverPasses.Reverse, true)]
    [InlineData(KeyMoveStates.Copying, 1, MoverPasses.Reverse, false)]
    [InlineData(KeyMoveStates.Copied, 1, MoverPasses.Reverse, false)]
    public async Task An_add_goes_to_the_target_side_of_each_state_only(string state, int nPop, string direction, bool toNew)
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(state, nPop, direction);

        (await kit.Client.AddAsync<string>(Key, "x", null, Ct)).Should().BeTrue();

        (await kit.MembersAsync(toNew ? kit.N(Key) : kit.L(Key))).Should().Equal("x");
        (await kit.Db.KeyExistsAsync(toNew ? kit.L(Key) : kit.N(Key))).Should().BeFalse();
        kit.Plain.Calls.Should().BeEmpty();
    }

    [Fact]
    public async Task An_add_of_a_member_the_other_side_holds_returns_false_and_writes_nothing_to_the_target()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), "x");

        (await kit.Client.AddAsync<string>(Key, "x", null, Ct)).Should().BeFalse();
        (await kit.Client.AddAsync<string>(Key, ["x", "y"], null, Ct)).Should().Be(1, "only y is absent from both sides");

        (await kit.MembersAsync(kit.L(Key))).Should().Equal("x");
        (await kit.MembersAsync(kit.N(Key))).Should().Equal("y");
        (await kit.Client.CountAsync<string>(Key, Ct)).Should().Be(2);
    }

    // Negative control: an add that skips the other-side check leaves x on both sides, so a count reads 2 and x pops twice.
    [Fact]
    public async Task A_heartbeat_that_re_adds_a_member_while_a_flusher_pops_keeps_it_on_one_side_and_pops_it_once()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        var flusher = kit.NewNode();
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), "beat");

        for (var beat = 0; beat < 3; beat++)
        {
            (await kit.Client.AddAsync<string>(Key, "beat", null, Ct)).Should().BeFalse("the member is present on the other side");
            (await kit.Client.CountAsync<string>(Key, Ct)).Should().Be(1);
        }

        (await flusher.PopAsync<string>(Key, 10, null, Ct)).Should().Equal("beat");
        (await kit.Client.AddAsync<string>(Key, "beat", null, Ct)).Should().BeTrue("the pop emptied the other side");
        (await kit.Client.CountAsync<string>(Key, Ct)).Should().Be(1);
        (await flusher.PopAsync<string>(Key, 10, null, Ct)).Should().Equal("beat");
        (await flusher.PopAsync<string>(Key, 10, null, Ct)).Should().BeEmpty();
    }

    [Fact]
    public async Task Two_nodes_adding_the_same_absent_member_leave_one_member_on_the_target()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        var other = kit.NewNode();
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), "y");

        var added = await Task.WhenAll(kit.Client.AddAsync<string>(Key, "x", null, Ct).AsTask(), other.AddAsync<string>(Key, "x", null, Ct).AsTask());

        added.Count(a => a).Should().Be(1);
        (await kit.MembersAsync(kit.N(Key))).Should().Equal("x");
        (await kit.Client.CountAsync<string>(Key, Ct)).Should().Be(2);
    }

    [Fact]
    public async Task A_pop_takes_the_other_side_first_and_the_rest_from_the_target()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), ["a", "b"]);
        await kit.Db.SetAddAsync(kit.N(Key), "c");

        (await kit.Client.PopAsync<string>(Key, 2, null, Ct)).Order(StringComparer.Ordinal).Should().Equal("a", "b");
        (await kit.Client.PopAsync<string>(Key, null, Ct)).Should().Be("c");
        (await kit.Client.PopAsync<string>(Key, null, Ct)).Should().BeNull();
        await kit.Db.SetAddAsync(kit.L(Key), "d");
        await kit.Db.SetAddAsync(kit.N(Key), "e");
        (await kit.Client.PopAsync<string>(Key, 5, null, Ct)).Order(StringComparer.Ordinal).Should().Equal(["d", "e"], "a read never skips the other side on a hint");
    }

    [Fact]
    public async Task A_batch_pop_whose_target_fails_or_is_cancelled_after_the_other_side_answers_the_members_it_took()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), ["a", "b"]);
        await kit.Db.SetAddAsync(kit.N(Key), "c");
        kit.Pops.Before = call => _ = call == 2 ? throw new RedisException("down") : 0;

        (await kit.Client.PopAsync<string>(Key, 5, null, Ct)).Order(StringComparer.Ordinal).Should().Equal("a", "b");
        kit.Failures.Should().HaveCount(1);

        await kit.Db.SetAddAsync(kit.L(Key), ["d", "e"]);
        using var cancel = new CancellationTokenSource();
        kit.Pops.Before = call => _ = call == 4 ? Cancelled(cancel) : 0;

        (await kit.Client.PopAsync<string>(Key, 5, null, cancel.Token)).Order(StringComparer.Ordinal).Should().Equal("d", "e");
        (await kit.MembersAsync(kit.N(Key))).Should().Equal("c");
    }

    [Fact]
    public async Task Members_contains_count_and_exists_read_both_sides()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), ["a", "b"]);
        await kit.Db.SetAddAsync(kit.N(Key), "c");

        (await kit.Client.MembersAsync<string>(Key, null, Ct)).Order(StringComparer.Ordinal).Should().Equal("a", "b", "c");
        (await kit.Client.ContainsItemAsync(Key, "a", Ct)).Should().BeTrue();
        (await kit.Client.ContainsItemAsync(Key, "c", Ct)).Should().BeTrue();
        (await kit.Client.ContainsItemAsync(Key, "z", Ct)).Should().BeFalse();
        (await kit.Client.CountAsync<string>(Key, Ct)).Should().Be(3);
        await kit.Db.KeyDeleteAsync(kit.N(Key));
        (await kit.Client.ContainsAsync<string>(Key, Ct)).Should().BeTrue("the other side still exists");
        await kit.Db.KeyDeleteAsync(kit.L(Key));
        (await kit.Client.ContainsAsync<string>("absent", Ct)).Should().BeFalse();
    }

    [Fact]
    public async Task A_remove_of_items_reaches_both_sides_and_a_remove_of_the_key_deletes_both()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), ["a", "b"]);
        await kit.Db.SetAddAsync(kit.N(Key), ["c", "d"]);

        (await kit.Client.RemoveItemAsync(Key, "a", Ct)).Should().BeTrue();
        (await kit.Client.RemoveItemsAsync(Key, ["b", "c", "z"], Ct)).Should().Be(2);
        (await kit.MembersAsync(kit.N(Key))).Should().Equal("d");
        (await kit.Db.KeyExistsAsync(kit.L(Key))).Should().BeFalse();

        await kit.Db.SetAddAsync(kit.L(Key), "e");
        (await kit.Client.RemoveAsync<string>(Key, Ct)).Should().BeTrue();
        (await kit.Db.KeyExistsAsync(kit.L(Key))).Should().BeFalse();
        (await kit.Db.KeyExistsAsync(kit.N(Key))).Should().BeFalse();
        (await kit.Client.RemoveAsync<string>(Key, Ct)).Should().BeTrue("both sides answered, and neither has the set");
    }

    // An add with no expiration while the other side exists gives a new target that side's remaining life, so the move never makes a set that outlives it.
    [Fact]
    public async Task An_add_with_no_expiration_gives_a_new_target_the_other_sides_remaining_life()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture, defaultLife: TimeSpan.MaxValue);
        await kit.UseAsync(Key, "persisted", "gone");
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), "y");
        await kit.Db.KeyExpireAsync(kit.L(Key), TimeSpan.FromMinutes(1));
        await kit.Db.SetAddAsync(kit.L("persisted"), "y");

        (await kit.Client.AddAsync<string>(Key, "x", null, Ct)).Should().BeTrue();
        (await kit.Client.AddAsync<string>("persisted", "x", null, Ct)).Should().BeTrue();
        (await kit.Client.AddAsync<string>("gone", "x", null, Ct)).Should().BeTrue();

        var minute = await kit.ReferenceAsync(TimeSpan.FromMinutes(1));
        (await kit.PttlAsync(kit.N(Key))).Should().BePositive().And.BeLessThanOrEqualTo(minute, "the target takes the other side's deadline");
        (await kit.PttlAsync(kit.L(Key))).Should().BePositive().And.BeLessThanOrEqualTo(minute, "the other side keeps its deadline");
        (await kit.PttlAsync(kit.N("persisted"))).Should().Be(-1, "the other side has no deadline");
        (await kit.PttlAsync(kit.N("gone"))).Should().Be(-1, "there is no other side");
    }

    [Fact]
    public async Task An_add_with_no_expiration_of_a_member_the_other_side_holds_extends_the_target_to_that_sides_life()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture, defaultLife: TimeSpan.MaxValue);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), "x");
        await kit.Db.KeyExpireAsync(kit.L(Key), TimeSpan.FromMinutes(2));
        await kit.Db.SetAddAsync(kit.N(Key), "y");
        await kit.Db.KeyExpireAsync(kit.N(Key), TimeSpan.FromSeconds(10));

        (await kit.Client.AddAsync<string>(Key, "x", null, Ct)).Should().BeFalse();

        var tenSeconds = await kit.ReferenceAsync(TimeSpan.FromSeconds(10));
        (await kit.PttlAsync(kit.N(Key))).Should().BeGreaterThan(tenSeconds, "y lives as long as the set a single key would hold");
    }

    // While the other side may exist, a refresh only extends; a new target takes the add's own deadline.
    [Fact]
    public async Task An_add_with_an_expiration_gives_a_new_target_its_deadline_and_never_shortens_an_existing_one()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), "y");
        await kit.Db.KeyExpireAsync(kit.L(Key), TimeSpan.FromSeconds(30));

        (await kit.Client.AddAsync<string>(Key, ["x"], TimeSpan.FromMinutes(2), null, Ct)).Should().Be(1);
        (await kit.PttlAsync(kit.N(Key))).Should().BeGreaterThan(await kit.ReferenceAsync(TimeSpan.FromSeconds(30)));
        (await kit.Client.AddAsync<string>(Key, ["z"], TimeSpan.FromSeconds(10), null, Ct)).Should().Be(1);
        var halfMinute = await kit.ReferenceAsync(TimeSpan.FromSeconds(30));
        (await kit.PttlAsync(kit.N(Key))).Should().BeGreaterThan(halfMinute, "a shorter add does not shorten the target");
        (await kit.PttlAsync(kit.L(Key))).Should().BeGreaterThan(halfMinute, "the other side's check extends it too");
    }

    // Negative control: a hint taken from a membership answer would send the next add past a member of the other side.
    [Fact]
    public async Task The_absence_hint_comes_only_from_a_missing_other_side_and_not_from_a_membership_answer()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key, "absent");
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), "y");
        var identity = kit.Client.PlanFor(write: true).Identity;

        (await kit.Client.AddAsync<string>(Key, "x", null, Ct)).Should().BeTrue();
        kit.Client.Hints.Has(Key, identity, MoveSide.InPlace).Should().BeFalse("the other side exists without x");
        (await kit.Client.AddAsync<string>("absent", "x", null, Ct)).Should().BeTrue();
        kit.Client.Hints.Has("absent", identity, MoveSide.InPlace).Should().BeTrue();

        await kit.StateAsync(KeyMoveStates.Copied);
        kit.Client.Hints.Has("absent", kit.Client.PlanFor(write: true).Identity, MoveSide.InPlace).Should().BeFalse("a new identity drops the hint");
    }

    // The reverse after a forward that left x on the old side: in returning the target is the new side, and the old side is the other side.
    [Fact]
    public async Task A_forward_remnant_on_the_old_side_is_still_checked_after_a_reverse()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copied);
        await kit.Db.SetAddAsync(kit.L(Key), "x");
        await kit.StateAsync(KeyMoveStates.Preparing, 1, MoverPasses.Reverse);

        (await kit.Client.AddAsync<string>(Key, "x", null, Ct)).Should().BeFalse();
        (await kit.Client.CountAsync<string>(Key, Ct)).Should().Be(1);
        (await kit.Client.PopAsync<string>(Key, 5, null, Ct)).Should().Equal("x");
    }

    [Fact]
    public async Task An_add_planned_under_an_identity_the_gate_left_is_refused_and_writes_nothing()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Kit.MoveGateAsync();

        await FluentActions.Awaiting(() => kit.Client.AddAsync<string>(Key, "x", null, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        (await kit.Db.KeyExistsAsync(kit.N(Key))).Should().BeFalse();
        (await kit.Db.KeyExistsAsync(kit.L(Key))).Should().BeFalse();
    }

    [Fact]
    public async Task A_late_add_under_an_older_record_is_refused_by_the_script_and_retried_under_the_new_one()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        var control = kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N(Key));
        await kit.Db.HashSetAsync(control, StateFields.Id, "an-older-id");

        await FluentActions.Awaiting(() => kit.Client.AddAsync<string>(Key, "x", null, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>("every retry meets the same refusal");
        (await kit.Db.SetMembersAsync(kit.N(Key))).Should().BeEmpty();
    }

    [Fact]
    public async Task Off_and_an_unmanaged_cache_take_the_plain_path()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);

        await kit.Client.AddAsync<string>(Key, "x", null, Ct);
        await kit.Client.PopAsync<string>(Key, null, Ct);
        await kit.Client.CountAsync<string>(Key, Ct);
        await kit.Client.RemoveAsync<string>(Key, Ct);

        kit.Plain.Calls.Should().Equal("AddAsync", "PopAsync", "CountAsync", "RemoveAsync");
        (await kit.Db.KeyExistsAsync(kit.L(Key))).Should().BeFalse();
    }

    [Fact]
    public async Task Writes_that_the_rules_close_fail_unavailable()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        kit.Kit.Plane.Rules = kit.Kit.Plane.Rules with { Writes = WriteRule.FailClosed };

        await FluentActions.Awaiting(() => kit.Client.AddAsync<string>(Key, "x", null, Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        await FluentActions.Awaiting(() => kit.Client.RemoveItemAsync(Key, "x", Ct).AsTask()).Should().ThrowAsync<CacheUnavailableException>();
        (await kit.Client.CountAsync<string>(Key, Ct)).Should().Be(0, "reads still follow the state");
    }

    [Fact]
    public async Task After_the_old_side_is_swept_an_add_is_the_native_one_of_the_receiving_side()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.StateAsync(KeyMoveStates.Done, swept: true);

        (await kit.Client.AddAsync<string>(Key, ["x", "y"], TimeSpan.FromMinutes(1), null, Ct)).Should().Be(2, "no control record is needed");

        (await kit.MembersAsync(kit.N(Key))).Should().Equal("x", "y");
        var cap = await kit.ReferenceAsync(TimeSpan.FromMinutes(1));
        (await kit.PttlAsync(kit.N(Key))).Should().BeLessThanOrEqualTo(cap).And.BeGreaterThan(await kit.ReferenceAsync(TimeSpan.FromSeconds(30)));
    }

    [Fact]
    public async Task Preflight_refuses_a_group_with_set_caches_on_a_server_that_refuses_scripts()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        var version = RedisFixture.GetPrimaryVersion(kit.Kit.Mux);

        foreach (var scripts in new[] { false, true })
        {
            var topology = new MultiplexerTopology(kit.Kit.Mux, string.Empty, useScripts: scripts, version, time: kit.Kit.Clock);
            var result = await new PreflightChecker(topology, new KeyMoveStateOptions(), kit.Kit.Clock).CheckAsync(replicasOnly: false, readMemoryLimit: false, Ct, drainCaches: true);

            result.Failures.Any(f => f.Code == DrainScriptsRequiredException.Reason).Should().Be(!scripts);
        }
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    public async Task A_pop_of_no_members_returns_at_once_and_leaves_the_other_side_checked(long count)
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), "x");

        (await kit.Client.PopAsync<string>(Key, count, null, Ct)).Should().BeEmpty();

        kit.Pops.Calls.Should().Be(0);
        kit.Client.Hints.Has(Key, kit.Client.PlanFor(write: true).Identity, MoveSide.InPlace).Should().BeFalse();
        (await kit.Client.AddAsync<string>(Key, "x", null, Ct)).Should().BeFalse("the other side still holds x");
        (await kit.Db.KeyExistsAsync(kit.N(Key))).Should().BeFalse();
    }

    // A node that has not seen the state move keeps its hint, so a read that trusted it would miss what another node put on that side.
    [Fact]
    public async Task A_hint_never_hides_the_other_side_from_a_read()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        (await kit.Client.PopAsync<string>(Key, null, Ct)).Should().BeNull();
        kit.Client.Hints.Has(Key, kit.Client.PlanFor(write: false).Identity, MoveSide.InPlace).Should().BeTrue();

        await kit.Db.SetAddAsync(kit.L(Key), "x");

        (await kit.Client.CountAsync<string>(Key, Ct)).Should().Be(1);
        (await kit.Client.ContainsItemAsync(Key, "x", Ct)).Should().BeTrue();
        (await kit.Client.ContainsAsync<string>(Key, Ct)).Should().BeTrue();
        (await kit.Client.MembersAsync<string>(Key, null, Ct)).Should().Equal("x");
        (await kit.Client.PopAsync<string>(Key, null, Ct)).Should().Be("x");
    }

    // In done the sweep leaves a set on the old side, so an add keeps checking it until it is gone, and only then takes the native form.
    [Fact]
    public async Task After_the_sweep_a_member_still_on_the_old_side_is_not_added_again_until_the_old_set_is_gone()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Done, swept: true);
        await kit.Db.SetAddAsync(kit.L(Key), "x");

        (await kit.Client.AddAsync<string>(Key, "x", null, Ct)).Should().BeFalse();
        (await kit.Client.AddAsync<string>(Key, "y", null, Ct)).Should().BeTrue();
        (await kit.MembersAsync(kit.N(Key))).Should().Equal("y");
        (await kit.Client.PopAsync<string>(Key, 5, null, Ct)).Order(StringComparer.Ordinal).Should().Equal("x", "y");

        await kit.Db.KeyDeleteAsync([kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N(Key)), kit.Kit.Names.ControlFor(kit.Kit.Group, kit.L(Key))]);
        (await kit.Client.AddAsync<string>(Key, "z", null, Ct)).Should().BeTrue("with the old set gone the add needs no control record");
        (await kit.MembersAsync(kit.N(Key))).Should().Equal("z");
    }

    // Once RemoveGroup deletes the control records a node that saw done keeps its plan, so in done after the sweep no call may need a script.
    [Fact]
    public async Task After_the_sweep_adds_and_removes_need_no_control_record_while_an_old_set_remains()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Done, swept: true);
        await kit.Db.SetAddAsync(kit.L(Key), ["x", "w"]);
        await kit.Db.KeyDeleteAsync([kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N(Key)), kit.Kit.Names.ControlFor(kit.Kit.Group, kit.L(Key))]);

        (await kit.Client.AddAsync<string>(Key, ["x", "y"], null, Ct)).Should().Be(1, "x stays on the old side");
        (await kit.Client.RemoveItemsAsync(Key, ["w", "y"], Ct)).Should().Be(2);

        (await kit.MembersAsync(kit.L(Key))).Should().Equal("x");
        (await kit.Db.KeyExistsAsync(kit.N(Key))).Should().BeFalse();
        kit.Failures.Should().BeEmpty();
    }

    [Fact]
    public async Task After_the_sweep_a_remove_skips_the_old_side_while_it_is_known_absent()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Done, swept: true);
        (await kit.Client.AddAsync<string>(Key, ["x", "y"], null, Ct)).Should().Be(2, "the add finds the old side gone");

        (await kit.Client.RemoveItemsAsync(Key, ["x"], Ct)).Should().Be(1);

        kit.Removals.Calls.Should().Be(1, "only the new side is written");
        (await kit.MembersAsync(kit.N(Key))).Should().Equal("y");
    }

        // A failure part way answers what was already written, as the set cache would have counted it.
    [Fact]
    public async Task A_redis_failure_after_the_first_chunk_answers_the_members_already_added_or_removed()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        var members = Enumerable.Range(0, MoveScripts.MaxDrainMembers + 1).Select(i => "m" + i).ToArray();
        kit.Writes.Before = call => FailAt(call, (2 * MoveScripts.MaxDrainMembers) + 1);

        (await kit.Client.AddAsync<string>(Key, members, null, Ct)).Should().Be(MoveScripts.MaxDrainMembers, "the first chunk was written before the failure");

        await kit.Db.SetAddAsync(kit.L(Key), [.. members.Select(m => (RedisValue)m)]);
        kit.Removals.Before = static call => FailAt(call, 3);
        (await kit.Client.RemoveItemsAsync(Key, members, Ct)).Should().Be(2 * MoveScripts.MaxDrainMembers, "both sides of the first chunk were removed before the failure");
        kit.Failures.Should().HaveCount(2);

        static void FailAt(int call, int failing)
        {
            if (call == failing)
            {
                throw new RedisException("down");
            }
        }
    }

    // Each failure answers as the set cache does: nothing written, nothing found, and one log line.
    [Fact]
    public async Task A_redis_failure_on_the_drain_path_is_logged_and_answers_as_the_set_cache_does()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), "x");

        kit.Writes.Fail = new RedisException("down");
        kit.Removals.Fail = new RedisException("down");
        (await kit.Client.AddAsync<string>(Key, "y", null, Ct)).Should().BeFalse();
        (await kit.Client.RemoveItemAsync(Key, "x", Ct)).Should().BeFalse();
        kit.Writes.Fail = null;
        kit.Removals.Fail = null;
        kit.Reads.GiveUp = true;
        (await kit.Client.CountAsync<string>(Key, Ct)).Should().Be(0, "a broken circuit answers as an empty set");
        kit.Reads.GiveUp = false;
        kit.Pops.Fail = new RedisException("down");
        (await kit.Client.PopAsync<string>(Key, null, Ct)).Should().BeNull();

        kit.Failures.Should().HaveCount(4);
        (await kit.MembersAsync(kit.L(Key))).Should().Equal("x");
        (await kit.Db.KeyExistsAsync(kit.N(Key))).Should().BeFalse();
        kit.Plain.Calls.Should().BeEmpty();
    }

    [Fact]
    public async Task A_remove_planned_again_midway_keeps_the_count_of_what_it_removed()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), ["a", "b"]);
        await kit.Db.SetAddAsync(kit.N(Key), "c");
        var control = kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N(Key));
        kit.Removals.Before = call => RefuseCall(kit, control, call, refused: 2);

        (await kit.Client.RemoveItemsAsync(Key, ["a", "c"], Ct)).Should().Be(2);

        kit.Removals.Calls.Should().Be(4, "the replan repeats only the chunk it stopped in");
        (await kit.MembersAsync(kit.L(Key))).Should().Equal("b");
        (await kit.Db.KeyExistsAsync(kit.N(Key))).Should().BeFalse();
    }

    // Calls 1 to 3 check the other side and 4 to 6 write the target; the target is still empty when the first write starts.
    [Fact]
    public async Task A_batch_add_checks_every_member_before_it_writes_and_a_replan_retries_only_the_members_left()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);
        await kit.Db.SetAddAsync(kit.L(Key), "z");
        var control = kit.Kit.Names.ControlFor(kit.Kit.Group, kit.N(Key));
        var seen = new List<long>();
        kit.Writes.Before = call =>
        {
            seen.Add(kit.Db.SetLength(kit.N(Key)));
            RefuseCall(kit, control, call, refused: 5);
        };

        (await kit.Client.AddAsync<string>(Key, ["x", "y", "w"], null, Ct)).Should().Be(3);

        seen.Take(4).Should().AllBeEquivalentTo(0L, "the target is written only after every member is checked");
        kit.Writes.Calls.Should().Be(8, "the replan checks and writes y alone");
        (await kit.MembersAsync(kit.N(Key))).Should().Equal("w", "x", "y");
    }

    [Fact]
    public async Task An_add_with_a_deadline_gives_a_new_target_the_life_left_until_it()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Copying);

        (await kit.Client.AddAsync<string>(Key, ["x"], kit.Kit.Clock.GetUtcNow().AddMinutes(2), null, Ct)).Should().Be(1);

        var cap = await kit.ReferenceAsync(TimeSpan.FromMinutes(2));
        (await kit.PttlAsync(kit.N(Key))).Should().BeLessThanOrEqualTo(cap).And.BeGreaterThan(await kit.ReferenceAsync(TimeSpan.FromMinutes(1)));
    }

    [Fact]
    public async Task In_done_before_the_sweep_reads_take_both_sides()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        await kit.StateAsync(KeyMoveStates.Done);
        await kit.Db.SetAddAsync(kit.L(Key), "a");
        await kit.Db.SetAddAsync(kit.N(Key), "b");

        (await kit.Client.CountAsync<string>(Key, Ct)).Should().Be(2);
        (await kit.Client.ContainsItemAsync(Key, "a", Ct)).Should().BeTrue();
        (await kit.Client.MembersAsync<string>(Key, null, Ct)).Order(StringComparer.Ordinal).Should().Equal("a", "b");
        (await kit.Client.PopAsync<string>(Key, 5, null, Ct)).Order(StringComparer.Ordinal).Should().Equal("a", "b");
    }

    // Call n runs under an older identity on the target's control record, and the next call under the right one again.
    [Fact]
    public async Task A_set_cache_on_the_new_keys_is_served_plain_once_done_and_refused_before()
    {
        await using var kit = await KeyMoveSetKit.CreateAsync(fixture);
        await kit.UseAsync(Key);
        var client = kit.NewKeysNode();
        await kit.StateAsync(KeyMoveStates.Copying);

        await FluentActions.Awaiting(async () => await client.AddAsync<string>(Key, "x", null, Ct)).Should().ThrowAsync<CacheUnavailableException>("before Close its keys would skip the drain switch");

        await kit.StateAsync(KeyMoveStates.Done);
        await client.AddAsync<string>(Key, "x", null, Ct);
        kit.Plain.Calls.Should().Equal("AddAsync");
        (await kit.Db.KeyExistsAsync(kit.N(Key))).Should().BeFalse("the plain cache serves it");
    }

    private static void RefuseCall(KeyMoveSetKit kit, RedisKey control, int call, int refused)
    {
        if (call == refused)
        {
            kit.Db.HashSet(control, StateFields.Id, "an-older-id");
        }
        else if (call == refused + 1)
        {
            kit.Db.HashSet(control, StateFields.Id, kit.Kit.Id);
        }
    }

    private static int Cancelled(CancellationTokenSource source)
    {
        source.Cancel();
        return 0;
    }
}
