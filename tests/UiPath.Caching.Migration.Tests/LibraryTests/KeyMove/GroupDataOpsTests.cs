using StackExchange.Redis;
using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Tests.Redis;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public class GroupDataOpsTests(RedisContainerFixture fixture)
{
    private static readonly TimeSpan Life = TimeSpan.FromMinutes(5);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task A_hold_that_lands_mid_inventory_stops_the_walk_within_one_check_window()
    {
        const int checkEvery = 10;
        const int holdAt = 15;
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true, checkEvery: checkEvery);
        for (var i = 0; i < 60; i++)
        {
            await kit.SetAsync(MoveSide.Standard, "a", "k" + i);
        }

        var walked = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            if (Interlocked.Increment(ref walked) == holdAt)
            {
                kit.ControlDb.HashSet(kit.Kit.Names.State(kit.Group), StateFields.HoldOp, "pause");
            }
        };

        var (owned, _, stopped) = await kit.Data.InspectStandardAsync(kit.Group, Ct);

        stopped.Should().BeTrue();
        walked.Should().BeLessThan(holdAt + checkEvery, "the state is read again once per window");
        owned.Should().BeLessThan(60);
    }

    [Fact]
    public async Task A_new_identity_that_lands_mid_inventory_stops_the_walk_within_one_check_window()
    {
        const int checkEvery = 10;
        const int moveAt = 15;
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true, checkEvery: checkEvery);
        for (var i = 0; i < 60; i++)
        {
            await kit.SetAsync(MoveSide.Standard, "a", "k" + i);
        }

        var walked = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            if (Interlocked.Increment(ref walked) == moveAt)
            {
                kit.ControlDb.HashSet(kit.Kit.Names.State(kit.Group), StateFields.Id, MoveScripts.NewNonce());
            }
        };

        var (_, _, stopped) = await kit.Data.InspectStandardAsync(kit.Group, Ct);

        stopped.Should().BeTrue();
        walked.Should().BeLessThan(moveAt + checkEvery);
    }

    [Fact]
    public async Task The_inventory_counts_each_owned_key_once_reads_its_TTL_and_names_the_first_twenty_in_sorted_order()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        for (var i = 0; i < 300; i++)
        {
            // The TTL reads go out in batches of 256 keys, so these run in two.
            await kit.SetAsync(MoveSide.Standard, "a", $"k{i:D3}", i % 100 == 0 ? null : TimeSpan.FromMinutes(5));
        }

        await kit.SetAsync(MoveSide.Standard, "c", "unmanaged");

        var found = await kit.Data.InspectStandardAsync(kit.Group, Ct);

        found.Owned.Should().Be(300);
        found.NoTtl.Should().Be(3);
        found.Blocked.Should().BeFalse();
        found.Names.Should().HaveCount(20).And.BeInAscendingOrder(StringComparer.Ordinal);
        found.Names![0].Should().EndWith("a:k000");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_inventory_reads_TTLs_only_for_a_start_that_tolerates_keys(bool forTolerance)
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        for (var i = 0; i < 5; i++)
        {
            await kit.SetAsync(MoveSide.Standard, "a", "k" + i, TimeSpan.FromMinutes(5));
        }

        var database = Substitute.For<IDatabase>();
        database.ExecuteAsync("PTTL", Arg.Any<ICollection<object>>(), Arg.Any<CommandFlags>()).Returns(_ => Task.FromResult(RedisResult.Create(60_000, ResultType.Integer)));
        var data = new GroupDataOps(kit.Scanner, kit.Space, kit.Kit.Store, kit.Kit.Scripts, kit.DataScripts, kit.Kit.Names, database: database, connectorPrefix: kit.Prefix);

        var found = await data.InspectStandardAsync(kit.Group, Ct, forTolerance);

        found.Owned.Should().Be(5);
        found.Blocked.Should().BeFalse();
        var reads = database.ReceivedCalls().Count(call => call.GetMethodInfo().Name == nameof(IDatabase.ExecuteAsync));
        reads.Should().Be(forTolerance ? 5 : 0, "a start that tolerates nothing only needs the count");
    }

    [Fact]
    public async Task A_key_whose_TTL_cannot_be_read_counts_as_having_none()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        await kit.SetAsync(MoveSide.Standard, "a", "k", TimeSpan.FromMinutes(5));
        var withoutDatabase = new GroupDataOps(kit.Scanner, kit.Space, kit.Kit.Store, kit.Kit.Scripts, kit.DataScripts, kit.Kit.Names);

        (await withoutDatabase.InspectStandardAsync(kit.Group, Ct)).NoTtl.Should().Be(1);
        (await kit.Data.InspectStandardAsync(kit.Group, Ct)).NoTtl.Should().Be(0);
    }

    [Fact]
    public async Task A_revalidating_purge_leaves_a_key_that_lost_its_TTL_since_the_start_deletes_the_rest_and_refuses()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var good = await kit.SetAsync(MoveSide.Standard, "a", "good", TimeSpan.FromMinutes(5));
        var bare = await kit.SetAsync(MoveSide.Standard, "a", "bare");
        var alerts = new List<KeyMoveAlert>();
        var state = await kit.StateAsync();

        var act = () => Revalidating(kit, alerts).PurgeStandardAsync(kit.Group, Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 5)), Ct);

        await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("*bare*no TTL*");
        (await kit.ExistsAsync(bare)).Should().BeTrue("a key that does not expire any more is not one the start approved");
        (await kit.ExistsAsync(good)).Should().BeFalse("the keys that pass are deleted");
        alerts.Should().ContainSingle(a => a.Code == "standard_key_unsafe" && a.Detail == $"{bare}: has no TTL");
    }

    [Fact]
    public async Task A_revalidating_purge_of_a_start_that_accepted_no_key_asks_no_TTL_and_holds_to_no_count()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var bare = new[] { await kit.SetAsync(MoveSide.Standard, "a", "bare0"), await kit.SetAsync(MoveSide.Standard, "a", "bare1"), await kit.SetAsync(MoveSide.Standard, "b", "bare2") };

        var state = await kit.StateAsync();

        var done = await Revalidating(kit, []).PurgeStandardAsync(kit.Group, Rechecked(state, new PurgeRules()), Ct);

        done.Should().BeTrue();
        foreach (var key in bare)
        {
            (await kit.ExistsAsync(key)).Should().BeFalse(key);
        }

        (await kit.StateAsync()).Field(StateFields.StandardPurged).Should().BeEmpty("a start that accepted no key keeps no count");
    }

    [Fact]
    public async Task A_revalidating_purge_of_a_start_that_accepted_no_key_still_leaves_a_key_of_another_type()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var foreign = await kit.SetAsync(MoveSide.Standard, "a", "foreign");
        await kit.Kit.Db.KeyDeleteAsync(kit.Prefix + foreign);
        await kit.Kit.Db.HashSetAsync(kit.Prefix + foreign, "f", "live");
        var state = await kit.StateAsync();

        var act = () => Revalidating(kit, []).PurgeStandardAsync(kit.Group, Rechecked(state, new PurgeRules()), Ct);

        await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("*foreign*hash*string*");
        (await kit.ExistsAsync(foreign)).Should().BeTrue();
    }

    // The walk that counts the keys is over when the writer comes: the second question about the key is the one next to its delete, so only a check made by the server as it deletes can see the change.
    [Theory]
    [InlineData("persist", true, "*no TTL*")]
    [InlineData("persist", false, "*no TTL*")]
    [InlineData("hash", true, "*hash*string*")]
    [InlineData("hash", false, "*hash*string*")]
    public async Task A_key_a_writer_changes_after_the_purge_counted_it_is_kept_and_not_counted_as_deleted(string change, bool dataScripts, string message)
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        Assert.SkipUnless(dataScripts || ServerVersion(kit) >= MoveScripts.ExpiryFlagMinimum, "Without scripts the TTL is held to the delete only from Redis 7.0.");
        var late = await kit.SetAsync(MoveSide.Standard, "a", "late", Life);
        var asked = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            if (Interlocked.Increment(ref asked) == 2)
            {
                Change(kit, late, change);
            }
        };
        var state = await kit.StateAsync();

        var act = () => Revalidating(kit, [], dataScripts).PurgeStandardAsync(kit.Group, Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 1)), Ct);

        await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage(message);
        asked.Should().BeGreaterThanOrEqualTo(2);
        (await kit.ExistsAsync(late)).Should().BeTrue("the value a writer put there is live data");
        (await kit.StateAsync()).Field(StateFields.StandardPurged).Should().Be("0", "a key the server left is given back to the count");
    }

    [Fact]
    public async Task A_purge_that_finds_more_keys_than_the_start_accepted_deletes_none_of_them()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var keys = new[] { await kit.SetAsync(MoveSide.Standard, "a", "k0", Life), await kit.SetAsync(MoveSide.Standard, "a", "k1", Life), await kit.SetAsync(MoveSide.Standard, "b", "k2", Life) };
        var alerts = new List<KeyMoveAlert>();
        var state = await kit.StateAsync();

        var act = () => Revalidating(kit, alerts).PurgeStandardAsync(kit.Group, Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 2)), Ct);

        await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("Nothing was deleted*more than 2 standard keys*");
        foreach (var key in keys)
        {
            (await kit.ExistsAsync(key)).Should().BeTrue(key);
        }

        (await kit.StateAsync()).Field(StateFields.StandardPurged).Should().BeEmpty("nothing was reserved");
        alerts.Should().ContainSingle("the count is one refusal, and its alert names no key")
            .Which.Detail.Should().Be("more than 2 standard keys are there to purge: the start accepted 2 and its purges have counted 0");
        alerts[0].Code.Should().Be("standard_key_unsafe");
    }

    [Fact]
    public async Task The_purges_of_one_start_delete_no_more_keys_in_all_than_the_start_accepted()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true, batch: 1);
        var accepted = new[] { await kit.SetAsync(MoveSide.Standard, "a", "k0", Life), await kit.SetAsync(MoveSide.Standard, "b", "k1", Life) };
        var state = await kit.StateAsync();
        var rules = Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 2));

        (await Revalidating(kit, [], batch: 1).PurgeStandardAsync(kit.Group, rules, Ct)).Should().BeTrue();

        foreach (var key in accepted)
        {
            (await kit.ExistsAsync(key)).Should().BeFalse(key);
        }

        (await kit.StateAsync()).Field(StateFields.StandardPurged).Should().Be("2");
        var late = await kit.SetAsync(MoveSide.Standard, "a", "late", Life);

        var again = () => Revalidating(kit, []).PurgeStandardAsync(kit.Group, rules, Ct);

        await again.Should().ThrowAsync<PurgeRefusedException>().WithMessage("*more than 0 standard keys*accepted 2*counted 2*");
        (await kit.ExistsAsync(late)).Should().BeTrue("a key that came after the start is not one the start accepted");
    }

    [Fact]
    public async Task Keys_a_leader_reserved_before_it_went_away_stay_counted_for_the_next_one()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var key = await kit.SetAsync(MoveSide.Standard, "a", "k0", Life);
        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, StateFields.StandardPurged, "2");
        var state = await kit.StateAsync();

        var act = () => Revalidating(kit, []).PurgeStandardAsync(kit.Group, Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 2)), Ct);

        await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("Nothing was deleted*");
        (await kit.ExistsAsync(key)).Should().BeTrue("the deletes of the leader that went away may have used the whole count");
    }

    [Fact]
    public async Task A_key_that_went_away_after_the_purge_counted_it_is_given_back_to_the_count()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var gone = await kit.SetAsync(MoveSide.Standard, "a", "gone", Life);
        var kept = await kit.SetAsync(MoveSide.Standard, "a", "kept", Life);
        var asked = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            if (Interlocked.Increment(ref asked) == 3)
            {
                kit.Kit.Db.KeyDelete(kit.Prefix + gone);
            }
        };
        var state = await kit.StateAsync();

        var done = await Revalidating(kit, []).PurgeStandardAsync(kit.Group, Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 2)), Ct);

        done.Should().BeTrue();
        (await kit.ExistsAsync(kept)).Should().BeFalse();
        (await kit.StateAsync()).Field(StateFields.StandardPurged).Should().Be("1", "one key was deleted by the purge, the other expired on its own");
    }

    [Fact]
    public async Task A_purge_whose_count_no_replica_confirmed_deletes_no_key_and_gives_the_count_back()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var key = await kit.SetAsync(MoveSide.Standard, "a", "k0", Life);
        kit.Kit.Topology.Wait = (_, _) => 0;
        var state = await kit.StateAsync();
        var rules = Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 1));

        var act = () => Revalidating(kit, []).PurgeStandardAsync(kit.Group, rules, Ct);

        (await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("*not confirmed on every replica*no key is deleted*")).Which.Reason.Should().Be(PurgeRefusal.CountNotConfirmed);
        (await kit.ExistsAsync(key)).Should().BeTrue("the master of the state could fail and come back without the count");
        (await kit.StateAsync()).Field(StateFields.StandardPurged).Should().Be("0", "nothing was deleted, so a purge that fails here does not use up what the start accepted");

        kit.Kit.Topology.Wait = null;

        (await Revalidating(kit, []).PurgeStandardAsync(kit.Group, rules, Ct)).Should().BeTrue();
        (await kit.ExistsAsync(key)).Should().BeFalse();
        (await kit.StateAsync()).Field(StateFields.StandardPurged).Should().Be("1");
    }

    [Fact]
    public async Task A_count_that_one_replica_of_two_confirmed_deletes_no_key()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var key = await kit.SetAsync(MoveSide.Standard, "a", "k0", Life);
        var acknowledged = 1L;
        kit.Kit.Topology.Role = () => FakeRoles.Master(2);
        kit.Kit.Topology.Wait = (_, _) => Interlocked.Read(ref acknowledged);
        var state = await kit.StateAsync();
        var rules = Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 1));

        var act = () => Revalidating(kit, []).PurgeStandardAsync(kit.Group, rules, Ct);

        (await act.Should().ThrowAsync<PurgeRefusedException>()).Which.Reason.Should().Be(PurgeRefusal.CountNotConfirmed);
        (await kit.ExistsAsync(key)).Should().BeTrue("the replica that did not confirm could be promoted without the count");
        kit.Kit.Topology.WaitAsked.Should().OnlyContain(asked => asked == 2, "the count is asked of every replica the master reports");

        Interlocked.Exchange(ref acknowledged, 2);

        (await Revalidating(kit, []).PurgeStandardAsync(kit.Group, rules, Ct)).Should().BeTrue();
        (await kit.ExistsAsync(key)).Should().BeFalse();
    }

    [Fact]
    public async Task A_count_is_not_confirmed_while_the_master_reports_fewer_replicas_than_it_is_set_up_with()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var key = await kit.SetAsync(MoveSide.Standard, "a", "k0", Life);
        kit.Kit.Topology.Layout = (layout, _) => new ClusterLayout([.. layout.Masters.Select(master => master with { ConfiguredReplicas = 2 })], layout.Unsettled, layout.ReplicaEndpoints);
        kit.Kit.Topology.Role = () => FakeRoles.Master(1);
        kit.Kit.Topology.Wait = (_, _) => 1;
        var state = await kit.StateAsync();

        var act = () => Revalidating(kit, []).PurgeStandardAsync(kit.Group, Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 1)), Ct);

        (await act.Should().ThrowAsync<PurgeRefusedException>()).Which.Reason.Should().Be(PurgeRefusal.CountNotConfirmed);
        (await kit.ExistsAsync(key)).Should().BeTrue("the replica that is away could come back without the count");
        (await kit.StateAsync()).Field(StateFields.StandardPurged).Should().BeEmpty("the count was never written");
    }

    [Fact]
    public async Task A_failed_reservation_does_not_put_its_count_back_over_the_one_another_leader_wrote_since()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var key = await kit.SetAsync(MoveSide.Standard, "a", "k0", Life);
        kit.Kit.Topology.Wait = (_, _) => 0;
        var overtaken = 0;
        kit.Kit.Topology.BeforeWait = async (_, _) =>
        {
            // Another leader held the lease in between, deleted keys and stored its count. The lease keeps its token over the gap, so the token does not tell the two apart.
            if (Interlocked.Exchange(ref overtaken, 1) == 0)
            {
                await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, [new HashEntry(StateFields.StandardPurged, "3"), new HashEntry(StateFields.StandardReserve, "another")]);
            }
        };
        var state = await kit.StateAsync();

        var act = () => Revalidating(kit, []).PurgeStandardAsync(kit.Group, Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 5)), Ct);

        (await act.Should().ThrowAsync<PurgeRefusedException>()).Which.Reason.Should().Be(PurgeRefusal.CountNotConfirmed);
        (await kit.ExistsAsync(key)).Should().BeTrue();
        var after = await kit.StateAsync();
        after.Field(StateFields.StandardPurged).Should().Be("3", "the count from before this purge is older than what the other leader stored");
        after.Field(StateFields.StandardReserve).Should().Be("another");
    }

    [Fact]
    public async Task A_purge_that_another_one_overtook_since_it_read_the_count_reserves_nothing()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var key = await kit.SetAsync(MoveSide.Standard, "a", "k0", Life);
        var state = await kit.StateAsync();
        var asked = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            if (Interlocked.Increment(ref asked) == 1)
            {
                kit.Kit.Db.HashSet(kit.Kit.StateKey, [new HashEntry(StateFields.StandardPurged, "4"), new HashEntry(StateFields.StandardReserve, "another")]);
            }
        };

        var act = () => Revalidating(kit, []).PurgeStandardAsync(kit.Group, Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 5)), Ct);

        (await act.Should().ThrowAsync<PurgeRefusedException>()).Which.Reason.Should().Be(PurgeRefusal.CountNotConfirmed);
        (await kit.ExistsAsync(key)).Should().BeTrue("the count this purge read is not the one the state holds");
        (await kit.StateAsync()).Field(StateFields.StandardPurged).Should().Be("4");
    }

    [Fact]
    public async Task A_counted_purge_with_nowhere_to_confirm_its_count_deletes_no_key()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var key = await kit.SetAsync(MoveSide.Standard, "a", "k0", Life);
        var state = await kit.StateAsync();
        var data = new GroupDataOps(kit.Scanner, kit.Space, kit.Kit.Store, kit.Kit.Scripts, kit.DataScripts, kit.Kit.Names, database: kit.Kit.Db, connectorPrefix: kit.Prefix);

        var act = () => data.PurgeStandardAsync(kit.Group, Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 1)), Ct);

        (await act.Should().ThrowAsync<PurgeRefusedException>()).Which.Reason.Should().Be(PurgeRefusal.CountNotConfirmed);
        (await kit.ExistsAsync(key)).Should().BeTrue();
    }

    [Fact]
    public async Task A_hold_that_lands_between_the_batches_of_a_counted_purge_stops_it_and_gives_back_the_keys_it_did_not_delete()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true, batch: 1);
        var keys = new[] { await kit.SetAsync(MoveSide.Standard, "a", "k0", Life), await kit.SetAsync(MoveSide.Standard, "a", "k1", Life), await kit.SetAsync(MoveSide.Standard, "b", "k2", Life) };
        var state = await kit.StateAsync();
        var asked = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            // The walk asks once for each key; the fourth question is the first batch, on its way to its delete.
            if (Interlocked.Increment(ref asked) == keys.Length + 1)
            {
                kit.ControlDb.HashSet(kit.Kit.Names.State(kit.Group), StateFields.HoldOp, "pause");
            }
        };

        var done = await Revalidating(kit, [], batch: 1).PurgeStandardAsync(kit.Group, Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 3)) with { StopWhenHeld = true }, Ct);

        done.Should().BeFalse("the purge stopped on the hold");
        var left = 0;
        foreach (var key in keys)
        {
            left += await kit.ExistsAsync(key) ? 1 : 0;
        }

        left.Should().Be(2, "the batch that was on its way when the hold landed is the last one deleted");
        (await kit.StateAsync()).Field(StateFields.StandardPurged).Should().Be("1", "the two keys that were reserved and not deleted are given back");
    }

    [Theory]
    [InlineData("x", "")]
    [InlineData("1", "")]
    [InlineData("1:2", "")]
    [InlineData("-1:1", "")]
    [InlineData("1:1:1", "")]
    [InlineData("1:1", "many")]
    [InlineData("1:1", "-1")]
    public async Task Rules_or_a_count_that_cannot_be_read_delete_nothing(string rules, string purged)
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var key = await kit.SetAsync(MoveSide.Standard, "a", "k0", Life);
        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, StateFields.StandardRules, rules);
        if (purged.Length > 0)
        {
            await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, StateFields.StandardPurged, purged);
        }

        var state = await kit.StateAsync();

        var act = () => Revalidating(kit, []).PurgeStandardAsync(kit.Group, Rechecked(state, PurgeRules.Of(state)), Ct);

        await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("Nothing was deleted*");
        (await kit.ExistsAsync(key)).Should().BeTrue();
    }

    [Fact]
    public async Task The_rules_a_start_stored_are_read_back_from_the_state_and_a_state_without_them_lets_no_key_pass()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);

        PurgeRules.Of(await kit.StateAsync()).Should().Be(new PurgeRules(RequireExpiry: true, MaxKeys: 0), "no start wrote this state, so nothing says what a purge may delete");
        PurgeRules.Spent(await kit.StateAsync()).Should().Be(0);

        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, StateFields.StandardNoCount, PurgeRules.NoCount);
        PurgeRules.Of(await kit.StateAsync()).Should().Be(new PurgeRules(RequireExpiry: false, MaxKeys: null), "a start that accepted no key says so");

        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, StateFields.StandardRules, PurgeRules.Encode(3, requireExpiry: true));
        PurgeRules.Of(await kit.StateAsync()).Should().Be(new PurgeRules(RequireExpiry: true, MaxKeys: 3));

        await kit.Kit.Db.HashSetAsync(kit.Kit.StateKey, [new HashEntry(StateFields.StandardRules, PurgeRules.Encode(40, requireExpiry: false)), new HashEntry(StateFields.StandardPurged, "7")]);
        PurgeRules.Of(await kit.StateAsync()).Should().Be(new PurgeRules(RequireExpiry: false, MaxKeys: 40));
        PurgeRules.Spent(await kit.StateAsync()).Should().Be(7);
    }

    [Fact]
    public async Task A_revalidating_purge_leaves_a_key_whose_type_is_not_the_kind_of_its_cache()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var foreign = await kit.SetAsync(MoveSide.Standard, "a", "foreign", TimeSpan.FromMinutes(5));
        await kit.Kit.Db.KeyDeleteAsync(kit.Prefix + foreign);
        await kit.Kit.Db.HashSetAsync(kit.Prefix + foreign, "f", "live");
        await kit.Kit.Db.KeyExpireAsync(kit.Prefix + foreign, TimeSpan.FromMinutes(5));
        var alerts = new List<KeyMoveAlert>();
        var state = await kit.StateAsync();

        var act = () => Revalidating(kit, alerts).PurgeStandardAsync(kit.Group, Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 5)), Ct);

        await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("*foreign*hash*string*");
        (await kit.ExistsAsync(foreign)).Should().BeTrue();
        alerts.Should().ContainSingle(a => a.Code == "standard_key_unsafe");
    }

    [Fact]
    public async Task A_revalidating_purge_leaves_a_key_another_cache_now_claims_as_live_data()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var claimed = await kit.SetAsync(MoveSide.Standard, "a", "claimed", TimeSpan.FromMinutes(5));
        kit.Space.InPlaceClaims[claimed] = ["b"];
        var state = await kit.StateAsync();

        var act = () => Revalidating(kit, []).PurgeStandardAsync(kit.Group, Rechecked(state, new PurgeRules(RequireExpiry: true, MaxKeys: 5)), Ct);

        await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("*claimed*claimed as live data by b*");
        (await kit.ExistsAsync(claimed)).Should().BeTrue();
    }

    [Fact]
    public async Task A_purge_that_does_not_revalidate_deletes_what_it_owns_as_it_always_did()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        var claimed = await kit.SetAsync(MoveSide.Standard, "a", "claimed");
        kit.Space.InPlaceClaims[claimed] = ["b"];

        (await kit.Data.PurgeStandardAsync(kit.Group, new DataGuard((await kit.StateAsync()).Id, null), Ct)).Should().BeTrue();

        (await kit.ExistsAsync(claimed)).Should().BeFalse("the reverse sweeps delete the move's own copies");
    }

    [Fact]
    public async Task The_inventory_for_tolerance_blocks_a_key_whose_type_is_not_the_kind_of_its_cache()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, true);
        await kit.SetAsync(MoveSide.Standard, "a", "plain", TimeSpan.FromMinutes(5));
        var foreign = await kit.SetAsync(MoveSide.Standard, "a", "foreign", TimeSpan.FromMinutes(5));
        await kit.Kit.Db.KeyDeleteAsync(kit.Prefix + foreign);
        await kit.Kit.Db.HashSetAsync(kit.Prefix + foreign, "f", "live");
        await kit.Kit.Db.KeyExpireAsync(kit.Prefix + foreign, TimeSpan.FromMinutes(5));

        var tolerant = await kit.Data.InspectStandardAsync(kit.Group, Ct, forTolerance: true);
        var counting = await kit.Data.InspectStandardAsync(kit.Group, Ct, forTolerance: false);

        tolerant.Blocked.Should().BeTrue();
        tolerant.Owned.Should().Be(2);
        counting.Blocked.Should().BeFalse("a start that tolerates nothing refuses on the count");
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task A_hold_that_lands_mid_purge_stops_only_a_purge_that_asks_for_it(bool stopWhenHeld, bool useScripts)
    {
        const int checkEvery = 10;
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts, batch: 5, checkEvery: checkEvery);
        var keys = new List<string>();
        for (var i = 0; i < 60; i++)
        {
            keys.Add(await kit.SetAsync(MoveSide.Standard, "a", "k" + i));
        }

        var state = await kit.StateAsync();
        var walked = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            if (Interlocked.Increment(ref walked) == 15)
            {
                kit.ControlDb.HashSet(kit.Kit.Names.State(kit.Group), StateFields.HoldOp, "pause");
            }
        };

        var done = await kit.Data.PurgeStandardAsync(kit.Group, new DataGuard(state.Id, null, StopWhenHeld: stopWhenHeld), Ct);

        var left = 0;
        foreach (var key in keys)
        {
            left += await kit.ExistsAsync(key) ? 1 : 0;
        }

        done.Should().Be(!stopWhenHeld);
        if (stopWhenHeld)
        {
            left.Should().BeGreaterThan(0, "the purge stopped at the first read after the hold");
        }
        else
        {
            left.Should().Be(0, "a sweep that does not stop on a hold deletes everything");
        }
    }


    [Theory]
    [InlineData(true, "")]
    [InlineData(false, "")]
    [InlineData(true, "app:")]
    [InlineData(false, "{shard}:")]
    public async Task A_purge_deletes_the_owned_keys_of_the_managed_caches_and_leaves_every_other_key(bool useScripts, string prefix)
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts, prefix);
        var owned = new[] { await kit.SetAsync(MoveSide.Standard, "a", "k1"), await kit.SetAsync(MoveSide.Standard, "b", "k2", TimeSpan.FromHours(1)) };
        var unmanaged = await kit.SetAsync(MoveSide.Standard, "c", "k3");
        var inPlace = await kit.SetAsync(MoveSide.InPlace, "a", "k4");
        var state = await kit.StateAsync();

        (await kit.Data.InspectStandardAsync(kit.Group, Ct)).Owned.Should().Be(2);
        await kit.Data.PurgeStandardAsync(kit.Group, new DataGuard(state.Id, null), Ct);

        foreach (var key in owned)
        {
            (await kit.ExistsAsync(key)).Should().BeFalse(key);
        }

        (await kit.ExistsAsync(unmanaged)).Should().BeTrue("an unmanaged cache is not owned");
        (await kit.ExistsAsync(inPlace)).Should().BeTrue("a standard purge never touches L");
        (await kit.Data.InspectStandardAsync(kit.Group, Ct)).Owned.Should().Be(0);
        (await kit.StateAsync()).State.Should().Be("S1", "PurgeData never touches the state");
        (await kit.ControlDb.HashGetAsync(kit.Kit.Names.Control(kit.Group, 0), "ep")).HasValue.Should().BeTrue("nor a control record");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_purge_deletes_an_owned_hash_as_it_deletes_a_value(bool useScripts)
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts, string.Empty);
        var hash = await kit.SetAsync(MoveSide.Standard, "a", "h1");
        await kit.Kit.Db.KeyDeleteAsync(hash);
        await kit.Kit.Db.HashSetAsync(hash, [new HashEntry("f", "v"), new HashEntry("g", "w")]);
        var state = await kit.StateAsync();

        await kit.Data.PurgeStandardAsync(kit.Group, new DataGuard(state.Id, null), Ct);

        (await kit.ExistsAsync(hash)).Should().BeFalse();
    }

    [Fact]
    public async Task The_in_place_purge_deletes_only_the_owned_L_keys()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var l = await kit.SetAsync(MoveSide.InPlace, "a", "k1");
        var n = await kit.SetAsync(MoveSide.Standard, "a", "k2");

        await kit.Data.PurgeInPlaceAsync(kit.Group, new DataGuard((await kit.StateAsync()).Id, null), Ct);

        (await kit.ExistsAsync(l)).Should().BeFalse();
        (await kit.ExistsAsync(n)).Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_purge_decided_under_an_identity_the_state_left_deletes_nothing(bool useScripts)
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts);
        var key = await kit.SetAsync(MoveSide.Standard, "a", "k1");
        var old = await kit.StateAsync();
        await kit.MoveToAsync("S2");

        var act = () => kit.Data.PurgeStandardAsync(kit.Group, new DataGuard(old.Id, null), Ct);

        await act.Should().ThrowAsync<PurgeRefusedException>();
        (await kit.ExistsAsync(key)).Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task The_server_refuses_each_delete_whose_slot_holds_a_newer_identity_even_when_the_state_still_shows_the_old_one(bool useScripts)
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts);
        var keys = new[] { await kit.SetAsync(MoveSide.Standard, "a", "k1"), await kit.SetAsync(MoveSide.Standard, "a", "k2") };
        var state = await kit.StateAsync();
        await kit.ControlDb.HashSetAsync(kit.Kit.Names.Control(kit.Group, 0), "id", "newer");

        var act = () => kit.Data.PurgeStandardAsync(kit.Group, new DataGuard(state.Id, null), Ct);

        await act.Should().ThrowAsync<PurgeRefusedException>();
        foreach (var key in keys)
        {
            (await kit.ExistsAsync(key)).Should().BeTrue("the record of the slot is the authority, key by key");
        }
    }

    [Fact]
    public async Task A_lease_taken_over_before_the_run_stops_it_before_any_delete()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        var key = await kit.SetAsync(MoveSide.Standard, "a", "k1");
        var lead = kit.Kit.Names.Lead(kit.Group);
        await kit.Kit.Db.StringSetAsync(lead, "successor");

        var id = (await kit.StateAsync()).Id;
        var act = () => kit.Data.PurgeStandardAsync(kit.Group, new DataGuard(id, new LeaseFence(lead, "stale-leader")), Ct);

        await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("*lease*");
        (await kit.ExistsAsync(key)).Should().BeTrue();
        await kit.Kit.Db.KeyDeleteAsync(lead);
    }

    [Fact]
    public async Task A_lease_lost_between_batches_stops_the_run_after_the_batch_in_flight()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true, batch: 1);
        var keys = new List<string>();
        for (var n = 0; n < 4; n++)
        {
            keys.Add(await kit.SetAsync(MoveSide.Standard, "a", "k" + n));
        }

        var lead = kit.Kit.Names.Lead(kit.Group);
        await kit.Kit.Db.StringSetAsync(lead, "me");
        var asked = 0;
        kit.Space.OnOwnerOf = _ =>
        {
            if (Interlocked.Increment(ref asked) == 3)
            {
                kit.Kit.Db.KeyDelete(lead);
            }
        };

        var id = (await kit.StateAsync()).Id;
        var act = () => kit.Data.PurgeStandardAsync(kit.Group, new DataGuard(id, new LeaseFence(lead, "me")), Ct);

        await act.Should().ThrowAsync<PurgeRefusedException>();
        var left = 0;
        foreach (var key in keys)
        {
            left += await kit.ExistsAsync(key) ? 1 : 0;
        }

        left.Should().BeInRange(1, 3, "the run stopped at the first batch that found the lease gone");
    }

    [Fact]
    public async Task Keys_that_keep_appearing_end_the_purge_with_a_refusal_after_the_pass_limit()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        await kit.SetAsync(MoveSide.Standard, "a", "k0");
        var n = 0;
        kit.Space.OnOwnerOf = _ => kit.Kit.Db.StringSet(kit.Prefix + kit.Space.PrefixOf(MoveSide.Standard) + "a:late" + Interlocked.Increment(ref n), "v");

        var id = (await kit.StateAsync()).Id;
        var act = () => kit.Data.PurgeStandardAsync(kit.Group, new DataGuard(id, null), Ct);

        await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("*passes*");
        await kit.Kit.Db.KeyDeleteAsync([.. Enumerable.Range(1, n + 1).Select(i => (RedisKey)(kit.Space.PrefixOf(MoveSide.Standard) + "a:late" + i))]);
    }

    [Fact]
    public async Task The_in_place_purge_ends_with_the_first_complete_pass_even_when_Phase_A_keeps_refilling_L()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        await kit.SetAsync(MoveSide.InPlace, "a", "k0");
        var n = 0;
        kit.Space.OnOwnerOf = _ => kit.Kit.Db.StringSet(kit.Prefix + kit.Space.PrefixOf(MoveSide.InPlace) + "a:refill" + Interlocked.Increment(ref n), "v");
        var id = (await kit.StateAsync()).Id;

        await kit.Data.PurgeInPlaceAsync(kit.Group, new DataGuard(id, null), Ct);

        (await kit.ExistsAsync(kit.Space.PrefixOf(MoveSide.InPlace) + "a:k0")).Should().BeFalse();
        await kit.Kit.Db.KeyDeleteAsync([.. Enumerable.Range(1, n + 1).Select(i => (RedisKey)(kit.Space.PrefixOf(MoveSide.InPlace) + "a:refill" + i))]);
    }

    [Fact]
    public async Task The_operator_purge_runs_in_a_group_that_never_started_without_any_control_record_and_never_touches_the_state()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true, started: false);
        var key = await kit.SetAsync(MoveSide.Standard, "a", "k1");
        (await kit.ControlDb.KeyExistsAsync(kit.Kit.Names.Control(kit.Group, 0))).Should().BeFalse();

        (await kit.Data.PurgeDataAsync(kit.Group, Ct)).Should().Be(PurgeOutcome.Purged);

        (await kit.ExistsAsync(key)).Should().BeFalse();
        (await kit.StateAsync()).State.Should().Be("S0");
    }

    [Fact]
    public async Task A_group_that_ran_and_came_back_to_S0_is_not_purged_around_a_lost_control_record_which_is_repaired_instead()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        await kit.MoveToAsync("S0");
        await kit.Kit.ControlDb.KeyDeleteAsync(kit.Kit.Names.Control(kit.Group, 0));
        var key = await kit.SetAsync(MoveSide.Standard, "a", "k1");

        (await kit.Data.PurgeDataAsync(kit.Group, Ct)).Should().Be(PurgeOutcome.Refused);

        (await kit.ExistsAsync(key)).Should().BeTrue("S0 alone does not prove the group never started");
    }

    [Fact]
    public async Task The_never_started_permission_is_checked_inside_the_purge_boundary_not_only_by_the_caller()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true);
        await kit.MoveToAsync("S0");
        await kit.Kit.ControlDb.KeyDeleteAsync(kit.Kit.Names.Control(kit.Group, 0));
        var key = await kit.SetAsync(MoveSide.Standard, "a", "k1");
        var id = (await kit.StateAsync()).Id;

        var act = () => kit.Data.PurgeStandardAsync(kit.Group, new DataGuard(id, null, AllowNoRecord: true), Ct);

        await act.Should().ThrowAsync<PurgeRefusedException>().WithMessage("*started*");
        (await kit.ExistsAsync(key)).Should().BeTrue();
    }

    [Fact]
    public async Task The_operator_purge_still_refuses_a_record_of_another_identity_and_a_group_that_is_not_in_S0_or_has_no_state()
    {
        await using var kit = await DataOpsKit.StandaloneAsync(fixture, useScripts: true, started: false);
        var key = await kit.SetAsync(MoveSide.Standard, "a", "k1");
        await kit.ControlDb.HashSetAsync(kit.Kit.Names.Control(kit.Group, 0), "id", "other");

        (await kit.Data.PurgeDataAsync(kit.Group, Ct)).Should().Be(PurgeOutcome.Refused);
        (await kit.ExistsAsync(key)).Should().BeTrue();
        await kit.ControlDb.KeyDeleteAsync(kit.Kit.Names.Control(kit.Group, 0));
        await kit.MoveToAsync("S1");
        (await kit.Data.PurgeDataAsync(kit.Group, Ct)).Should().Be(PurgeOutcome.NotApplicable);
        (await kit.Data.PurgeDataAsync("g" + Guid.NewGuid().ToString("N")[..8], Ct)).Should().Be(PurgeOutcome.NoState);
    }

    [Theory]
    [InlineData("*", "\\*")]
    [InlineData("a[b]?", "a\\[b\\]\\?")]
    [InlineData("plain:", "plain:")]
    public void The_connector_prefix_is_escaped_in_the_scan_pattern(string prefix, string escaped) =>
        KeyComposer.EscapeGlob(prefix).Should().Be(escaped);

    private static DataGuard Rechecked(StateRecord state, PurgeRules rules) => new(state.Id, null, Revalidate: rules);

    // With dataScripts off the deletes go through the transactions a server that refuses scripts gets.
    private static GroupDataOps Revalidating(DataOpsKit kit, List<KeyMoveAlert> alerts, bool dataScripts = true, int batch = 128) =>
        new(kit.Scanner, kit.Space, kit.Kit.Store, kit.Kit.Scripts, dataScripts ? kit.DataScripts : new MoveScripts(kit.ControlDb, useScripts: false, ServerVersion(kit)), kit.Kit.Names, batch, alert: alerts.Add, database: kit.Kit.Db, connectorPrefix: kit.Prefix, ledger: kit.Ledger);

    private static Version ServerVersion(DataOpsKit kit) => kit.Kit.Mux.GetServers().Min(s => s.Version)!;

    // What a writer of live data does to a key the purge is about to delete: it drops the TTL, or it stores a value of another type under the name.
    private static void Change(DataOpsKit kit, string key, string change)
    {
        RedisKey raw = kit.Prefix + key;
        if (change == "persist")
        {
            kit.Kit.Db.KeyPersist(raw);
            return;
        }

        kit.Kit.Db.KeyDelete(raw);
        kit.Kit.Db.HashSet(raw, "f", "live");
        kit.Kit.Db.KeyExpire(raw, Life);
    }
}
